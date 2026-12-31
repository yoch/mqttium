//! MQTT over WebSocket on TLS: the frames keep their rules in the records, and
//! the end of the connection is said in both.

use super::super::arrival::tests::listener;
use super::super::arrival::{Listener, Places};
use super::super::intake_tests::{limits, whole};
use super::super::tests::{Driver, reading, timed_frame};
use super::super::tls::tests::{Pki, client, pki, socket_pair};
use super::super::*;
use super::HEADER_BYTES;
use super::test_fixture::{ANSWER, EXAMPLE, frame};
use super::tests::{
    BINARY, CLOSE, PATIENCE, PING, PONG, cut, frames, in_frames, packet, settings, write,
};
use crate::session_time::testing::{FakeClock, ticks_of};
use std::sync::mpsc;

type Client = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

/// A connection on `driver`, whose client does as `script` says on a thread of
/// its own.
fn with_client<T: Send + 'static>(
    driver: &Driver,
    pki: &Pki,
    set: impl FnOnce(&mut Listener),
    script: impl FnOnce(Client) -> T + Send + 'static,
) -> (Connection, std::thread::JoinHandle<T>) {
    let (server, socket) = socket_pair();
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut listener = listener(pki, &Places::new(1), PATIENCE);
    listener.websocket = Some(settings());
    set(&mut listener);
    let connection = spawn_tls_on(driver.pool(), server, listener, Wake::new(), None)
        .unwrap()
        .opened();
    let client = client(pki);
    let script = move || script(rustls::StreamOwned::new(client, socket));
    (connection, std::thread::spawn(script))
}

/// The client asks, and reads the answer.
fn opens(client: &mut Client) {
    client.write_all(EXAMPLE.as_bytes()).unwrap();
    let mut answer = vec![0; ANSWER.len()];
    client.read_exact(&mut answer).unwrap();
    assert_eq!(answer, ANSWER.as_bytes());
}

/// What the client reads up to the end, and whether the TLS session said it.
fn to_the_end(client: &mut Client) -> (Vec<u8>, bool) {
    let mut heard = Vec::new();
    let clean = match client.read_to_end(&mut heard) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => false,
        Err(error) => panic!("{error}"),
    };
    (heard, clean)
}

/// What the thread of the client sends, `meanwhile` being done at each look. It
/// wakes no transport, so that the driver never waits long for one.
fn told<T>(driver: &Driver, by: &mpsc::Receiver<T>, mut meanwhile: impl FnMut()) -> T {
    let end = Instant::now() + PATIENCE;
    loop {
        let mut told = None;
        driver.until(Duration::from_millis(5), || {
            meanwhile();
            told = by.try_recv().ok();
            told.is_some()
        });
        if let Some(told) = told {
            return told;
        }
        assert!(Instant::now() < end, "{}: nothing told", driver.name());
    }
}

fn ends(driver: &Driver, connection: &Connection) {
    connection.close();
    assert!(driver.until(PATIENCE, || connection.is_finished()));
}

/// As on plain TCP, the packets are those that the client sent, wherever the
/// frames, the writes and the records cut them; so are those of a frame that a
/// turn leaves in the middle. The connection ends with a Close, then with that
/// of the TLS session.
#[test]
fn the_packets_are_taken_over_tls_whatever_the_frames_and_the_writes() {
    let pki = pki();
    let small = std::iter::repeat_n(1, 200);
    let bodies = [0, 1, 29, 30, 31, 200, 5_000, 2, 70_000, 0];
    let sent: Vec<_> = small.chain(bodies).map(|n| packet(0x30, n)).collect();
    let stream = sent.concat();
    for driver in Driver::both() {
        for lengths in [&[usize::MAX][..], &[1_000], &[7, 40_000, 1]] {
            for write in [usize::MAX, 4_097, 61] {
                let case = format!("{}, {lengths:?}, {write}", driver.name());
                let mut bytes = EXAMPLE.as_bytes().to_vec();
                bytes.extend(in_frames(&stream, lengths));
                let (connection, client) = with_client(
                    &driver,
                    &pki,
                    |_| {},
                    move |mut client| {
                        for part in bytes.chunks(write) {
                            client.write_all(part).unwrap();
                        }
                        to_the_end(&mut client)
                    },
                );
                let (mut incoming, mut given) = (VecDeque::new(), 0);
                let all = driver.until(PATIENCE, || {
                    connection.drain_incoming(&mut incoming, INPUT_SLOTS);
                    for item in incoming.drain(..) {
                        match item {
                            Incoming::Authenticated { .. } => {}
                            Incoming::Packet { first, body, .. } => {
                                let sent = &sent[given];
                                assert_eq!(first, sent[0], "{case}");
                                assert!(sent.ends_with(&body), "{case}: another body");
                                given += 1;
                            }
                            other => panic!("{case}: {other:?}"),
                        }
                    }
                    given >= sent.len()
                });
                assert!(all, "{case}: {given} packets");
                ends(&driver, &connection);
                let (heard, clean) = client.join().unwrap();
                assert!(clean, "{case}: the TLS session is cut");
                let heard = heard.strip_prefix(ANSWER.as_bytes()).unwrap();
                let mut heard = frames(heard);
                assert_eq!(heard.pop(), Some((CLOSE, vec![0x03, 0xe8])), "{case}");
                assert!(heard.iter().all(|(first, _)| *first == PONG), "{case}");
            }
        }
    }
}

/// The client reads each packet whole, in binary frames, whatever part of each
/// record the socket takes: small ones in one record with their header, long
/// ones in several, one that expires with the time that it has left, and the
/// longest one that the broker sends.
#[test]
fn the_client_reads_the_packets_over_tls_whatever_the_socket_takes() {
    let pki = pki();
    let long = vec![b'x'; MAX_PACKET_BYTES];
    for driver in Driver::both() {
        // In turn: inside the header of a record, at its end, inside that of
        // the frame, and inside the packet.
        for most in [1, 5, 6, 7, 40, usize::MAX] {
            let case = format!("{}, {most}", driver.name());
            let before = driver.pool().traffic();
            let (opened, open) = mpsc::channel();
            let (connection, client) = with_client(
                &driver,
                &pki,
                |listener| listener.clock = ticks_of(Arc::new(FakeClock::new(reading(100)))),
                move |mut client| {
                    opens(&mut client);
                    opened.send(()).unwrap();
                    to_the_end(&mut client)
                },
            );
            told(&driver, &open, || {});
            let (timed, expiry) = timed_frame();
            let mut packets = vec![
                write(FrameBytes::from_slice(&[0xd0, 0]), None),
                write(FrameBytes::from_slice(&[0xd0, 0]), Some(&long[..900])),
                Write {
                    expiry: Some(Box::new(expiry)),
                    ..write(FrameBytes::from(timed), None)
                },
            ];
            // About as much as one record holds, and more.
            for length in (RECORD - 16..=RECORD + 2).chain([5_000, 100_000]) {
                let head = FrameBytes::from_slice(&[0x30, 1, 2]);
                packets.push(write(head, Some(&long[..length - 3])));
            }
            // Once for each driver: it takes several seconds.
            if most == usize::MAX {
                let head = FrameBytes::from_slice(&[0x30, 1, 2]);
                packets.push(write(head, Some(&long[..MAX_PACKET_BYTES - 3])));
            }
            let count = packets.len() as u64;
            // The frames and the answer to the request do not count.
            let mut traffic = before;
            for packet in &packets {
                traffic.sent(packet.total_len(), packet.published(0));
            }
            connection.script_writes(&[ScriptedWrite::AtMost(most); 40]);
            let mut expected = Vec::new();
            for packet in packets {
                packet.append_to_vec(&mut expected);
                let mut packet = Some(packet);
                // The lane is bounded.
                let queued = driver.until(PATIENCE, || {
                    match connection.try_send_outgoing(packet.take().unwrap()) {
                        Err(TrySendError::Full(back)) => packet = Some(back),
                        sent => sent.unwrap(),
                    }
                    packet.is_none()
                });
                assert!(queued, "{case}");
            }
            let left = || connection.output_progress().written == count;
            assert!(
                driver.until(PATIENCE, left),
                "{case}: a packet has not left"
            );
            let counted = || driver.pool().traffic() == traffic;
            assert!(driver.until(PATIENCE, counted), "{case}: another traffic");
            ends(&driver, &connection);
            let (heard, clean) = client.join().unwrap();
            assert!(clean, "{case}: the TLS session is cut");
            let mut heard = frames(&heard);
            assert_eq!(heard.pop(), Some((CLOSE, vec![0x03, 0xe8])), "{case}");
            assert!(heard.iter().all(|(first, _)| *first == BINARY), "{case}");
            let data: Vec<_> = heard.iter().flat_map(|(_, data)| data).copied().collect();
            assert!(data == expected, "{case}: another stream");
        }
    }
}

/// The most plaintext that a record holds.
const RECORD: usize = 16_384;

/// The packets that wait share a frame and its record as long as the header of
/// the frame has its room there; beyond, the last one has a frame of its own.
#[test]
fn packets_share_a_record_with_the_header_of_their_frame() {
    // This one sends nothing between two packets that it is given.
    let driver = Driver::Owner(Reactors::inline_for_test());
    let (opened, open) = mpsc::channel();
    let (connection, client) = with_client(
        &driver,
        &pki(),
        |_| {},
        move |mut client| {
            opens(&mut client);
            opened.send(()).unwrap();
            to_the_end(&mut client)
        },
    );
    told(&driver, &open, || {});
    let (mut given, mut expected) = (0, Vec::new());
    for all in RECORD - HEADER_BYTES - 2..=RECORD {
        let last = all - 16_000;
        for length in [1_000; 16].into_iter().chain([last]) {
            let head = FrameBytes::from_slice(&[0x30, 1, 2]);
            let packet = write(head, Some(&vec![b'x'; length - 3]));
            connection.try_send_outgoing(packet).unwrap();
            given += 1;
        }
        let left = || connection.output_progress().written == given;
        assert!(driver.until(PATIENCE, left), "{all}: a packet has not left");
        if all <= RECORD - HEADER_BYTES {
            expected.push(all);
        } else {
            expected.extend([16_000, last]);
        }
    }
    ends(&driver, &connection);
    let (heard, clean) = client.join().unwrap();
    assert!(clean, "the TLS session is cut");
    let mut heard = frames(&heard);
    assert_eq!(heard.pop(), Some((CLOSE, vec![0x03, 0xe8])));
    let lengths: Vec<_> = heard.iter().map(|(_, data)| data.len()).collect();
    assert_eq!(lengths, expected);
}

/// A Ping that a turn left behind its last packet is answered with no other
/// byte from the client.
#[test]
fn a_ping_behind_the_last_packet_of_a_turn_is_answered_over_tls() {
    let pki = pki();
    for driver in Driver::both() {
        // The turn stops with the frame of the packets read to its end, or in
        // the middle of it.
        for packets in [INPUT_SLOTS, INPUT_SLOTS + 1] {
            let case = format!("{}, {packets} packets", driver.name());
            let (answered, answer) = mpsc::channel();
            let (connection, client) = with_client(
                &driver,
                &pki,
                |_| {},
                move |mut client| {
                    opens(&mut client);
                    let packets = packet(0xc0, 0).repeat(packets);
                    let said = [frame(BINARY, &packets), frame(PING, b"ping")].concat();
                    client.write_all(&said).unwrap();
                    let mut pong = vec![0; 6];
                    client.read_exact(&mut pong).unwrap();
                    answered.send(pong).unwrap();
                    to_the_end(&mut client)
                },
            );
            let mut incoming = VecDeque::new();
            let pong = told(&driver, &answer, || {
                connection.drain_incoming(&mut incoming, INPUT_SLOTS);
            });
            // The packets are queued before the answer, the last one maybe after
            // the last look.
            connection.drain_incoming(&mut incoming, INPUT_SLOTS);
            assert_eq!(frames(&pong), [(PONG, b"ping".to_vec())], "{case}");
            let given = |item: &Incoming| matches!(item, Incoming::Packet { first: 0xc0, .. });
            assert_eq!(incoming.iter().filter(|i| given(i)).count(), packets);
            ends(&driver, &connection);
            client.join().unwrap();
        }
    }
}

/// As on plain TCP, a packet in small frames waits for room as another one does,
/// and comes to its end once it has some.
#[test]
fn a_packet_in_small_frames_waits_for_room_over_tls() {
    let pki = pki();
    for driver in Driver::both() {
        let (limits, room) = limits(50_000);
        let sends = |bytes: Vec<u8>| {
            let (connection, client) = with_client(
                &driver,
                &pki,
                |listener| listener.limits = limits.clone(),
                move |mut client| {
                    opens(&mut client);
                    client.write_all(&bytes).unwrap();
                    to_the_end(&mut client)
                },
            );
            connection.open_input(0);
            (connection, client)
        };
        let (full, first) = sends(frame(BINARY, &whole(45_000)));
        assert!(driver.until(PATIENCE, || full.held_input() == 45_004));
        let (waits, second) = sends(cut(&whole(40_000), 4));
        assert!(driver.until(PATIENCE, || room.is_short()));
        // A record is read once it has room: the client may hold nothing yet.
        let held = waits.held_input();
        assert!(held < 2 * READ_BUFFER, "{}: {held}", driver.name());
        // The end of its handshake, and no packet.
        assert_eq!(waits.queued_incoming(), 1);
        full.settle_input(45_004, Owes::Nothing);
        assert!(driver.until(PATIENCE, || waits.held_input() == 40_004));
        for (connection, client) in [(full, first), (waits, second)] {
            ends(&driver, &connection);
            client.join().unwrap();
        }
    }
}

/// A client that the frames or the request put at fault reads why, then the
/// end of the TLS session: nothing cut its connection.
#[test]
fn the_last_words_are_read_over_tls() {
    let pki = pki();
    let close = |status: u16| [&[CLOSE, 2], &status.to_be_bytes()[..]].concat();
    let refused = EXAMPLE.replace(": mqtt\r\n", ": mqttv3.1\r\n");
    for driver in Driver::both() {
        for (said, code, answer) in [
            (frame(0x81, b"text"), "ws_text_frame", close(1003)),
            (vec![BINARY, 1, 0], "ws_unmasked_frame", close(1002)),
            (refused.clone().into_bytes(), "ws_subprotocol", Vec::new()),
        ] {
            let case = format!("{}, {code}", driver.name());
            let opened = !answer.is_empty();
            let (connection, client) = with_client(
                &driver,
                &pki,
                |_| {},
                move |mut client| {
                    if opened {
                        opens(&mut client);
                    }
                    client.write_all(&said).unwrap();
                    to_the_end(&mut client)
                },
            );
            let ended = driver.until(PATIENCE, || connection.is_finished());
            assert!(ended, "{case}");
            let (heard, clean) = client.join().unwrap();
            assert!(clean, "{case}: the TLS session is cut");
            if answer.is_empty() {
                let heard = String::from_utf8(heard).unwrap();
                assert!(heard.starts_with("HTTP/1.1 400 "), "{case}: {heard}");
                assert!(heard.ends_with("subprotocol mqtt.\r\n"), "{case}: {heard}");
            } else {
                assert_eq!(heard, answer, "{case}");
            }
        }
    }
}

/// The Close and the end of the TLS session leave in as many parts as the socket
/// takes. What it has not taken in their time is never sent.
#[test]
fn a_close_over_tls_leaves_as_the_socket_takes_it() {
    use ScriptedWrite::{AtMost, Interrupted, WouldBlock};
    let pki = pki();
    let blocked = [&[AtMost(9)][..], &[WouldBlock; 1_000]].concat();
    for driver in Driver::both() {
        for (script, whole) in [
            (&[Interrupted][..], true),
            (&[WouldBlock], true),
            (&[AtMost(9), WouldBlock], true),
            (&[AtMost(30), Interrupted], true),
            (&blocked[..], false),
        ] {
            let case = format!("{}, {:?}", driver.name(), &script[..script.len().min(2)]);
            let (opened, open) = mpsc::channel();
            let (connection, client) = with_client(
                &driver,
                &pki,
                |_| {},
                move |mut client| {
                    opens(&mut client);
                    opened.send(()).unwrap();
                    if whole {
                        return to_the_end(&mut client);
                    }
                    let mut raw = Vec::new();
                    client.sock.read_to_end(&mut raw).unwrap();
                    (raw, false)
                },
            );
            told(&driver, &open, || {});
            connection.script_writes(script);
            ends(&driver, &connection);
            let (heard, clean) = client.join().unwrap();
            assert_eq!(clean, whole, "{case}");
            if whole {
                assert_eq!(frames(&heard), [(CLOSE, vec![0x03, 0xe8])], "{case}");
            } else {
                assert_eq!(heard.len(), 9, "{case}: {heard:02x?}");
            }
        }
    }
}

/// As on plain TCP, a Ping that waited for the broker is no packet.
#[test]
fn a_ping_behind_a_stopped_input_is_not_heard_over_tls() {
    let pki = pki();
    for driver in Driver::both() {
        for (said, is_heard) in [
            (frame(PING, b"ping"), false),
            (
                [frame(BINARY, &[0xc0, 0]), frame(PING, b"ping")].concat(),
                true,
            ),
        ] {
            let case = format!("{}, {said:02x?}", driver.name());
            let (tells, told_by) = mpsc::channel();
            let (stopped, stops) = mpsc::channel::<()>();
            let (connection, client) = with_client(
                &driver,
                &pki,
                |_| {},
                move |mut client| {
                    opens(&mut client);
                    tells.send(()).unwrap();
                    stops.recv().unwrap();
                    let packets = [0xc0, 0].repeat(INPUT_SLOTS + 1);
                    client.write_all(&frame(BINARY, &packets)).unwrap();
                    stops.recv().unwrap();
                    client.write_all(&said).unwrap();
                    let mut pong = [0; 6];
                    client.read_exact(&mut pong).unwrap();
                    tells.send(()).unwrap();
                    to_the_end(&mut client)
                },
            );
            told(&driver, &told_by, || {});
            let mut incoming = VecDeque::new();
            // The end of the handshake has a place there.
            connection.drain_incoming(&mut incoming, INPUT_SLOTS);
            stopped.send(()).unwrap();
            assert!(
                driver.until(PATIENCE, || connection.leaves_unread()),
                "{case}"
            );
            let before = connection.heard_mark();
            stopped.send(()).unwrap();
            let waits = || connection.may_have_heard_since(before);
            assert!(driver.until(PATIENCE, waits), "{case}");
            told(&driver, &told_by, || {
                connection.drain_incoming(&mut incoming, INPUT_SLOTS);
            });
            assert_eq!(connection.heard_mark() != before, is_heard, "{case}");
            ends(&driver, &connection);
            client.join().unwrap();
        }
    }
}
