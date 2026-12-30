//! The room of the packets that arrive, from the core's side: what it admits
//! goes back, and what waits for its client alone is told as soon as it does.
use super::ends_take_their_turn::{at_its_limit, end_wait};
use super::*;

/// The packet of `first` and `body`, as a client writes it.
fn wire(first: u8, body: &[u8]) -> Vec<u8> {
    let mut bytes = vec![first];
    let mut rest = body.len();
    loop {
        let low = (rest % 128) as u8;
        rest /= 128;
        bytes.push(if rest > 0 { low | 0x80 } else { low });
        if rest == 0 {
            break;
        }
    }
    bytes.extend_from_slice(body);
    bytes
}

/// A PUBLISH of MQTT 3.1.1 on `t`, whose payload has `length` bytes.
pub(super) fn message(qos: u8, id: u8, length: usize) -> Vec<u8> {
    let mut body = vec![0, 1, b't', 0, id];
    body.resize(5 + length, b'p');
    wire(0x30 | qos << 1, &body)
}

/// A room of 50,000 bytes for the connections made from now on.
pub(super) fn small_room(runtime: &mut Runtime<'_>) -> Arc<net::InputRoom> {
    let room = Arc::new(net::InputRoom::new(50_000, net::PACKET_ROOM));
    runtime.input_room = Arc::clone(&room);
    room
}

fn connected(
    runtime: &mut Runtime<'_>,
    name: &[u8],
    version: codec::Version,
) -> (ConnectionGeneration, TcpStream) {
    connected_for(runtime, name, version, 0)
}

pub(super) fn connected_for(
    runtime: &mut Runtime<'_>,
    name: &[u8],
    version: codec::Version,
    keep_alive: u16,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        version,
        keep_alive,
        ..connect_packet(name)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// A frame that no command of the core counts.
fn frame(bytes: Vec<u8>) -> net::Write {
    net::Write {
        expiry: None,
        correlation: None,
        bytes: net::FrameBytes::from(bytes),
        payload: None,
        report: net::WriteReport::None,
        live: None,
    }
}

/// The exchanges that a client may have open, and one more.
const LAST: u8 = crate::capacities::DEFAULT_INFLIGHT as u8;
const OVER: u8 = LAST + 1;

/// `UNREAD` messages for a client that does not read them. They are more than
/// what its socket takes.
const UNREAD: usize = 8;
fn fill_output(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    for _ in 0..UNREAD {
        let unread = frame(message(0, 0, 1_000_000));
        runtime.peers[&generation]
            .io
            .try_send_outgoing(unread)
            .unwrap();
    }
}

/// Its client reads them.
#[track_caller]
fn read_unread(runtime: &mut Runtime<'_>, client: &mut TcpStream) {
    for _ in 0..UNREAD {
        assert_eq!(served_frame(runtime, client).0, 0x30);
    }
}

/// Waits for the transports, the core doing nothing meanwhile.
#[track_caller]
pub(super) fn until_read(done: impl Fn() -> bool) {
    let end = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < end, "the transports did not read it");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Each packet of more than nine bytes counts until the core has admitted it,
/// or served its last filter, whatever it is and however it ends.
#[test]
fn what_the_core_admits_gives_its_room_back() {
    with_runtime(128, |runtime, _| {
        let room = Arc::clone(&runtime.input_room);
        let (generation, mut client) = connected(runtime, b"sends-all", codec::Version::V5);
        let mut filters = vec![0, 1, 0];
        for index in 0..300u16 {
            filters.extend_from_slice(&[0, 10]);
            filters.extend_from_slice(format!("filter-{index:03}").as_bytes());
            filters.push(1);
        }
        let mut names = vec![0, 2, 0];
        for index in 0..300u16 {
            names.extend_from_slice(&[0, 10]);
            names.extend_from_slice(format!("filter-{index:03}").as_bytes());
        }
        let publish = |first: u8, id: &[u8]| {
            let mut body = [&[0, 1, b't'][..], id, &[0]].concat();
            body.resize(9_000, b'p');
            wire(first, &body)
        };
        // A reason string of 3,000 bytes, in a PUBREL that ends the exchange
        // and in one that ends nothing.
        let pubrel = |id: u8| {
            let mut body = vec![0, id, 0, 0xbb, 0x17, 0x1f, 0x0b, 0xb8];
            body.resize(body.len() + 3_000, b'r');
            wire(0x62, &body)
        };
        for (packet, answer) in [
            (wire(0x82, &filters), 0x90),
            (publish(0x32, &[0, 3]), 0x40),
            (publish(0x34, &[0, 4]), 0x50),
            (pubrel(4), 0x70),
            (pubrel(5), 0x70),
            (publish(0x30, &[]), 0),
            (wire(0xa2, &names), 0xb0),
        ] {
            client.write_all(&packet).unwrap();
            if answer != 0 {
                assert_eq!(served_frame(runtime, &mut client).0, answer);
            }
        }
        until(runtime, |_| room.count() == 0);
        // Each on its own fills most of the 2 KiB of a connection, and none
        // takes room: these are given back too.
        for id in 6..=9 {
            let body = [&[0, 1, b't', 0, id, 0][..], &[b'p'; 1_800]].concat();
            client.write_all(&wire(0x32, &body)).unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x40);
        }
        until(runtime, |r| r.peers[&generation].io.held_input() == 0);
        assert_eq!(room.count(), 0);
    });
}

/// A client whose places all wait for its PUBREL keeps the room of what it
/// sent behind them: the first of those that wait is told when the last PUBREC
/// is written, and goes past the limit.
#[test]
fn the_last_pubrec_wakes_the_first_in_the_line() {
    with_runtime(128, |runtime, _| {
        let room = small_room(runtime);
        let (holds, mut holder) = connected(runtime, b"holds", codec::Version::V311);
        let (waits, mut waiter) = connected(runtime, b"waits", codec::Version::V311);
        let mut burst: Vec<u8> = (1..=LAST).flat_map(|id| message(2, id, 1)).collect();
        burst.extend(message(2, OVER, 45_000));
        holder.write_all(&burst).unwrap();
        until_read(|| runtime.peers[&holds].io.whole_input() > 45_000);
        waiter.write_all(&message(1, 1, 40_000)).unwrap();
        until_read(|| room.is_short());
        assert!(runtime.peers[&waits].io.held_input() < 40_000);
        assert_eq!(served_frame(runtime, &mut waiter), (0x40, vec![0, 1]));
        assert!(runtime.peers[&holds].deferred_publish().is_some());
        until(runtime, |_| !room.is_short());
        for id in 1..=LAST {
            assert_eq!(served_frame(runtime, &mut holder), (0x50, vec![0, id]));
        }
        // One PUBREL is enough for the last message.
        holder.write_all(&[0x62, 2, 0, 1]).unwrap();
        assert_eq!(served_frame(runtime, &mut holder), (0x70, vec![0, 1]));
        assert_eq!(served_frame(runtime, &mut holder), (0x50, vec![0, OVER]));
        until(runtime, |_| room.count() == 0);
    });
}

/// So does a client that does not read, long before its output is full: the
/// answer that frees one of its places cannot leave, whether the others
/// wait for the same or for its PUBREL.
#[test]
fn an_answer_that_cannot_leave_wakes_the_first_in_the_line() {
    for pubrels in [0, LAST - 1] {
        with_runtime(128, |runtime, _| {
            let room = small_room(runtime);
            let (holds, mut holder) = connected(runtime, b"holds", codec::Version::V311);
            let (_, mut waiter) = connected(runtime, b"waits", codec::Version::V311);
            for id in 1..=pubrels {
                holder.write_all(&message(2, id, 1)).unwrap();
                assert_eq!(served_frame(runtime, &mut holder), (0x50, vec![0, id]));
            }
            fill_output(runtime, holds);
            let mut burst: Vec<u8> = (pubrels + 1..=LAST)
                .flat_map(|id| message(1, id, 1))
                .collect();
            burst.extend(message(1, OVER, 45_000));
            holder.write_all(&burst).unwrap();
            until_read(|| runtime.peers[&holds].io.whole_input() > 45_000);
            waiter.write_all(&message(1, 1, 40_000)).unwrap();
            until_read(|| room.is_short());
            assert_eq!(served_frame(runtime, &mut waiter), (0x40, vec![0, 1]));
            assert!(runtime.peers[&holds].deferred_publish().is_some());
            // It reads again, and its last message is admitted.
            read_unread(runtime, &mut holder);
            for id in pubrels + 1..=OVER {
                assert_eq!(served_frame(runtime, &mut holder), (0x40, vec![0, id]));
            }
            until(runtime, |_| room.count() == 0);
        });
    }
}

/// An end that waits for a place gets its time again when its client has taken
/// some bytes, as the answers that free one may be among the next. An end for
/// room does not: others wait for it.
#[test]
fn an_end_for_room_gives_no_new_time_to_a_client_that_reads() {
    for code in ["eof", net::ROOM_NEEDED] {
        with_runtime(128, |runtime, _| {
            let (ends, mut client) = connected(runtime, b"ends", codec::Version::V311);
            // It has ended its input and reads nothing: the limit of a write,
            // which is short then, is never reached.
            (runtime.peers[&ends].io).set_write_clock(&[Instant::now()]);
            fill_output(runtime, ends);
            let burst: Vec<u8> = (1..=OVER).flat_map(|id| message(1, id, 1)).collect();
            client.write_all(&burst).unwrap();
            client.shutdown(std::net::Shutdown::Write).unwrap();
            until(runtime, |r| {
                r.peers[&ends].deferred_publish().is_some()
                    && r.window_releases(ends).count() == usize::from(LAST)
                    && r.peers[&ends].io.output_progress().taken > 0
                    && end_wait(r, ends).is_some_and(|wait| wait.input.is_some())
            });
            let cold = runtime.peers.get_mut(&ends).unwrap().cold_mut();
            let wait = cold.end_wait.as_mut().unwrap();
            wait.taken = 0;
            wait.input.as_mut().unwrap().code = code;
            at_its_limit(runtime, ends);
            let over = runtime.end_at_limit(ends, Instant::now());
            assert_eq!(over, code == net::ROOM_NEEDED, "{code}");
        });
    }
}

/// A client whose output is full keeps the room of the message that is owed the
/// next answer: the first of those that wait is told, and goes past the limit.
#[test]
fn an_output_that_becomes_full_wakes_the_first_in_the_line() {
    with_runtime(128, |runtime, _| {
        let room = small_room(runtime);
        let (holds, mut holder) = connected(runtime, b"holds", codec::Version::V311);
        let (waits, mut waiter) = connected(runtime, b"waits", codec::Version::V311);
        fill_output(runtime, holds);
        // Then its lane, once the socket takes nothing more of it.
        let (mut pings, mut quiet) = (0, 0);
        while quiet < 3 {
            let before = pings;
            let io = &runtime.peers[&holds].io;
            while io.try_send_outgoing(frame(vec![0xd0, 0])).is_ok() {
                pings += 1;
            }
            quiet = if pings == before { quiet + 1 } else { 0 };
            thread::sleep(Duration::from_millis(10));
        }
        holder.write_all(&message(1, 1, 1)).unwrap();
        until(runtime, |r| r.peers[&holds].blocked_output().is_some());
        holder.write_all(&message(1, 2, 45_000)).unwrap();
        until_read(|| runtime.peers[&holds].io.whole_input() > 45_000);
        waiter.write_all(&message(1, 1, 40_000)).unwrap();
        until_read(|| room.is_short());
        assert!(runtime.peers[&waits].io.held_input() < 40_000);
        assert_eq!(served_frame(runtime, &mut waiter), (0x40, vec![0, 1]));
        assert!(runtime.peers[&holds].io.held_input() > 45_000);
        // It reads again, and its message is admitted.
        read_unread(runtime, &mut holder);
        for _ in 0..pings {
            assert_eq!(served_frame(runtime, &mut holder).0, 0xd0);
        }
        for id in 1..=2 {
            assert_eq!(served_frame(runtime, &mut holder), (0x40, vec![0, id]));
        }
        until(runtime, |_| room.count() == 0);
    });
}

/// A long answer keeps its own bytes in the room, and no more of its request,
/// until it has left: a client that reads nothing has no more of them waiting
/// than there is room for. A short one keeps nothing.
#[test]
fn an_unread_answer_keeps_its_room_until_it_has_left() {
    with_runtime(128, |runtime, _| {
        let room = small_room(runtime);
        let (reader, mut client) = connected(runtime, b"reader", codec::Version::V5);
        runtime.peers[&reader].io.hold_output(true);
        // Of too many levels to be served: answered without the core.
        let refused = [&[0, 201][..], &[b'/'; 201], &[0]].concat();
        let served = b"\0\x01a\0".to_vec();
        let requests = [
            (1, &served, 3_000),
            (2, &served, 20),
            (3, &refused, 150),
            (4, &served, 5_000),
        ];
        let mut kept = 0;
        for (id, filter, filters) in requests {
            let body = [&[0, id, 0][..], &filter.repeat(filters)].concat();
            client.write_all(&wire(0x82, &body)).unwrap();
            until_read(|| runtime.peers[&reader].io.held_input() >= kept + body.len());
            if filters > 20 {
                // Its header, its identifier and its properties, then a code
                // for each filter.
                kept += 3 + 3 + filters;
            }
            until(runtime, |r| r.peers[&reader].io.held_input() == kept);
            assert_eq!(room.count(), kept - 2_048);
        }
        // Its client reads.
        runtime.peers[&reader].io.hold_output(false);
        for (id, _, filters) in requests {
            let (first, body) = served_frame(runtime, &mut client);
            assert_eq!((first, body[1], body.len()), (0x90, id, 3 + filters));
        }
        until(runtime, |r| r.peers[&reader].io.held_input() == 0);
        assert_eq!(room.count(), 0);
    });
}

/// What a connection leaves goes back when the core drops it, the packets that
/// waited for its client among them.
#[test]
fn a_client_that_leaves_gives_back_what_waited_for_it() {
    with_runtime(128, |runtime, _| {
        let room = small_room(runtime);
        let (holds, mut holder) = connected(runtime, b"holds", codec::Version::V311);
        let mut burst: Vec<u8> = (1..=LAST).flat_map(|id| message(2, id, 1)).collect();
        burst.extend(message(2, OVER, 20_000));
        burst.extend(message(2, OVER + 1, 20_000));
        holder.write_all(&burst).unwrap();
        until(runtime, |r| {
            r.peers[&holds].deferred_publish().is_some() && room.count() > 37_000
        });
        drop(holder);
        until(runtime, |r| !r.peers.contains_key(&holds));
        until(runtime, |_| room.count() == 0);
    });
}

/// A short message has no byte that counts, but its place behind a publication
/// that waits for a PUBREL does. The room comes back as the client ends its exchanges.
#[test]
fn the_places_behind_a_waiting_publication_count() {
    with_runtime(128, |runtime, _| {
        let room = Arc::clone(&runtime.input_room);
        let (holds, mut holder) = connected(runtime, b"holds", codec::Version::V311);
        let mut burst: Vec<u8> = (1..=OVER).flat_map(|id| message(2, id, 1)).collect();
        burst.extend(wire(0x30, &[0, 1, b't']).repeat(BEHIND_PACKETS));
        holder.write_all(&burst).unwrap();
        let kept = |r: &Runtime<'_>| {
            let cold = r.peers[&holds].cold.as_deref();
            cold.map_or(0, |cold| cold.behind.iter().len())
        };
        until(runtime, |r| kept(r) == BEHIND_PACKETS);
        // Each place holds its packet and its identifier, and the first 2,048
        // bytes of a connection do not count.
        let places = BEHIND_PACKETS * (size_of::<behind::Packet>() + size_of::<u16>());
        until(runtime, |_| room.count() >= places - 2_048);
        for _ in 0..LAST {
            assert_eq!(served_frame(runtime, &mut holder).0, 0x50);
        }
        for id in 1..=LAST {
            holder.write_all(&[0x62, 2, 0, id]).unwrap();
        }
        let mut answers = [0; 16];
        for _ in 0..=OVER {
            let kind = usize::from(served_frame(runtime, &mut holder).0 >> 4);
            answers[kind] += 1;
            if kind == 5 {
                holder.write_all(&[0x62, 2, 0, OVER]).unwrap();
            }
        }
        assert_eq!((answers[5], answers[7]), (1, usize::from(OVER)));
        until(runtime, |r| r.peers[&holds].io.held_input() == 0);
        assert_eq!(room.count(), 0);
    });
}

/// A CONNECT counts until its session is open, and what its client sends behind
/// it waits for that.
#[test]
fn a_connect_gives_its_room_back_when_its_session_opens() {
    with_runtime(128, |runtime, _| {
        let room = Arc::clone(&runtime.input_room);
        let (generation, mut client) = peer(runtime);
        // A Will of 10,000 bytes.
        let mut connect = b"\0\x04MQTT\x04\x06\0\0\0\x04will\0\x01w".to_vec();
        connect.extend(10_000u16.to_be_bytes());
        connect.resize(connect.len() + 10_000, b'w');
        let length = connect.len() + 3;
        let mut bytes = wire(0x10, &connect);
        bytes.extend(message(1, 1, 20_000));
        client.write_all(&bytes).unwrap();
        until_read(|| room.connects() == length - 2_048);
        until_read(|| runtime.peers[&generation].io.queued_incoming() == 1);
        assert_eq!(runtime.peers[&generation].io.held_input(), 2_048);
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        assert_eq!(room.connects(), 0);
        assert_eq!(served_frame(runtime, &mut client), (0x40, vec![0, 1]));
        until(runtime, |r| r.peers[&generation].io.held_input() == 0);
        assert_eq!((room.count(), room.connects()), (0, 0));
    });
}
