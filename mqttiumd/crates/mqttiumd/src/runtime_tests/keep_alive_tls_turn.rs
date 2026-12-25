//! Keep Alive and the TLS input turn. A turn reads ciphertext and frames
//! the plaintext it decrypts; Keep Alive, judged between two turns, finds
//! the socket empty and no turn reading. Whatever the turn read must then
//! be recorded heard: a turn that leaves its loop after a read and before
//! the parser has framed what it decrypted leaves a healthy client's packet
//! unrecorded with nothing left to read, and the client is closed as
//! silent.
use super::*;
use crate::mono::Frozen;
use crate::net::reactor::Reactors;

/// A TLS peer connected with Keep Alive 1, its CONNACK read and its
/// transport at rest; on `pool` when one is given, a reactor of the
/// test's own.
fn quiet_tls_peer(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    pool: Option<&Reactors>,
    client_id: &[u8],
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) {
    let (generation, mut client) = tls_test_client_on(runtime, directory, pool);
    while client.conn.is_handshaking() {
        client.conn.complete_io(&mut client.sock).unwrap();
    }
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 1,
                ..connect_packet(client_id)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    until(runtime, |r| !r.peers[&generation].io.has_pending_written());
    thread::sleep(Duration::from_millis(50));
    pump(runtime);
    assert!(
        runtime.peers[&generation].io.last_heard().is_none(),
        "the transport heard a packet before the test's records"
    );
    (generation, client)
}

/// Seals one record per `chunk` on `client` without sending it: the
/// ciphertext, and the length of each record.
fn records(
    client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    chunks: impl IntoIterator<Item = Vec<u8>>,
) -> (Vec<u8>, Vec<usize>) {
    let (mut wire, mut lengths) = (Vec::new(), Vec::new());
    for chunk in chunks {
        client.conn.writer().write_all(&chunk).unwrap();
        let mut record = Vec::new();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut record).unwrap();
        }
        lengths.push(record.len());
        wire.extend_from_slice(&record);
    }
    (wire, lengths)
}

/// Stops the transport at the end of its next TLS input turn that may
/// read: the first receiver says it got there, the sender lets it go on.
fn stop_after_read_turn(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (reached, at_end) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    runtime.peers[&generation].io.after_read_turn(move || {
        let _ = reached.send(());
        let _ = released.recv_timeout(PATIENCE);
    });
    (at_end, release)
}

fn closed(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    !runtime.peers.contains_key(&generation)
        || runtime.closing_generations.contains_key(&generation)
        || runtime.peers[&generation].closing().is_some()
}

/// A PUBLISH that spans one burst of records, each read by its own `recv`:
/// the last read of the turn takes its last record and empties the socket.
/// The turn frames the PUBLISH before it ends, so Keep Alive, judged past
/// its deadline once the turn has ended, finds the packet heard.
#[test]
fn a_packet_completed_by_the_last_read_of_a_tls_turn_is_heard_in_that_turn() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = quiet_tls_peer(runtime, directory, None, b"tls-last-read");
        // 1024 bytes of QoS 0 PUBLISH, in `BURST` records of 16 bytes.
        let mut publish = vec![0x30, 0xfd, 0x07, 0, 1, b't'];
        publish.resize(1024, b'p');
        let (wire, lengths) = records(
            &mut client,
            publish
                .chunks(publish.len() / net::BURST)
                .map(<[u8]>::to_vec),
        );
        assert_eq!(lengths.len(), net::BURST);
        let reads: Vec<_> = lengths
            .iter()
            .map(|&length| net::ScriptedRead::AtMost(length))
            .collect();
        runtime.peers[&generation].io.script_reads(&reads);
        let before = runtime.peers[&generation].io.socket_reads();
        let (at_end, release) = stop_after_read_turn(runtime, generation);
        // One and a half Keep Alive pass since the CONNECT was taken, then
        // the PUBLISH arrives.
        thread::sleep(Duration::from_millis(keep_alive_ms(1) + 100));
        client.sock.write_all(&wire).unwrap();
        at_end
            .recv_timeout(PATIENCE)
            .expect("the transport ended a turn that read the records");
        let reads = runtime.peers[&generation].io.socket_reads() - before;
        // The turn has not said yet that it no longer reads: the record alone
        // tells what it heard.
        let heard = runtime.peers[&generation].io.last_heard();
        runtime
            .peer_deadline_check(generation, crate::mono::now(), false, false)
            .unwrap();
        let closed = closed(runtime, generation);
        release.send(()).unwrap();
        assert_eq!(reads, net::BURST, "one read per record, in one turn");
        assert!(heard.is_some(), "the turn did not record the PUBLISH");
        assert!(
            !closed,
            "Keep Alive closed a peer whose PUBLISH its TLS turn had read"
        );
    });
}

/// A TLS input turn reads the socket at most `BURST` times, then yields
/// its reactor thread: a PUBLISH that spans two bursts of records takes
/// two turns, the first ending with half the records still in the socket.
#[test]
fn a_tls_input_turn_reads_at_most_one_burst() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = quiet_tls_peer(runtime, directory, None, b"tls-one-burst");
        // 2048 bytes of QoS 0 PUBLISH, in `2 * BURST` records of 16 bytes.
        let mut publish = vec![0x30, 0xfd, 0x0f, 0, 1, b't'];
        publish.resize(2048, b'p');
        let (wire, lengths) = records(&mut client, publish.chunks(16).map(<[u8]>::to_vec));
        assert_eq!(lengths.len(), 2 * net::BURST);
        let reads: Vec<_> = lengths
            .iter()
            .map(|&length| net::ScriptedRead::AtMost(length))
            .collect();
        runtime.peers[&generation].io.script_reads(&reads);
        let before = runtime.peers[&generation].io.socket_reads();
        let (at_end, release) = stop_after_read_turn(runtime, generation);
        client.sock.write_all(&wire).unwrap();
        at_end
            .recv_timeout(PATIENCE)
            .expect("the transport ended a turn that read the records");
        let reads = runtime.peers[&generation].io.socket_reads() - before;
        let heard = runtime.peers[&generation].io.last_heard();
        release.send(()).unwrap();
        assert_eq!(reads, net::BURST, "the first turn read one burst");
        assert!(heard.is_none(), "half a PUBLISH was framed");
        until(runtime, |r| r.peers[&generation].io.last_heard().is_some());
    });
}

/// Lets a stopped transport go on when dropped, on return or on unwind.
struct Release(std::sync::mpsc::Sender<()>);

impl Drop for Release {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// A peer that sends TLS records carrying no application byte (key
/// updates, empty application data) and no MQTT packet keeps ciphertext in
/// its socket: Keep Alive, past its deadline, defers to read it, and the
/// records frame nothing. The deferral lasts at most the partial-packet
/// timeout from the first one: the peer, silent at the MQTT level, is
/// then closed for Keep Alive. Here the transport stops after a turn that
/// read some of the records, the rest still in the socket, on a reactor
/// of the test's own; the deadline is judged on a frozen clock moved one
/// step at a time, over the grace and two seconds past it.
#[test]
fn records_without_application_bytes_defer_keep_alive_for_a_bounded_grace() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) =
            quiet_tls_peer(runtime, directory, Some(&pool), b"tls-empty-records");
        let (mut wire, mut lengths) = (Vec::new(), Vec::new());
        for _ in 0..20 {
            client.conn.refresh_traffic_keys().unwrap();
            let mut record = Vec::new();
            while client.conn.wants_write() {
                client.conn.write_tls(&mut record).unwrap();
            }
            lengths.push(record.len());
            wire.extend_from_slice(&record);
        }
        let mut reads: Vec<_> = lengths[..10]
            .iter()
            .map(|&length| net::ScriptedRead::AtMost(length))
            .collect();
        reads.push(net::ScriptedRead::Interrupted);
        runtime.peers[&generation].io.script_reads(&reads);
        let (at_end, release) = stop_after_read_turn(runtime, generation);
        let release = Release(release);
        client.sock.write_all(&wire).unwrap();
        at_end
            .recv_timeout(PATIENCE)
            .expect("the transport ended a turn that read the records");
        // Past one and a half Keep Alive since the CONNECT was taken, the
        // deadline is checked as passes do, until the peer is closed.
        let peer = &runtime.peers[&generation];
        let due = peer.last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(1))
            + Duration::from_nanos(1);
        let clock = Frozen::at(due.max(Instant::now()));
        let first = clock.now();
        let give_up = first + READ_DEFER_GRACE + Duration::from_secs(2);
        while !closed(runtime, generation) && clock.now() < give_up {
            runtime
                .peer_deadline_check(generation, clock.now(), false, false)
                .unwrap();
            if !closed(runtime, generation) {
                clock.advance(Duration::from_millis(20));
            }
        }
        let after = clock.now() - first;
        let code = runtime
            .peers
            .get(&generation)
            .and_then(|p| p.closing())
            .map(|(code, _)| code);
        drop(release);
        assert!(
            closed(runtime, generation),
            "a peer that sent no MQTT packet for {after:?} past its Keep Alive is open"
        );
        assert_eq!(code, Some("keep_alive"));
        assert!(
            after >= READ_DEFER_GRACE,
            "closed {after:?} after the first deferral, before the grace"
        );
    });
}

/// The transport has stopped reading, its lane full, and holds the plaintext
/// of the record that it read last: the socket is empty and the peer has
/// spoken. It is not judged, and is served once the lane has room.
#[test]
fn keep_alive_does_not_judge_a_tls_client_whose_plaintext_the_transport_holds() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = quiet_tls_peer(runtime, directory, None, b"tls-held");
        let packets = net::INPUT_SLOTS + 10;
        client.write_all(&[0xc0, 0].repeat(packets)).unwrap();
        client.flush().unwrap();
        let unheard = |runtime: &Runtime<'_>| {
            let io = &runtime.peers[&generation].io;
            io.leaves_unread() && io.may_have_heard_since(io.heard_mark())
        };
        let deadline = Instant::now() + PATIENCE;
        while !unheard(runtime) {
            assert!(Instant::now() < deadline, "the transport did not stop");
            thread::sleep(Duration::from_millis(1));
        }
        let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(1))
            + READ_DEFER_GRACE * 3;
        runtime
            .peer_deadline_check(generation, due, false, false)
            .unwrap();
        assert!(!closed(runtime, generation), "closed as silent");
        for _ in 0..packets {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(!unheard(runtime));
        for _ in 0..packets {
            assert_eq!(read_frame(&mut client), (0xd0, Vec::new()), "PINGRESP");
        }
    });
}
