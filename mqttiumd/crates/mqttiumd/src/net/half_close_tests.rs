//! The end of the peer's input on a plain TCP transport: the transport
//! reads no more, reports the end behind the packets it read, keeps
//! writing until the core closes it, and still ends at once on a failure
//! of its socket or at the write limit of a frame the peer does not read.

use super::*;
use mqttiumd_contract::ids::{EffectSeq, RunEpoch, SessionId};
use std::net::TcpListener;

fn pair() -> (Connection, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    (spawn(server).unwrap(), peer)
}

/// A connection whose task only the test runs, turn by turn, and the peer
/// of its socket.
fn manual() -> (Connection, Task, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    let (_, connection) = open(server, Wake::new(), None, false).unwrap();
    let task = Task {
        core: Arc::clone(&connection.core),
        clock: Arc::new(SystemClock::new().unwrap()),
        leftover: None,
        parser: Parser::default(),
        stalled: None,
        active: None,
        read_owed: false,
        short_rests: false,
        may_hold_wakes: false,
        watermark: Watermark::default(),
        paused: None,
    };
    (connection, task, peer)
}

/// Runs `task` until a turn moves nothing or it fails, at most `limit` turns.
fn run(task: &mut Task, limit: usize) -> Result<(), &'static str> {
    let mut scratch = ReactorScratch::new();
    for _ in 0..limit {
        if !task.turn(&mut scratch)?.progress {
            break;
        }
    }
    Ok(())
}

/// The next item of the lane towards the core, as text: a packet by its
/// first byte, any other item by its form.
fn next(connection: &Connection) -> String {
    match connection.incoming.recv_timeout(Duration::from_secs(5)) {
        Ok(Incoming::Packet { first, .. }) => format!("Packet {first:#04x}"),
        Ok(other) => format!("{other:?}"),
        Err(error) => format!("nothing ({error:?})"),
    }
}

fn within(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Closes `connection` as the core does and waits for its end.
fn close(connection: &Connection) -> Option<&'static str> {
    connection.close();
    within(
        "the transport outlived its close",
        Duration::from_secs(5),
        || connection.is_finished(),
    );
    connection.terminal_reason()
}

fn correlation(sequence: u64) -> Option<(EffectId, ConnectionKey)> {
    Some((
        EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(1),
            sequence: EffectSeq::new(sequence),
        },
        ConnectionKey {
            session: SessionId::new(1),
            generation: ConnectionGeneration::new(1),
        },
    ))
}

/// A server DISCONNECT of reason `reason`.
fn disconnect(reason: u8, correlation: Option<(EffectId, ConnectionKey)>) -> Write {
    Write {
        correlation,
        bytes: FrameBytes::from_slice(&[0xe0, 2, reason, 0]),
        payload: None,
        expiry: None,
        report: WriteReport::Complete,
    }
}

/// The next write receipt of `connection`.
fn receipt(connection: &Connection) -> String {
    match connection.written.recv_timeout(Duration::from_secs(5)) {
        Ok(written) => format!("{written:?}"),
        Err(error) => format!("nothing ({error:?})"),
    }
}

/// Holds the next socket read of `connection`: returns the receiver that
/// hears the read reached and the sender that releases it.
fn hold_next_read(
    connection: &Connection,
) -> (
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::SyncSender<()>,
) {
    let (reached, at_read) = std::sync::mpsc::sync_channel(1);
    let (release, held) = std::sync::mpsc::sync_channel(1);
    *connection.core.read_hold.lock().unwrap() = Some((reached, held));
    (at_read, release)
}

/// Waits until the read `hold_next_read` armed is reached.
fn reached(at_read: &std::sync::mpsc::Receiver<()>) {
    at_read
        .recv_timeout(Duration::from_secs(5))
        .expect("set-up: the transport never read the end");
}

/// Fills the socket of `connection` towards a peer that reads nothing,
/// until it takes no more bytes; returns how many it took.
fn fill(connection: &Connection) -> usize {
    let chunk = vec![0u8; 64 * 1024];
    let mut quiet = 0;
    let mut total = 0usize;
    while quiet < 3 {
        let mut took = 0usize;
        loop {
            match (&connection.core.stream).write(&chunk) {
                Ok(count) => took += count,
                Err(error) if retryable(&error) => break,
                Err(error) => panic!("filling the socket: {error}"),
            }
        }
        total += took;
        quiet = if took == 0 { quiet + 1 } else { 0 };
        std::thread::sleep(Duration::from_millis(20));
    }
    total
}

/// The peer's DISCONNECT then its end of stream, as libmosquitto sends
/// them (`shutdown(SHUT_WR)`): the transport reports the packet, then the
/// end, and stays open until the core closes it; then the peer reads the
/// end of the stream.
#[test]
fn the_peers_end_after_its_disconnect_leaves_the_transport_open_until_the_close() {
    let (connection, mut peer) = pair();
    peer.write_all(&[0xe0, 0]).unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    assert_eq!(next(&connection), "Packet 0xe0");
    assert_eq!(
        next(&connection),
        r#"InputEnded { code: "eof" }"#,
        "the transport retired on the peer's end"
    );
    assert!(
        !connection.is_finished(),
        "{:?}",
        connection.terminal_reason()
    );
    assert_eq!(close(&connection), Some("cancelled"));
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty(), "{rest:02x?}");
}

/// The end of the stream inside a packet is reported as such, the end of
/// a stream between packets as a plain end.
#[test]
fn the_end_inside_a_packet_is_reported_apart_from_a_plain_end() {
    for (bytes, code) in [(&[0x34, 3, 0][..], "truncated_packet"), (&[][..], "eof")] {
        let (connection, mut peer) = pair();
        peer.write_all(bytes).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        assert_eq!(
            next(&connection),
            format!("InputEnded {{ code: {code:?} }}"),
            "the transport retired on the peer's end"
        );
        assert!(!connection.is_finished());
        assert_eq!(close(&connection), Some("cancelled"));
    }
}

/// A header the transport refuses, then the peer's end, both read before
/// the core queues its DISCONNECT (the core is late): the DISCONNECT is
/// written all the same, its receipt is complete, and the end of the
/// stream follows the close.
#[test]
fn a_reply_queued_after_a_refused_header_and_the_end_is_written_whole() {
    let (connection, mut peer) = pair();
    peer.write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
        .unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    assert_eq!(next(&connection), r#"Refused { code: "malformed_header" }"#);
    // The transport meets the end while the core has yet to answer.
    std::thread::sleep(Duration::from_millis(100));
    connection
        .try_send_outgoing(disconnect(0x81, None))
        .expect("the transport refused the reply: it retired on the peer's end");
    assert_eq!(
        receipt(&connection),
        "Complete { correlation: None, bytes: 4 }"
    );
    assert_eq!(close(&connection), Some("cancelled"));
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, [0xe0, 2, 0x81, 0]);
}

/// A DISCONNECT queued while the turn that meets the peer's end reads it
/// (a take-over's 0x8E racing the peer's end): the DISCONNECT is written
/// whole after the end, with its receipt.
#[test]
fn a_reply_queued_as_the_turn_meets_the_peers_end_is_written_whole() {
    let (connection, mut peer) = pair();
    within(
        "set-up: the transport never rested",
        Duration::from_secs(5),
        || connection.core.link.rests(),
    );
    let (at_read, release) = hold_next_read(&connection);
    peer.shutdown(Shutdown::Write).unwrap();
    reached(&at_read);
    connection
        .try_send_outgoing(disconnect(0x8e, correlation(7)))
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(
        next(&connection),
        r#"InputEnded { code: "eof" }"#,
        "the transport retired on the peer's end"
    );
    let written = receipt(&connection);
    assert!(
        written.starts_with("Complete") && written.ends_with("bytes: 4 }"),
        "{written}"
    );
    assert_eq!(close(&connection), Some("cancelled"));
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, [0xe0, 2, 0x8e, 0]);
}

/// A frame of a delivery shard queued as the turn meets the peer's end
/// leaves whole: its shard receives one completion and no failure.
#[test]
fn a_shard_frame_queued_as_the_turn_meets_the_peers_end_is_completed_once() {
    let (connection, mut peer) = pair();
    let (effect, key) = correlation(3).unwrap();
    let inbox = ShardInbox::new(Wake::new(), 1, 4);
    assert!(connection.install_shard_route(ShardIoRoute::new(
        effect.owner,
        key,
        Arc::clone(&inbox)
    )));
    within(
        "set-up: the transport never rested",
        Duration::from_secs(5),
        || connection.core.link.rests(),
    );
    let (at_read, release) = hold_next_read(&connection);
    peer.shutdown(Shutdown::Write).unwrap();
    reached(&at_read);
    connection
        .outgoing_handle()
        .try_send_outgoing(Write {
            correlation: Some((effect, key)),
            bytes: FrameBytes::from_slice(&[0x30, 3, 0, 1, b't']),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
        })
        .unwrap();
    release.send(()).unwrap();
    let mut delivered = VecDeque::new();
    within("the shard got no receipt", Duration::from_secs(5), || {
        inbox.drain_into(&mut delivered, 8);
        !delivered.is_empty()
    });
    let receipts: Vec<String> = delivered
        .iter()
        .map(|event| match event {
            ShardIoEvent::Written { written, .. } => format!("{written:?}"),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(receipts.len(), 1, "{receipts:?}");
    assert!(receipts[0].starts_with("Complete"), "{receipts:?}");
    assert_eq!(close(&connection), Some("cancelled"));
    inbox.drain_into(&mut delivered, 8);
    assert_eq!(delivered.len(), 1, "a second receipt after the close");
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, [0x30, 3, 0, 1, b't']);
}

/// A peer that ends its stream and reads nothing, a reply owed to it: once
/// the core began its closing flush, the transport keeps the peer no longer
/// than the short write timeout, though the general one is a minute.
#[test]
fn a_peer_that_ends_and_reads_nothing_holds_the_transport_no_longer_than_a_write_budget() {
    let (connection, mut peer) = pair();
    let filled = fill(&connection);
    let (at_read, release) = hold_next_read(&connection);
    peer.shutdown(Shutdown::Write).unwrap();
    reached(&at_read);
    connection
        .try_send_outgoing(disconnect(0x81, None))
        .unwrap();
    let started = Instant::now();
    release.send(()).unwrap();
    assert_eq!(
        next(&connection),
        r#"InputEnded { code: "eof" }"#,
        "the transport retired on the peer's end"
    );
    let (target, written) = connection.arm_flush();
    assert!(written < target, "set-up: the reply left");
    within(
        "the transport outlived the short write timeout",
        Duration::from_secs(5),
        || connection.is_finished(),
    );
    let took = started.elapsed();
    assert_eq!(connection.terminal_reason(), Some("write_timeout"));
    assert!(
        took < SHORT_WRITE_TIMEOUT + Duration::from_millis(500),
        "ended after {took:?}"
    );
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).unwrap();
    assert!(
        bytes.len() - filled < 4,
        "{} bytes after the filler",
        bytes.len() - filled
    );
}

/// A transport that met the peer's end rests: no read and no run without
/// an event, a frame written meanwhile included.
#[test]
fn a_transport_past_the_peers_end_rests_without_reading() {
    let (connection, mut peer) = pair();
    peer.shutdown(Shutdown::Write).unwrap();
    assert_eq!(
        next(&connection),
        r#"InputEnded { code: "eof" }"#,
        "the transport retired on the peer's end"
    );
    within(
        "the transport never rested after the end",
        Duration::from_secs(5),
        || connection.core.link.rests(),
    );
    let reads = connection.socket_reads();
    for _ in 0..3 {
        connection
            .try_send_outgoing(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
            })
            .unwrap();
        let mut frame = [0u8; 2];
        peer.read_exact(&mut frame).unwrap();
        within(
            "the transport never rested after a write",
            Duration::from_secs(5),
            || connection.core.link.rests(),
        );
    }
    std::thread::sleep(Duration::from_millis(100));
    assert!(connection.core.link.rests(), "the transport kept running");
    assert_eq!(connection.socket_reads(), reads, "the transport read again");
    assert_eq!(close(&connection), Some("cancelled"));
}

/// A peer that resets its connection after its end: the transport, which
/// no longer reads, ends on the error at once.
#[test]
fn a_reset_after_the_peers_end_ends_the_transport() {
    let (connection, peer) = pair();
    peer.shutdown(Shutdown::Write).unwrap();
    assert_eq!(
        next(&connection),
        r#"InputEnded { code: "eof" }"#,
        "the transport retired on the peer's end"
    );
    within(
        "the transport never rested after the end",
        Duration::from_secs(5),
        || connection.core.link.rests(),
    );
    socket2::SockRef::from(&peer)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(peer);
    within(
        "the reset never ended the transport",
        Duration::from_secs(2),
        || connection.is_finished(),
    );
    assert_eq!(connection.terminal_reason(), Some("read_io"));
}

/// The peer's end and a reset of its socket arrive together, reported by
/// one edge: the read meets the end, and the error the reset left pending
/// raises no further edge. The transport asks for it as it enters the end
/// and ends on it at once.
#[test]
fn a_reset_reported_with_the_peers_end_ends_the_transport() {
    let (connection, mut task, peer) = manual();
    peer.shutdown(Shutdown::Write).unwrap();
    socket2::SockRef::from(&peer)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(peer);
    std::thread::sleep(Duration::from_millis(50));
    // The one edge that reported both.
    task.readable(true);
    let outcome = run(&mut task, 8);
    assert!(
        connection.input_ended() || outcome.is_err(),
        "set-up: the task never met the end: {outcome:?}"
    );
    assert_eq!(outcome, Err("read_io"), "the pending reset was never seen");
}

/// The lane towards the core is full: the peer's end waits in the task
/// behind it. The end lifts the wait of a blocked output in the core, so a
/// core that consumed its last wake-up is woken by the end itself.
#[test]
fn the_peers_end_held_behind_a_full_lane_wakes_the_core() {
    let (connection, mut task, peer) = manual();
    let mut filler: Vec<Incoming> = (0..=INPUT_SLOTS)
        .map(|_| Incoming::Packet {
            first: 0xc0,
            body: FrameBytes::default(),
            observed: Ok(MessageTime {
                domain: [1; 32],
                tick: 1,
            }),
        })
        .collect();
    let mut kept = None;
    connection
        .core
        .push_incoming_batch(&mut filler, &mut kept, None)
        .unwrap();
    assert!(kept.is_some(), "set-up: the lane towards the core has room");
    // The core consumed its last wake-up of this connection.
    connection.core.activity.store(false, Ordering::SeqCst);
    peer.shutdown(Shutdown::Write).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    task.readable(true);
    run(&mut task, 8).unwrap();
    assert!(
        connection.input_ended(),
        "set-up: the task never met the end"
    );
    assert!(
        task.stalled.as_ref().is_some_and(|st| !st.held.is_empty()),
        "set-up: the end did not wait behind the full lane"
    );
    assert!(
        connection.core.activity.load(Ordering::SeqCst),
        "the end held behind a full lane woke no one"
    );
}

/// A header the transport refuses, in the lane towards the core, whose
/// wake-up the core consumed without reading it; the peer's end comes in a
/// later turn and adds no item: the refusal already ended the reading of
/// packets. The end lifts the core's wait on a blocked output
/// (`Connection::input_ended`), so the end itself wakes the core.
#[test]
fn the_peers_end_after_a_queued_refusal_wakes_the_core() {
    let (connection, mut task, mut peer) = manual();
    peer.write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    task.readable(false);
    run(&mut task, 8).unwrap();
    assert_eq!(next(&connection), r#"Refused { code: "malformed_header" }"#);
    assert!(
        !connection.input_ended(),
        "set-up: the end came with the refusal"
    );
    // The core consumed its last wake-up of this connection.
    connection.core.activity.store(false, Ordering::SeqCst);
    peer.shutdown(Shutdown::Write).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    task.readable(true);
    run(&mut task, 8).unwrap();
    assert!(
        connection.input_ended(),
        "set-up: the task never met the end"
    );
    assert!(
        connection.core.activity.load(Ordering::SeqCst),
        "the end after a queued refusal woke no one"
    );
}

/// Model transport-credit, the watermark: a frame that asks for no
/// receipt (`WriteReport::None`) advances it once written. A flush armed
/// before the write takes that frame as its target, reads it unwritten,
/// and the write that reaches the target wakes the core.
#[test]
fn the_watermark_covers_a_written_frame_that_asks_for_no_receipt() {
    let (connection, mut task, mut peer) = manual();
    connection
        .try_send_outgoing(Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::None,
        })
        .unwrap();
    connection.core.activity.store(false, Ordering::SeqCst);
    assert_eq!(
        connection.arm_flush(),
        (1, 0),
        "the target and the watermark"
    );
    assert!(!connection.flush_complete(1));
    run(&mut task, 8).unwrap();
    let mut frame = [0u8; 2];
    peer.read_exact(&mut frame).unwrap();
    assert_eq!(frame, [0xd0, 0]);
    assert!(
        connection.flush_complete(1),
        "the written frame is not covered"
    );
    assert!(
        connection.core.activity.load(Ordering::SeqCst),
        "the watermark reached the target and woke no one"
    );
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(
        written.is_empty(),
        "a receipt for a frame that asked for none: {written:?}"
    );
}

/// The test schedule `write_before_arm` is a set-up: when the task cannot
/// write what was admitted before the flush is armed (its output held
/// here), the set-up fails at its deadline instead of arming the flush
/// as if the frames had left.
#[test]
#[should_panic(expected = "set-up: the watermark never reached")]
fn a_write_before_arm_that_misses_its_deadline_fails_the_set_up() {
    let (connection, _peer) = pair();
    connection.hold_output(true);
    connection
        .try_send_outgoing(disconnect(0x81, correlation(1)))
        .unwrap();
    connection.write_before_arm(true);
    connection.arm_flush();
}
