//! The idle shrink of a connection's queues (`PeerDeadline::IdleShrink`)
//! wakes the coordinator once, at the instant it is due: 200 ms after the
//! last visit that found the connection active.
//!
//! Driven on the real runtime with its coordinator's clock frozen
//! (`mono::Frozen`): a client sends a burst of PINGREQs, the visit that
//! reads them and the later visit that takes their write completions are
//! both active, and the second moves the instant the shrink is due.
use super::*;
use crate::runtime::peer_deadlines::IDLE_SHRINK;

const BURST: usize = 8;

/// An established connection of MQTT 5.0 with a Keep Alive of a minute.
fn established(runtime: &mut Runtime<'_>, client: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 60,
                ..connect_packet(client)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut socket).0, 0x20, "CONNACK");
    (generation, socket)
}

/// Waits, on the wall clock, until `condition` holds.
fn eventually(mut condition: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + PATIENCE;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// `pings` PINGREQs sent at once and framed, read by a pass at
/// `clock.now()`, their PINGRESPs received, then their write completions
/// taken by a pass one millisecond later. Returns the instants of the two
/// passes.
fn exchange(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    generation: ConnectionGeneration,
    socket: &mut TcpStream,
    pings: usize,
) -> (Instant, Instant) {
    socket.write_all(&[0xc0, 0].repeat(pings)).unwrap();
    eventually(
        || runtime.peers[&generation].io.framed_waiting() == pings,
        "the PINGREQs framed",
    );
    let read_at = clock.now();
    runtime.turn_at(read_at).unwrap();
    for _ in 0..pings {
        assert_eq!(read_frame(socket).0, 0xd0, "PINGRESP");
    }
    eventually(
        || runtime.peers[&generation].io.has_pending_written(),
        "the PINGRESP write completions",
    );
    // The completions of the frames written after the first.
    thread::sleep(Duration::from_millis(20));
    clock.advance(Duration::from_millis(1));
    let completed_at = clock.now();
    runtime.turn_at(completed_at).unwrap();
    assert!(
        !runtime.peers[&generation].io.has_pending_written(),
        "completions left after the pass"
    );
    (read_at, completed_at)
}

/// A burst read at one pass and completed at a later one: the earliest
/// deadline after the second is the idle shrink at its due instant, 200 ms
/// after the second, not a lower bound armed by the first that would wake
/// the coordinator only to be armed again.
#[test]
fn the_idle_shrink_is_armed_at_its_due_instant_after_activity_moved_it() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-due");
        clock.advance(Duration::from_secs(1));
        let (read_at, completed_at) = exchange(runtime, &clock, generation, &mut socket, BURST);
        let peer = &runtime.peers[&generation];
        let capacities = peer.io.queue_capacities();
        assert!(
            capacities.iter().all(|&capacity| capacity >= BURST),
            "the burst grew the queues: {capacities:?}"
        );
        assert_eq!(peer.idle_since(runtime.started), completed_at);
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((completed_at + IDLE_SHRINK, PeerDeadline::IdleShrink)),
            "the wait ends at a lower bound {:?} after the burst was read, not when the shrink is due",
            runtime
                .peer_deadlines
                .head()
                .map(|(at, _)| at.saturating_duration_since(read_at)),
        );
    });
}
