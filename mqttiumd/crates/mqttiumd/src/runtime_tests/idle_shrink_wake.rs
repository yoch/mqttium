//! The idle shrink of a connection's queues (`PeerDeadline::IdleShrink`)
//! wakes the coordinator at the instant it is due, 200 ms after the last
//! visit that found the connection active, and only when a queue grew
//! beyond its idle capacity; when that visit moved it within its cell of
//! `SETTLE_GRID`, also once at the earlier instant (`idle_shrink_grid`).
//!
//! Driven on the real runtime with its coordinator's clock frozen
//! (`mono::Frozen`): a client sends a burst of PINGREQs, the visit that
//! reads them and the later visit that takes their write completions are
//! both active, and the second moves the instant the shrink is due.
use super::*;
use crate::runtime::peer_deadlines::{IDLE_SHRINK, same_cell};

pub(super) const BURST: usize = 8;

/// An established connection of MQTT 5.0 with a Keep Alive of a minute.
pub(super) fn established(
    runtime: &mut Runtime<'_>,
    client: &[u8],
) -> (ConnectionGeneration, TcpStream) {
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
/// `clock.now()`, their PINGRESPs received and every write receipt
/// published, then those receipts taken by a pass one millisecond later.
/// Returns the instants of the two passes. Each step waits for what it
/// needs, not for a time: a loaded machine changes no instant.
pub(super) fn exchange(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    generation: ConnectionGeneration,
    socket: &mut TcpStream,
    pings: usize,
) -> (Instant, Instant) {
    let published = runtime.peers[&generation].io.written_published();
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
        || runtime.peers[&generation].io.written_published() == published + pings,
        "the PINGRESP write receipts",
    );
    clock.advance(Duration::from_millis(1));
    let completed_at = clock.now();
    runtime.turn_at(completed_at).unwrap();
    assert!(
        !runtime.peers[&generation].io.has_pending_written(),
        "completions left after the pass"
    );
    (read_at, completed_at)
}

/// A burst read at one pass and completed at a later one: the wait after
/// the second ends at the idle shrink, 200 ms after the second, or less
/// than a cell of `SETTLE_GRID` before it, never after it and never at a
/// lower bound a whole cell early that would wake the coordinator only to
/// be armed again.
#[test]
fn the_idle_shrink_is_armed_at_its_due_instant_after_activity_moved_it() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-due");
        clock.advance(Duration::from_secs(1));
        let (read_at, completed_at) = exchange(runtime, &clock, generation, &mut socket, BURST);
        let peer = &runtime.peers[&generation];
        // Framed before the pass that read them, the burst grew the
        // incoming queue whatever the timing of the others.
        let capacities = peer.io.queue_capacities();
        assert!(
            capacities[0] > IDLE_CAPACITY,
            "the burst grew no queue: {capacities:?}"
        );
        assert_eq!(peer.idle_since(runtime.started), completed_at);
        // The wait after the pass settles the index first.
        runtime.settle_wait(completed_at);
        let due = completed_at + IDLE_SHRINK;
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(|(at, kind)| kind == PeerDeadline::IdleShrink
                && at <= due
                && (at == due || same_cell(runtime.started, at, due))),
            "the wait ends at {:?} after the burst was read, the shrink is due at {:?}",
            head.map(|(at, _)| at.saturating_duration_since(read_at)),
            due.saturating_duration_since(read_at),
        );
    });
}

/// A connection whose queues a burst grew is shrunk once idle for 200 ms:
/// not one nanosecond before, and then its queues hold no backing array
/// above their idle capacity.
#[test]
fn queues_a_burst_grew_are_shrunk_after_200_ms_idle() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-burst");
        clock.advance(Duration::from_secs(1));
        let (_, completed_at) = exchange(runtime, &clock, generation, &mut socket, BURST);
        let due = completed_at + IDLE_SHRINK;
        clock.advance(due - Duration::from_nanos(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        let grown = runtime.peers[&generation].io.queue_capacities();
        assert!(
            grown[0] > IDLE_CAPACITY,
            "shrunk before 200 ms idle: {grown:?}"
        );
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        let peer = &runtime.peers[&generation];
        let shrunk = peer.io.queue_capacities();
        assert!(
            shrunk.iter().all(|&capacity| capacity <= IDLE_CAPACITY),
            "not shrunk after 200 ms idle: {shrunk:?}"
        );
        assert!(!peer.shrink_listed, "still listed for a shrink");
    });
}

/// The capacity a queue keeps when idle: one element, what one ping puts
/// in each of the three.
pub(super) const IDLE_CAPACITY: usize = 1;

/// A connection that only pings, once its handshake is past (its queues
/// then keep their backing arrays when drained), owes no idle shrink: one
/// PINGREQ and its PINGRESP grow no queue beyond its idle capacity, and a
/// shrink would release only arrays the next ping allocates again.
#[test]
fn a_connection_that_only_pings_owes_no_idle_shrink() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-ping");
        for ping in 0..4 {
            clock.advance(Duration::from_secs(1));
            exchange(runtime, &clock, generation, &mut socket, 1);
            let peer = &runtime.peers[&generation];
            let capacities = peer.io.queue_capacities();
            assert!(
                capacities.iter().all(|&capacity| capacity <= IDLE_CAPACITY),
                "ping {ping} grew a queue beyond its idle capacity: {capacities:?}"
            );
            let owed: Vec<_> = runtime
                .peer_deadlines
                .entries(runtime.started)
                .filter(|(_, g, kind)| *g == generation && *kind == PeerDeadline::IdleShrink)
                .map(|(at, ..)| at.saturating_duration_since(clock.now()))
                .collect();
            assert!(
                owed.is_empty() && !peer.shrink_listed,
                "ping {ping}: an idle shrink is owed in {owed:?}, with queues of capacities {capacities:?}"
            );
        }
    });
}
