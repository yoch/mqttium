//! An idle shrink that finds a queue's lock held leaves that queue grown
//! (`Connection::shrink_idle_queues`); the connection stays listed for a
//! shrink, retried once it has been idle `IDLE_SHRINK` again, with no
//! traffic in between.
use super::idle_shrink_wake::{BURST, IDLE_CAPACITY, established, exchange};
use super::*;
use crate::runtime::peer_deadlines::IDLE_SHRINK;

/// A burst grew a connection's incoming queue; at the instant its idle
/// shrink is due, another thread holds that queue's lock, and the queue
/// keeps its backing array. The lock is released and the client sends
/// nothing: within three more idle periods, on the coordinator's frozen
/// clock, the queue must be shrunk.
#[test]
fn an_idle_shrink_that_found_a_lock_held_is_retried() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-retry");
        clock.advance(Duration::from_secs(1));
        let (_, completed_at) = exchange(runtime, &clock, generation, &mut socket, BURST);
        let (release, holder) = runtime.peers[&generation]
            .io
            .wire_pause()
            .hold_incoming_lock();
        clock.advance(completed_at + IDLE_SHRINK - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        release.send(()).unwrap();
        holder.join().unwrap();
        let kept = runtime.peers[&generation].io.queue_capacities();
        assert!(
            kept[0] > IDLE_CAPACITY,
            "shrunk through a held lock: {kept:?}"
        );
        for _ in 0..3 {
            clock.advance(IDLE_SHRINK);
            runtime.turn_at(clock.now()).unwrap();
        }
        let peer = &runtime.peers[&generation];
        let capacities = peer.io.queue_capacities();
        assert!(
            capacities.iter().all(|&capacity| capacity <= IDLE_CAPACITY),
            "the shrink was not retried: capacities {capacities:?}, listed {}, grown {}",
            peer.shrink_listed,
            peer.io.queues_grown()
        );
    });
}
