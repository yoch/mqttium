//! The last burst of a quiet connection may cost two wake-ups for one
//! idle shrink. The burst read at 210 ms of a cell of `SETTLE_GRID` arms
//! the shrink at 410 ms; the write completions taken at 211 ms move it to
//! 411 ms, in the same cell, so the wait keeps the entry at 410 ms. The
//! pass at 410 ms finds the shrink not yet due and moves its entry to
//! 411 ms, where the next wait ends.
use super::idle_shrink_wake::{BURST, IDLE_CAPACITY, established, exchange};
use super::*;
use crate::runtime::peer_deadlines::{IDLE_SHRINK, SETTLE_GRID};

#[test]
fn a_shrink_moved_within_its_cell_wakes_at_the_old_instant_then_at_its_own() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut socket) = established(runtime, b"shrink-grid");
        clock.advance(Duration::from_secs(1));
        // The burst is read 10 ms into a cell of the grid (counted from
        // the run's start), as at 210 ms: the shrink falls 10 ms into a
        // cell, as at 410 ms, and its completions 11 ms in.
        let grid = SETTLE_GRID.as_nanos();
        let elapsed = clock
            .now()
            .saturating_duration_since(runtime.started)
            .as_nanos();
        let cell_start = (elapsed / grid + 1) * grid;
        let read_target = Duration::from_nanos(
            u64::try_from(cell_start).unwrap() + 10_000_000 - u64::try_from(elapsed).unwrap(),
        );
        clock.advance(read_target);
        let (read_at, completed_at) = exchange(runtime, &clock, generation, &mut socket, BURST);
        assert_eq!(completed_at - read_at, Duration::from_millis(1));
        assert!(
            runtime.peers[&generation].io.queue_capacities()[0] > IDLE_CAPACITY,
            "the burst grew no queue"
        );
        runtime.settle_wait(completed_at);
        // The wait after the completions ends at the instant armed by the
        // read, a millisecond early, in the same cell as the shrink.
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((read_at + IDLE_SHRINK, PeerDeadline::IdleShrink)),
        );
        clock.advance(read_at + IDLE_SHRINK - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime.peers[&generation].io.queue_capacities()[0] > IDLE_CAPACITY,
            "shrunk a millisecond before 200 ms idle"
        );
        runtime.settle_wait(clock.now());
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((completed_at + IDLE_SHRINK, PeerDeadline::IdleShrink)),
            "the next wait ends at the shrink, a millisecond after the first"
        );
    });
}
