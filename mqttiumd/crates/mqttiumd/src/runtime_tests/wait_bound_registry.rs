//! The registry of the instants the coordinator owes
//! (`wait_bound::DeadlineSource`): every reading of the sources of a
//! wait's bound, the bound itself, its oracles and the wake census, comes
//! from one enumeration, so that no source is counted in one and left out
//! of another.
use super::scalar_waits::*;
use super::*;

/// A count of copies the queue bound dropped, due at `now` and not yet
/// written (the drain that writes it ran before `now`), is the only
/// instant owed: the coordinator waits zero, and the oracle of the scalar
/// instants accepts that wait, because something is due.
#[test]
fn a_due_dropped_copies_record_alone_makes_a_zero_wait_that_the_oracle_accepts() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let journal = &mut runtime.queue_dropped;
        let held = journal.pending.get_or_insert_default(SessionId::new(7));
        *held = (Some(now - QUEUE_DROPPED_INTERVAL), 1);
        journal.due = journal.due_recomputed();
        assert_eq!(journal.due, Some(now));
        runtime.scalars_moved();
        assert_eq!(wait_after(runtime, now), Some(Some(now)));
    });
}

/// The wake census names a connection's deadline when it bounds the
/// wait (`Runtime::wait_source`).
#[test]
fn a_connection_deadline_bounding_the_wait_is_named_by_the_census() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let (generation, _socket) = peer(runtime);
        let peer = runtime.peers.get_mut(&generation).unwrap();
        runtime
            .peer_deadlines
            .arm(generation, peer, runtime.started, runtime.credit_progress);
        let until = runtime.peer_deadlines.earliest().expect("no deadline armed");
        assert_eq!(runtime.wait_until(now), Some(until));
        assert_eq!(runtime.wait_source(now, until), "peers");
    });
}
