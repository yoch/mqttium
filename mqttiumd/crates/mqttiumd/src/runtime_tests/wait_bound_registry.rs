//! The registry of the instants the coordinator owes
//! (`wait_bound::DeadlineSource`): every reading of the sources of a
//! wait's bound, the bound itself, its oracles and the wake census, comes
//! from one enumeration, so that no source is counted in one and left out
//! of another.
use super::scalar_waits::*;
use super::wait_bound::DeadlineSource;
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
        journal.due.set(journal.due_recomputed());
        assert_eq!(journal.due.get(), Some(now));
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
            .arm(generation, peer, runtime.started, runtime.progress_at);
        let until = runtime
            .peer_deadlines
            .earliest()
            .expect("no deadline armed");
        // It ends in time to see a stop of the broker before that deadline.
        let until = crate::gaps::sleep_until(until, now);
        assert_eq!(runtime.wait_until(now), Some(until));
        assert_eq!(runtime.wait_source(now, until), "peers");
    });
}

/// Every source of the registry has a witness that the oracle of the
/// bound catches a stale reading of it (`wait_bound_oracle::stale_witness`,
/// an exhaustive match): the wait reads each source through its own field,
/// and the oracle counts each.
#[test]
fn every_deadline_source_read_stale_is_caught() {
    for source in DeadlineSource::ALL {
        super::wait_bound_oracle::stale_witness(source)();
    }
}

/// Every source of the registry left out of the wait is caught by the
/// oracle of the bound: the act that brings its instant forward leaves
/// the wait with no instant for it (`wait_bound::Planted::Missing`), and
/// the wait is refused as late. A source added to the registry needs a
/// witness to compile (`wait_bound_oracle::stale_witness`).
#[test]
fn every_deadline_source_left_out_of_the_wait_is_caught() {
    for source in DeadlineSource::ALL {
        super::wait_bound_oracle::omission_witness(source);
    }
}

/// The dropped-copies record left out of the wait is caught.
#[test]
fn a_dropped_copies_record_left_out_of_the_wait_is_caught() {
    super::wait_bound_oracle::omission_witness(DeadlineSource::QueueDropped);
}

/// A policy reload's deferred page left out of the wait is caught.
#[test]
fn a_deferred_reload_page_left_out_of_the_wait_is_caught() {
    super::wait_bound_oracle::omission_witness(DeadlineSource::PolicyReload);
}
