//! The take of a CONNECT moves its connection's CONNECT deadline later,
//! from the acceptance to the take, without a visit of the connection
//! when the coordinator queues its password check. A wait less than
//! `SETTLE_GRID` after the last settle of the deadline index does not
//! settle its head again unless that connection was touched since
//! (`PeerDeadlines::touch`): the take touches it, and the wait after it
//! does not end at the deadline the acceptance gave, where nothing is due.
use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
use super::*;
use crate::runtime::peer_deadlines::{PeerDeadline, SETTLE_GRID, same_cell};

#[test]
fn the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = accepted_peer(runtime);
        let due = runtime.peers[&generation].created_instant(runtime.started)
            + CONNECT_DEADLINE
            + Duration::from_nanos(1);
        // A pass 60 ms before the CONNECT deadline settles the head at it.
        clock.advance(due - Duration::from_millis(60) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((due, PeerDeadline::Connect)),
        );
        // 40 ms later, within the gate, the coordinator takes the CONNECT
        // and queues its password check: no visit of the connection.
        clock.advance(Duration::from_millis(40));
        runtime
            .wait_for_credentials(generation, alice(b"take-settle", codec::Version::V5))
            .unwrap();
        let owed = clock.now() + CONNECT_DEADLINE + Duration::from_nanos(1);
        runtime.settle_wait(clock.now());
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(|(at, kind)| kind == PeerDeadline::Connect
                && at <= owed
                && (at == owed || same_cell(runtime.started, at, owed))),
            "the wait ends {:?} from now, the CONNECT deadline is due in {:?}",
            head.map(|(at, _)| at.saturating_duration_since(clock.now())),
            owed.saturating_duration_since(clock.now()),
        );
    });
}

/// The take after a deferral: the CONNECT deadline, judged past its
/// instant while the transport has recorded the CONNECT heard and not yet
/// handed it over, is deferred, and its entry armed one `READ_DEFER_STEP`
/// later; a settle at that instant settles the head there. Then the
/// lane's signal: the pass it causes, in the same cell of `SETTLE_GRID`
/// as the settle, takes the CONNECT and queues its password check, which
/// moves the deadline to the broker's budget from the take, cells later.
/// The take touches the entry: the wait after it settles the head again,
/// within its cell of the new deadline, instead of ending at the deferral's
/// step.
#[test]
fn the_take_after_a_deferral_settles_the_connect_deadline_again_in_the_same_cell() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (generation, _client) = accepted_peer(runtime);
        let due = runtime.peers[&generation].created_instant(runtime.started)
            + CONNECT_DEADLINE
            + Duration::from_nanos(1);
        let clock = crate::mono::Frozen::at(due.max(Instant::now()));
        let now = clock.now();
        // The transport recorded the CONNECT heard; the lane holds nothing.
        runtime.peers[&generation]
            .io
            .heard_at(now - Duration::from_millis(1));
        // The pass at the deadline defers it one step, and the wait after
        // it settles the head at that step.
        runtime.turn_at(now).unwrap();
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_some_and(|p| p.retire_code().is_none() && p.closing().is_none()),
            "the CONNECT deadline closed a peer whose CONNECT was recorded heard"
        );
        runtime.settle_wait(now);
        let step = now + READ_DEFER_STEP;
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((step, PeerDeadline::Connect)),
            "the deferral armed its recheck one step later"
        );
        // The signal's pass, 5 ms later, in the settle's cell, takes the
        // CONNECT and queues its password check.
        clock.advance(Duration::from_millis(5));
        assert!(clock.now() - now < SETTLE_GRID);
        runtime
            .wait_for_credentials(generation, alice(b"take-after-defer", codec::Version::V5))
            .unwrap();
        let owed = clock.now() + CONNECT_DEADLINE + Duration::from_nanos(1);
        runtime.settle_wait(clock.now());
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(|(at, kind)| kind == PeerDeadline::Connect
                && at <= owed
                && (at == owed || same_cell(runtime.started, at, owed))),
            "the wait ends {:?} from now, the CONNECT deadline is due in {:?}",
            head.map(|(at, _)| at.saturating_duration_since(clock.now())),
            owed.saturating_duration_since(clock.now()),
        );
    });
}
