//! The schedules of a policy reload that the model of the reload event
//! (`models/policy-reload`) reaches and no other case replays: an open
//! of a removed user applied in the drain after the event's step, a held
//! CONNECT carried from one event into the next, a page the writer's full
//! lane refuses, a batch of purged deliveries the core refuses, a page
//! that must not overtake an admission drafted under the old policy, the
//! per-pass bound on revocations, a Will made due during an event, a
//! second SIGHUP pending at an event's end and a revocation waiting for
//! room in the lifecycle queue.
//!
//! The quiet runs serve the run as the served loop does (`served_end`,
//! the wait the coordinator computes, no periodic pass) on a frozen clock
//! that only a wait's own instant moves: a pass that waits with no
//! instant and that no signal ends is a stall.

use super::peer_deadlines::Uncapped;
use super::reconcile_schedules::{
    ALICE, BOB, alice, configure, narrowing_rules, obligations, records, turns_until,
    write_config_of,
};
use super::scalar_waits::SkipsEmptySweeps;
use super::settled_wait::{quiesce, with_settling_store_in};
use super::*;
use crate::mono::Frozen;

/// The most passes a quiet run may make: a run that spins makes more.
const MAX_PASSES: usize = 400;
/// How long a wait with an instant waits for another thread's signal
/// before the frozen clock is moved to that instant.
const SIGNAL_BEFORE_INSTANT: Duration = Duration::from_millis(200);
/// How long a wait with no instant waits for another thread's signal
/// before the run is declared asleep.
const SIGNAL_OR_STALL: Duration = Duration::from_secs(3);

/// Serves the run as the served loop does, at the frozen instant of
/// `clock`, until `done` holds. After each pass, `others` acts as the
/// other threads do (it is told the wait the pass ends in, `None` for
/// another pass at once). A wait ends at another thread's signal; else,
/// when `advance` and the wait has an instant, the clock moves to that
/// instant. Returns the passes made, or why the run stopped: asleep with
/// nothing to wake it, or spinning.
fn served_frozen(
    runtime: &mut Runtime<'_>,
    clock: &Frozen,
    advance: bool,
    done: impl Fn(&Runtime<'_>) -> bool,
    mut others: impl FnMut(&mut Runtime<'_>, Option<Option<Instant>>),
) -> Result<usize, String> {
    let _uncapped = Uncapped::on();
    let _skips = SkipsEmptySweeps::on();
    let mut passes = 0;
    loop {
        if done(runtime) {
            return Ok(passes);
        }
        if passes == MAX_PASSES {
            return Err(format!(
                "{passes} passes: the run spins ({:?})",
                runtime.reload_pages()
            ));
        }
        passes += 1;
        let now = clock.now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let until = runtime
            .served_end(runtime.progress == before, true, now)
            .and_then(PassEnd::wait_until);
        others(runtime, until);
        let Some(until) = until else {
            continue;
        };
        if done(runtime) {
            return Ok(passes);
        }
        let waited = match until {
            Some(_) if advance => SIGNAL_BEFORE_INSTANT,
            _ => SIGNAL_OR_STALL,
        };
        if runtime.wake.wait(waited) {
            continue;
        }
        match until {
            Some(instant) if advance => clock.advance(instant.saturating_duration_since(now)),
            _ => {
                return Err(format!(
                    "asleep after {passes} passes (wait until {:?} from now): {:?}",
                    until.map(|instant| instant.saturating_duration_since(now)),
                    runtime.reload_pages()
                ));
            }
        }
    }
}

/// Whether the core holds a session of `alice`, or opens one.
fn alice_has_or_opens_a_session(runtime: &Runtime<'_>) -> (bool, bool) {
    (
        runtime
            .owner
            .session_owners()
            .any(|(_, owner, _)| owner.is_some_and(|o| o.as_slice() == b"alice")),
        runtime
            .owner
            .opening_owners()
            .any(|owner| owner.is_some_and(|o| o.as_slice() == b"alice")),
    )
}

/// The model's second shape of a late commit, on the direct (volatile)
/// store, whose answers wait in a local queue, unsignalled: a pass that
/// leaves nothing runnable waits. A reload removes `alice` while her
/// session's open is drafted, its command kept in the box
/// (`hold_effects`) until the event's pages are answered. The command then
/// goes to the store at the head of a pass; its answer is applied in a
/// drain, after the step of that pass, which saw the open in flight. With
/// no further stimulus, at a frozen instant, the event goes on to its end
/// and no session of hers remains.
#[test]
fn an_open_of_a_removed_user_applied_after_the_events_step_ends_the_event() {
    let mode = crate::writer::StorageMode::Volatile {
        snapshot_interval: None,
    };
    with_settling_store_in(Limits::BOUNDED, mode, 128, |runtime, _, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        quiesce(runtime);
        let clock = Frozen::at(Instant::now());
        let (opening, _client) = peer(runtime);
        {
            let peer = runtime.peers.get_mut(&opening).unwrap();
            peer.version = Some(codec::Version::V5);
            peer.auth =
                crate::security::PeerAuth::User(SharedBytes::copy_from(b"alice", 64).unwrap());
        }
        runtime.hold_effects = true;
        runtime
            .connect_admitted(opening, alice(b"fresh", codec::Version::V5))
            .unwrap();
        turns_until(
            runtime,
            || clock.now(),
            |r| alice_has_or_opens_a_session(r).1,
        );
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        // The event's own work, served until its last page is answered.
        served_frozen(
            runtime,
            &clock,
            false,
            |r| {
                r.reload
                    .event
                    .as_deref()
                    .is_some_and(|event| event.purge_done && !event.page_out)
            },
            |_, _| {},
        )
        .unwrap();
        assert_eq!(
            alice_has_or_opens_a_session(runtime),
            (false, true),
            "the open of the removed user is not in flight"
        );
        // The open's command goes to the store; then the quiet run. At the
        // pass whose drain applies its answer, the event is still in force:
        // that pass's step saw the open.
        runtime.hold_effects = false;
        let mut committed = None;
        let mut passes = 0;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |r| r.reload.event.is_none(),
            |r, until| {
                passes += 1;
                if committed.is_none() && !alice_has_or_opens_a_session(r).1 {
                    assert!(
                        r.reload.event.is_some(),
                        "the event ended in the pass that applied the open"
                    );
                    committed = Some((passes, until));
                }
                // From that pass on, the event's step can act: no pass
                // waits for a signal while the event lasts.
                if committed.is_some() && r.reload.event.is_some() {
                    assert_eq!(
                        until, None,
                        "a pass waits while the event's step can act (pass {passes})"
                    );
                }
            },
        );
        assert!(
            served.is_ok(),
            "the event did not end: {served:?} (the open applied at pass and wait {committed:?})"
        );
        assert!(committed.is_some(), "the open was not applied");
        assert_eq!(records(directory, "policy_reload_completed").len(), 1);
        turns_until(
            runtime,
            || clock.now(),
            |r| {
                r.lifecycle.is_empty()
                    && r.owner.lifecycle_count() == 0
                    && r.session_requests.is_empty()
                    && !r.peers.contains_key(&opening)
            },
        );
        assert_eq!(
            alice_has_or_opens_a_session(runtime),
            (false, false),
            "a session of the removed user remains"
        );
    });
}
