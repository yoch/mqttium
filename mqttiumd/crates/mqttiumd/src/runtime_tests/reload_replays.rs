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

/// What the second file of two SIGHUPs does to `alice`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SecondFile {
    /// Her line is gone.
    Removes,
    /// She may read less again.
    Narrows,
}

/// The first event holds `alice`'s CONNECT and a second SIGHUP is
/// pending. Pass by pass up to the one that ends the first event, the
/// CONNECT is neither admitted nor answered; at that pass it is judged
/// under the second file: held by the second event (narrowed), or refused
/// (removed). It is never admitted under the first file.
fn a_held_connect_is_carried_into_the_next_event(second: SecondFile) {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        let (held, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(held, alice(b"a", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| r.reload_holds(held));
        let lines: &[&str] = match second {
            SecondFile::Removes => &[BOB],
            SecondFile::Narrows => &[ALICE, BOB],
        };
        write_config_of(directory, lines, Some("user alice\ntopic read nothing/x\n"));
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        assert!(runtime.reload.pending, "the second SIGHUP was not kept");
        let first = runtime.reload.generation + 1;
        let admitted = |r: &Runtime<'_>| {
            r.session_requests
                .values()
                .any(|pending| pending.connection == held)
                || r.will_connects.contains_key(&held)
        };
        // The first event ends; the second stalls on its first page.
        runtime.reload.test_deferrals = 0;
        let deadline = Instant::now() + PATIENCE;
        loop {
            assert!(Instant::now() < deadline, "the first event did not end");
            runtime.turn_at(Instant::now()).unwrap();
            assert!(!admitted(runtime), "admitted between the two events");
            if runtime.reload.generation == first {
                break;
            }
            assert!(
                runtime.reload_holds(held),
                "released before the first's end"
            );
            thread::sleep(Duration::from_millis(1));
        }
        // The pass that ended the first event began the second.
        runtime.reload.test_deferrals = u32::MAX;
        assert!(
            runtime.reload.event.is_some() && !runtime.reload.pending,
            "the second event did not begin with the first's end"
        );
        let refused = !records(directory, "credentials_refused").is_empty();
        match second {
            SecondFile::Narrows => {
                assert!(
                    runtime.reload_holds(held) && !refused,
                    "not held by the second event"
                );
                client
                    .set_read_timeout(Some(Duration::from_millis(50)))
                    .unwrap();
                assert!(
                    try_read_frame(&mut client).is_err(),
                    "answered between the two events"
                );
                runtime.reload.test_deferrals = 0;
                turns_until(runtime, Instant::now, |r| {
                    r.reload.event.is_none() && r.session_requests.is_empty()
                });
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                let (kind, body) = read_frame(&mut client);
                assert_eq!(
                    (kind, body.get(1)),
                    (0x20, Some(&0)),
                    "accepted at the second's end"
                );
            }
            SecondFile::Removes => {
                assert!(
                    !runtime.reload_holds(held) && refused,
                    "not refused under the second file"
                );
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                let (kind, body) = read_frame(&mut client);
                assert_eq!(
                    (kind, body.get(1)),
                    (0x20, Some(&crate::auth::gate::REFUSAL)),
                    "refused at the second's beginning"
                );
                runtime.reload.test_deferrals = 0;
                turns_until(runtime, Instant::now, |r| {
                    r.reload.event.is_none() && r.session_requests.is_empty()
                });
                assert_eq!(alice_has_or_opens_a_session(runtime), (false, false));
            }
        }
    });
}

#[test]
fn a_held_connect_stays_held_into_a_second_event_whose_file_narrows_it() {
    a_held_connect_is_carried_into_the_next_event(SecondFile::Narrows);
}

#[test]
fn a_held_connect_is_refused_by_a_second_event_whose_file_removes_it() {
    a_held_connect_is_carried_into_the_next_event(SecondFile::Removes);
}
