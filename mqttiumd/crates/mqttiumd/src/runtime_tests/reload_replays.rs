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

/// The writer's ordinary lane, replaced by one of one place that the test
/// serves as the writer's thread reads it: what the coordinator sends goes
/// on to the writer in order, except while other traffic (a request the
/// test puts there) fills it. Taking that request out signals the
/// coordinator, as the writer's answer to other traffic does.
struct Lane {
    writer: crate::wake::Signalled<Request>,
    lane: crate::wake::LaneReceiver<Request>,
    other: crate::wake::Signalled<Request>,
    full: bool,
    /// What went on to the writer, in order.
    sent: Vec<&'static str>,
}

impl Lane {
    fn on(runtime: &mut Runtime<'_>) -> Self {
        let (sender, lane) =
            crate::wake::signalled_with_space(1, &crate::wake::Wake::new(), &runtime.wake);
        let other = sender.clone();
        let writer = std::mem::replace(&mut runtime.writer.threaded_mut().sender, sender);
        Self {
            writer,
            lane,
            other,
            full: false,
            sent: Vec::new(),
        }
    }

    /// Other traffic takes the lane's one place.
    fn fill(&mut self) {
        assert!(!self.full);
        assert!(
            self.other.try_send(Request::QueuedCounts).is_ok(),
            "the lane is not empty"
        );
        self.full = true;
    }

    /// The writer takes the other traffic: the lane has room again.
    fn free(&mut self) {
        assert!(matches!(self.lane.try_recv(), Ok(Request::QueuedCounts)));
        self.full = false;
    }

    /// The writer reads its lane, unless other traffic holds it.
    fn forward(&mut self) {
        if self.full {
            return;
        }
        while let Ok(request) = self.lane.try_recv() {
            self.sent.push(match &request {
                Request::PolicyReconcile(_) => "page",
                Request::Effect(effect) if matches!(effect.effect(), Effect::Persist { .. }) => {
                    "persist"
                }
                _ => "other",
            });
            assert!(self.writer.try_send(request).is_ok(), "the writer's lane");
        }
    }

    /// The pages sent so far.
    fn pages(&self) -> usize {
        self.sent.iter().filter(|kind| **kind == "page").count()
    }

    /// The writer's own lane back in place.
    fn release(mut self, runtime: &mut Runtime<'_>) {
        if self.full {
            self.free();
        }
        self.forward();
        runtime.writer.threaded_mut().sender = self.writer;
    }
}

/// The model's `LaneFills` and `WriterFrees`: a narrowed subscriber holds
/// four copies, purged two a page. The store defers the first page; at
/// its retry instant the writer's ordinary lane is full of other traffic
/// and refuses the page. While it is refused no deadline of the reload is
/// armed (its retry instant has passed) and the coordinator waits rather
/// than spins; once the writer takes the other traffic, its signal sends
/// the page, and the event ends with every copy purged once.
#[test]
fn a_page_a_full_writer_lane_refuses_goes_once_the_lane_has_room() {
    with_runtime(128, |runtime, directory| {
        let (session, _publisher) = super::reconcile_schedules::queued_for_offline(runtime, 4);
        assert_eq!(runtime.owner.queued_count(session), Some(4));
        let clock = Frozen::at(Instant::now());
        let mut lane = Lane::on(runtime);
        runtime.reload.test_page_rows = Some(2);
        runtime.reload.test_deferrals = 1;
        runtime.reload_begin_rules(narrowing_rules());
        let mut blocked_passes = 0;
        let mut freed = false;
        let served = served_frozen(
            runtime,
            &clock,
            true,
            |r| r.reload.event.is_none(),
            |r, until| {
                let blocked = r
                    .reload
                    .event
                    .as_deref()
                    .is_some_and(|event| event.page_blocked);
                if blocked {
                    blocked_passes += 1;
                }
                if lane.full && blocked && until.is_some() {
                    let now = clock.now();
                    assert_eq!(r.reload_due(), None, "a page instant is armed");
                    assert_eq!(
                        r.scalar_due_of(super::super::scalar_deadlines::Scalar::PolicyReload, now),
                        None,
                        "the reload's deadline is armed while its page is refused"
                    );
                    assert!(
                        until.flatten().is_none_or(|until| until > now),
                        "the wait ends at once while the page is refused"
                    );
                    lane.free();
                    freed = true;
                }
                lane.forward();
                // The first page went to the writer: other traffic fills
                // the lane before its retry.
                if lane.pages() == 1 && !freed && !lane.full {
                    lane.fill();
                }
            },
        );
        assert!(served.is_ok(), "the event did not end: {served:?}");
        assert!(freed, "the page never met the full lane");
        assert_eq!(
            blocked_passes, 1,
            "passes made while the page was refused: the run spins"
        );
        lane.release(runtime);
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":4"),
            "{completed:?}"
        );
        assert_eq!(obligations(directory), 0);
    });
}

thread_local! {
    /// The core refuses the deliveries a purge removed (`refuse_purged`).
    static REFUSE_PURGED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The refusal `force_result_slots` plants: the purged deliveries while
/// `REFUSE_PURGED`.
fn refuse_purged(input: &Input) -> bool {
    matches!(input, Input::MessagesExpired { .. }) && REFUSE_PURGED.with(std::cell::Cell::get)
}

/// The QoS 1 copies the store holds for `session`.
fn stored_for(directory: &Path, session: mqttiumd_contract::ids::SessionId) -> usize {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .obligations
        .values()
        .filter(|obligation| obligation.target == session)
        .count()
}

/// The model's `CoreFills` and `CoreFrees`, the release by hand: an offline subscriber of `t` and of
/// `nothing/x` holds three copies the reload's rules no longer let it
/// read and two it may. The core refuses the batch of the three purged:
/// it goes back to the event, which waits for a release rather than
/// spins; after the release a later pass applies it, once. The session's
/// queue count ends equal to the store's.
#[test]
fn a_refused_batch_of_purged_deliveries_is_applied_once_after_a_release() {
    with_runtime(128, |runtime, directory| {
        runtime.owner.set_queue_limit(1000);
        let (subscriber, mut sub) = connected(runtime, b"narrowed");
        let mut subscribe = vec![0, 1, 0, 0, 1, b't', 1, 0, 9];
        subscribe.extend_from_slice(b"nothing/x");
        subscribe.push(1);
        runtime.packet(subscriber, 0x82, subscribe).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let session = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard.session)
            .unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        for id in 1..=5u16 {
            let body = if id <= 3 {
                publish_body(id)
            } else {
                let [high, low] = id.to_be_bytes();
                let mut body = vec![0, 9];
                body.extend_from_slice(b"nothing/x");
                body.extend_from_slice(&[high, low, 0, b'v']);
                body
            };
            runtime.packet(source, 0x32, body).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        assert_eq!(runtime.owner.queued_count(session), Some(5));
        let clock = Frozen::at(Instant::now());
        REFUSE_PURGED.with(|refuse| refuse.set(true));
        runtime.force_result_slots = Some(refuse_purged);
        runtime.reload_begin_rules(narrowing_rules());
        // Until the event holds its refused batch and the run waits.
        let mut released = false;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |r| r.reload.event.is_none(),
            |r, until| {
                let Some((held, true)) = r.reload_expired_held() else {
                    return;
                };
                assert_eq!(held, 1, "the refused batch is not given back to the event");
                if released || until.is_none() {
                    return;
                }
                assert_eq!(
                    (
                        r.owner.queued_count(session),
                        stored_for(directory, session)
                    ),
                    (Some(5), 2),
                    "the refused batch was applied, or the store did not purge"
                );
                assert!(
                    !r.reload_immediate_work(),
                    "a refused batch is retried at once"
                );
                // The release: what made the core refuse is freed, and the
                // coordinator is signalled.
                REFUSE_PURGED.with(|refuse| refuse.set(false));
                r.reload_forget_refusal();
                r.wake.wake();
                released = true;
            },
        );
        runtime.force_result_slots = None;
        REFUSE_PURGED.with(|refuse| refuse.set(false));
        assert!(served.is_ok(), "the event did not end: {served:?}");
        assert!(released, "the event never held a refused batch");
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        assert_eq!(stored_for(directory, session), 2);
        assert_eq!(
            runtime.owner.queued_count(session),
            Some(2),
            "the session's count is not the store's"
        );
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":3"),
            "{completed:?}"
        );
    });
}

/// The guard of the model's `NoBusinessDrain` mutant: an admission
/// drafted under the old policy is still in the box when the event
/// begins, the writer's lane full. The writer frees its lane after the
/// pass's dispatch and before the event's step: the step sends no page
/// while that admission waits, so the admission reaches the writer before
/// the event's first page (the visibility point), and the purge removes
/// its copy for the narrowed subscriber.
#[test]
fn an_admission_drafted_under_the_old_policy_reaches_the_writer_before_the_page() {
    with_runtime(128, |runtime, directory| {
        runtime.owner.set_queue_limit(1000);
        let (subscriber, mut sub) = connected(runtime, b"narrowed");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        let mut lane = Lane::on(runtime);
        lane.fill();
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert_eq!(
            runtime.owner.outbox().business_persists(),
            1,
            "the admission is not drafted in the box"
        );
        runtime.reload_begin_rules(narrowing_rules());
        runtime.dispatch().unwrap();
        lane.free();
        runtime.reload_progress(Instant::now()).unwrap();
        assert_eq!(
            runtime.reload_pages().map(|pages| pages.0),
            Some(false),
            "the event's page was sent before the admission drafted under the old policy"
        );
        let deadline = Instant::now() + PATIENCE;
        while runtime.reload.event.is_some() {
            assert!(Instant::now() < deadline, "the event did not end");
            lane.forward();
            pump(runtime);
            runtime.reload_progress(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let first = |kind| lane.sent.iter().position(|sent| *sent == kind);
        assert!(
            first("persist")
                .is_some_and(|persist| first("page").is_some_and(|page| persist < page)),
            "the writer's order: {:?}",
            lane.sent
        );
        lane.release(runtime);
        let (kind, body) = read_frame(&mut publisher);
        assert_eq!(
            (kind, body.get(2)),
            (0x40, None),
            "the publication's PUBACK"
        );
        assert_eq!(obligations(directory), 0, "the narrowed copy was kept");
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":1"),
            "{completed:?}"
        );
    });
}

/// The sessions `alice` holds.
fn sessions_of_alice(runtime: &Runtime<'_>) -> usize {
    runtime
        .owner
        .session_owners()
        .filter(|(_, owner, _)| owner.is_some_and(|o| o.as_slice() == b"alice"))
        .count()
}

/// A reload removes `alice`, who holds more offline sessions than the
/// event's step may revoke in one pass (`SESSION_EXPIRY_PER_TURN`), on
/// the direct (volatile) store; they are offline, and the broker quiet,
/// before the request. The pass that takes the request already revokes
/// some, with no answer of the store read since. In a quiet run at a frozen instant the
/// event revokes them over several passes, no pass ending more than that
/// bound, and ends with none of hers left.
#[test]
fn a_reload_revokes_many_sessions_of_a_removed_user_within_the_bound_of_a_pass() {
    const SESSIONS: usize = 2 * super::super::SESSION_EXPIRY_PER_TURN + 3;
    let mode = crate::writer::StorageMode::Volatile {
        snapshot_interval: None,
    };
    with_settling_store_in(Limits::BOUNDED, mode, 128, |runtime, _, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        for index in 0..SESSIONS {
            let (generation, _client) = peer(runtime);
            {
                let peer = runtime.peers.get_mut(&generation).unwrap();
                peer.version = Some(codec::Version::V5);
                peer.auth =
                    crate::security::PeerAuth::User(SharedBytes::copy_from(b"alice", 64).unwrap());
            }
            let client = format!("alice-{index}");
            runtime
                .connect_admitted(generation, alice(client.as_bytes(), codec::Version::V5))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            runtime.close(generation, "test_offline").unwrap();
        }
        until(runtime, |r| {
            r.owner
                .session_owners()
                .filter(|(_, owner, bound)| {
                    !bound && owner.is_some_and(|o| o.as_slice() == b"alice")
                })
                .count()
                == SESSIONS
        });
        quiesce(runtime);
        let clock = Frozen::at(Instant::now());
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        let mut left = SESSIONS;
        let mut revoking_passes = 0;
        let mut passes = 0;
        let mut first_revoking = None;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |_| records(directory, "policy_reload_completed").len() == 1,
            |r, _| {
                passes += 1;
                let now = sessions_of_alice(r);
                if now < left && first_revoking.is_none() {
                    first_revoking = Some(passes);
                }
                assert!(
                    left - now <= super::super::SESSION_EXPIRY_PER_TURN,
                    "{} sessions revoked in one pass",
                    left - now
                );
                revoking_passes += usize::from(now < left);
                left = now;
            },
        );
        assert!(served.is_ok(), "the event did not end: {served:?}");
        assert_eq!(
            sessions_of_alice(runtime),
            0,
            "a session of the removed user remains"
        );
        assert!(revoking_passes >= 3, "revoked in {revoking_passes} passes");
        // The sessions were offline and every answer read before the
        // request: the pass that takes it revokes, from no fresh answer.
        assert_eq!(
            first_revoking,
            Some(1),
            "the first revocations waited for another pass"
        );
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains(&format!("\"closed_sessions\":{SESSIONS}")),
            "{completed:?}"
        );
    });
}

/// A connection whose CONNECT, with credentials, is checked by the pool
/// and answered; its CONNACK read.
fn verified(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime.wait_for_credentials(generation, connect).unwrap();
    turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers.get(&generation).is_some_and(|p| p.connected)
    });
    let (first, body) = read_frame(&mut client);
    assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK");
    (generation, client)
}

/// Whether `client` receives nothing for `wait`, the run served meanwhile.
fn quiet_for(runtime: &mut Runtime<'_>, client: &mut TcpStream, wait: Duration) -> bool {
    let deadline = Instant::now() + wait;
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut byte = [0u8; 1];
    let quiet = loop {
        match client.peek(&mut byte) {
            Ok(_) => break false,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("the connection failed: {error}"),
        }
        if Instant::now() >= deadline {
            break true;
        }
        runtime.turn_at(Instant::now()).unwrap();
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    quiet
}

/// The Wills the store holds.
fn stored_wills(directory: &Path) -> usize {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .wills
        .len()
}

/// The model's `WillDue` (`mut-no-will-gate`, `mut-will-stays-gated`):
/// a SIGHUP begins an event that the store's deferrals keep going; the
/// connection of `alice`, whom the new file still lets write the Will's
/// topic, is lost meanwhile: her Will is due during the event. It is not
/// published while the event lasts (the Wills are gated from its
/// beginning) and it is published once the event ends, with no other
/// request.
#[test]
fn a_will_due_during_an_event_is_published_once_the_event_ends() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let bob = codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("bob".into()),
                password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec())),
                flagged: true,
            },
            ..connect_packet(b"watcher")
        };
        let (watch, mut watcher) = verified(runtime, bob);
        let mut filter = vec![0, 1, 0, 0, 9];
        filter.extend_from_slice(b"atelier/#");
        filter.push(1);
        runtime.packet(watch, 0x82, filter).unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.inflight.is_empty() && r.inputs.is_empty()
        });
        assert_eq!(read_frame(&mut watcher).0, 0x90);
        let with_will = codec::Connect {
            will: super::will_connect(b"a", SessionExpiry::Never).will,
            ..alice(b"a", codec::Version::V5)
        };
        let (lost, client) = verified(runtime, with_will);
        assert_eq!(stored_wills(directory), 1);
        // SIGHUP: a file that still lets both users read and write the
        // Will's topic; the store defers the event's page.
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic readwrite atelier/#\nuser bob\ntopic read atelier/#\n"),
        );
        runtime.reload.request.raise();
        turns_until(runtime, Instant::now, |r| r.reload.event.is_some());
        // Her connection is lost during the event: the Will is due.
        drop(client);
        turns_until(runtime, Instant::now, |r| !r.peers.contains_key(&lost));
        assert!(
            quiet_for(runtime, &mut watcher, Duration::from_millis(500)),
            "the Will was published during the event"
        );
        assert!(runtime.reload.event.is_some(), "the event did not stall");
        assert_eq!(
            stored_wills(directory),
            1,
            "the Will was decided during the event"
        );
        // The store answers: the event ends, no other request comes.
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        assert!(!runtime.reload.pending);
        assert!(
            !quiet_for(runtime, &mut watcher, Duration::from_secs(3)),
            "the Will was not published once the event ended"
        );
        let (first, body) = served_frame(runtime, &mut watcher);
        assert_eq!(first & 0xf0, 0x30, "the Will was not published");
        assert!(body.ends_with(b"offline-private"));
        turns_until(runtime, Instant::now, |_| stored_wills(directory) == 0);
        assert!(runtime.peers[&watch].connected);
    });
}

/// The model's `CoreFills` and `CoreFrees` (`mut-no-release-wake`): the
/// core refuses the batch of purged deliveries in a pass that makes no
/// other progress, and the coordinator waits. A retained publication read
/// after the event's page went out has its admission held on the writer's
/// lane, behind the page, while the batch is refused; then the core's room
/// is freed and the admission goes on to the writer. The writer's answer
/// to it, and its signal, are all that wakes the coordinator: the pass
/// that reads it lets the batch be applied, once, and the event ends.
#[test]
fn a_refused_batch_of_purged_deliveries_goes_on_at_the_signal_of_a_writer_answer() {
    with_runtime(128, |runtime, directory| {
        let (session, (source, mut publisher)) =
            super::reconcile_schedules::queued_for_offline(runtime, 3);
        assert_eq!(runtime.owner.queued_count(session), Some(3));
        let clock = Frozen::at(Instant::now());
        let lane = Lane::on(runtime);
        REFUSE_PURGED.with(|refuse| refuse.set(true));
        runtime.force_result_slots = Some(refuse_purged);
        runtime.reload_begin_rules(narrowing_rules());
        // 0: the page waits on the lane; 1: the publication read; 2: the
        // page went on; 3: the admission went on with the room freed.
        let mut phase = 0;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |r| r.reload.event.is_none(),
            |r, until| match phase {
                0 if r.reload_pages().is_some_and(|pages| pages.0) => {
                    r.packet(source, 0x33, publish_body(9)).unwrap();
                    phase = 1;
                }
                1 => {
                    // The admission waits behind the page for the lane.
                    let page = lane.lane.try_recv().expect("the page on the lane");
                    assert!(matches!(page, Request::PolicyReconcile(_)), "not the page");
                    assert!(lane.writer.try_send(page).is_ok(), "the writer's lane");
                    phase = 2;
                }
                2 if until.is_some() && r.reload_expired_held() == Some((1, true)) => {
                    assert_eq!(
                        r.owner.queued_count(session),
                        Some(3),
                        "the refused batch was applied"
                    );
                    REFUSE_PURGED.with(|refuse| refuse.set(false));
                    let admission = lane.lane.try_recv().expect("the admission on the lane");
                    assert!(
                        matches!(&admission, Request::Effect(effect)
                            if matches!(effect.effect(), Effect::Persist { .. })),
                        "not the admission"
                    );
                    assert!(lane.writer.try_send(admission).is_ok(), "the writer's lane");
                    phase = 3;
                }
                _ => {}
            },
        );
        runtime.force_result_slots = None;
        REFUSE_PURGED.with(|refuse| refuse.set(false));
        lane.release(runtime);
        assert_eq!(phase, 3, "the event never waited on a refused batch");
        assert!(served.is_ok(), "the event did not end: {served:?}");
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        assert_eq!(runtime.owner.queued_count(session), Some(0));
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":3"),
            "{completed:?}"
        );
    });
}

/// The model's `mut-drop-pending`: a second SIGHUP taken while the first
/// event's page is out. At the first event's end the second is read: it
/// begins with generation 2 and completes in the quiet run that follows,
/// no read fails, nothing stays pending, and its rules are in force.
#[test]
fn a_second_sighup_pending_at_the_first_events_end_completes_as_generation_two() {
    let mode = crate::writer::StorageMode::Volatile {
        snapshot_interval: None,
    };
    with_settling_store_in(Limits::BOUNDED, mode, 128, |runtime, _, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        quiesce(runtime);
        let clock = Frozen::at(Instant::now());
        write_config_of(directory, &[ALICE], Some("topic read a\n"));
        runtime.reload.request.raise();
        runtime.turn_at(clock.now()).unwrap();
        assert_eq!(
            runtime.reload_pages().map(|p| p.0),
            Some(true),
            "the first event's page is not out"
        );
        write_config_of(directory, &[ALICE], Some("topic read b\n"));
        runtime.reload.request.raise();
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |_| records(directory, "policy_reload_completed").len() == 2,
            |_, _| {},
        );
        assert!(
            served.is_ok(),
            "the second event did not end: {served:?}, completed {:?}",
            records(directory, "policy_reload_completed")
        );
        let generations: Vec<u64> =
            super::reconcile_schedules::journal_of(directory, "policy_reload_completed")
                .iter()
                .map(|record| record["details"]["generation"].as_u64().unwrap())
                .collect();
        assert_eq!(generations, [1, 2], "the generations completed");
        assert!(
            records(directory, "policy_reload_failed").is_empty(),
            "a read failed"
        );
        assert_eq!(runtime.reload.generation, 2);
        assert!(!runtime.reload.pending, "a request is still pending");
        assert!(runtime.reload.event.is_none());
    });
}

/// The model's `LcFills` and `LcFrees`: `alice`, removed by a reload,
/// holds an offline session while the lifecycle queue holds as many
/// session expiries as it has room for. The event's step does not queue
/// her revocation while the room is taken; once one expiry leaves, the
/// step queues it, and only once however many steps follow; once the
/// queue is free the event ends with her session revoked.
#[test]
fn a_revocation_waits_for_room_in_the_lifecycle_and_is_queued_once() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let (generation, _client) = verified(runtime, alice(b"alice-c", codec::Version::V5));
        runtime.close(generation, "test_offline").unwrap();
        turns_until(runtime, Instant::now, |r| {
            sessions_of_alice(r) == 1 && r.owner.session_owners().all(|(_, _, bound)| !bound)
        });
        let guard = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard)
            .unwrap();
        // Other expiries take every place of the lifecycle's room.
        let fillers: Vec<mqttiumd_contract::ids::SessionId> = (0..crate::writer::SESSIONS as u64)
            .map(|n| mqttiumd_contract::ids::SessionId::new(2_000_000 + n))
            .collect();
        for session in &fillers {
            runtime
                .lifecycle
                .push_expiry(super::super::lifecycle_queue::waiting::Waiting {
                    input: Input::RevokeSession {
                        guard: SessionGuard {
                            session: *session,
                            opened_by: None,
                        },
                    },
                    client: None,
                    session: Some(*session),
                    connection: None,
                });
        }
        assert_eq!(
            runtime.lifecycle.expiries_waiting(),
            crate::writer::SESSIONS
        );
        // SIGHUP removes alice; the event's steps, by hand, no drain.
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the event did not begin");
        let revoke = Input::RevokeSession { guard };
        let queued = |r: &Runtime<'_>| r.lifecycle.all().filter(|w| w.input == revoke).count();
        for _ in 0..3 {
            runtime.dispatch().unwrap();
            runtime.reload_progress(Instant::now()).unwrap();
            assert!(
                runtime.reload_pages().is_some_and(|pages| pages.0),
                "the event's request is not out"
            );
            assert_eq!(queued(runtime), 0, "a revocation was queued with no room");
        }
        // One expiry leaves: the room returns.
        runtime.lifecycle.cancel_expiries(fillers[0]);
        for _ in 0..3 {
            runtime.reload_progress(Instant::now()).unwrap();
            assert_eq!(queued(runtime), 1, "the revocation is not queued once");
        }
        for session in &fillers[1..] {
            runtime.lifecycle.cancel_expiries(*session);
        }
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        assert_eq!(
            sessions_of_alice(runtime),
            0,
            "the removed user's session remains"
        );
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"closed_sessions\":1"),
            "{completed:?}"
        );
    });
}

/// The model's `released-shared-expiry-slot` and
/// `reach-sweep-done-after-refusal`: an offline subscriber holds five
/// copies, two of which expire; a message-expiry sweep is sent and its
/// answer, which removes the expired ones, is held. The reload's purge
/// removes the others; the core is full and the drain refuses their batch
/// while the sweep's answer is outstanding. The writer's answer to a held
/// admission frees the core and wakes the coordinator: the next pass takes
/// the batch and the event ends. Then the sweep's answer is read: it is
/// not discarded, its input is taken, and the queue count ends at zero.
#[test]
fn a_purge_batch_refused_while_a_sweeps_answer_is_outstanding_is_taken_before_it() {
    use crate::session_time::testing::FakeClock;
    let reading = |tick| SessionClockReading {
        domain: [0x5f; 32],
        tick,
    };
    const START: u64 = 1_000_000_000_000;
    let expiring = |packet_id: u16| {
        let [high, low] = packet_id.to_be_bytes();
        vec![0, 1, b't', high, low, 5, 0x02, 0, 0, 0, 1, b'x']
    };
    let fake = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, fake.clone(), |runtime, directory| {
        let (session, (source, mut publisher)) =
            super::reconcile_schedules::queued_for_offline(runtime, 3);
        for id in 4..=5 {
            runtime.packet(source, 0x32, expiring(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        assert_eq!(runtime.owner.queued_count(session), Some(5));
        // The sweep is sent; its answer is held by the test.
        fake.set(reading(START + 2_000_000_000));
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        assert!(runtime.message_expiry_request.is_some(), "no sweep");
        let sweep = next_control_reply(runtime);
        assert!(
            matches!(&sweep, ControlResponse::MessageExpiry { result: Ok(s), .. }
                if !s.removed.is_empty()),
            "the sweep removed no expired copy"
        );
        let clock = Frozen::at(Instant::now());
        let lane = Lane::on(runtime);
        REFUSE_PURGED.with(|refuse| refuse.set(true));
        runtime.force_result_slots = Some(refuse_purged);
        runtime.reload_begin_rules(narrowing_rules());
        // 0: the page waits on the lane; 1: an admission read behind it;
        // 2: the page went on; 3: the core's room freed by the writer's
        // answer to the admission.
        let mut phase = 0;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |r| r.reload.event.is_none(),
            |r, until| match phase {
                0 if r.reload_pages().is_some_and(|pages| pages.0) => {
                    r.packet(source, 0x33, publish_body(9)).unwrap();
                    phase = 1;
                }
                1 => {
                    let page = lane.lane.try_recv().expect("the page on the lane");
                    assert!(matches!(page, Request::PolicyReconcile(_)), "not the page");
                    assert!(lane.writer.try_send(page).is_ok(), "the writer's lane");
                    phase = 2;
                }
                2 if until.is_some() && r.reload_expired_held() == Some((1, true)) => {
                    assert!(
                        r.message_expiry_request.is_some(),
                        "the sweep's answer is not outstanding at the refusal"
                    );
                    REFUSE_PURGED.with(|refuse| refuse.set(false));
                    let admission = lane.lane.try_recv().expect("the admission on the lane");
                    assert!(lane.writer.try_send(admission).is_ok(), "the writer's lane");
                    phase = 3;
                }
                _ => {}
            },
        );
        runtime.force_result_slots = None;
        REFUSE_PURGED.with(|refuse| refuse.set(false));
        lane.release(runtime);
        // The sweep's answer comes now, after the event.
        runtime.apply_control_response(sweep).unwrap();
        assert_eq!(
            records(directory, "message_expiry_result_ignored"),
            Vec::<String>::new(),
            "the sweep's answer was discarded"
        );
        assert_eq!(phase, 3, "the event never waited on a refused batch");
        assert!(served.is_ok(), "the event did not end: {served:?}");
        turns_until(runtime, Instant::now, |r| {
            r.message_expiry_request.is_none()
                && r.message_expiry_input.is_none()
                && r.inputs.is_empty()
                && r.inflight.is_empty()
        });
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        assert_eq!(
            runtime.owner.queued_count(session),
            Some(0),
            "a batch of removals was not applied"
        );
        assert_eq!(obligations(directory), 0);
    });
}

/// The model's `reach-late-room-answer`: `alice`, removed by a reload,
/// holds three offline sessions and the lifecycle's room for revocations
/// is one. The writer's control lane is served by the test, which lets
/// its requests on only once a pass has read the writer's results and
/// ended in a wait with the room taken: the answer that frees the room
/// comes after that reading. The answer's signal ends the wait; the pass
/// it starts reads the answer, which the drain applies after the event's
/// step, so that pass queues no revocation; a later pass, the room free,
/// queues the next one. The event ends with her sessions revoked, each
/// queued once.
#[test]
fn a_revocation_waiting_for_room_freed_by_a_late_lifecycle_answer_is_queued_by_the_next_pass() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        for index in 0..3 {
            let client = format!("alice-{index}");
            let (generation, _client) =
                verified(runtime, alice(client.as_bytes(), codec::Version::V5));
            runtime.close(generation, "test_offline").unwrap();
            turns_until(runtime, Instant::now, |r| {
                r.owner.session_owners().all(|(_, _, bound)| !bound)
                    && r.lifecycle.is_empty()
                    && r.session_requests.is_empty()
            });
        }
        assert_eq!(sessions_of_alice(runtime), 3);
        let clock = Frozen::at(Instant::now());
        let (sender, control) = crate::wake::signalled_with_space(
            64,
            &crate::wake::Wake::new(),
            // The test's reading of the lane does not wake the coordinator.
            &crate::wake::Wake::new(),
        );
        let writer = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, sender);
        runtime.reload.test_lifecycle_room = Some(1);
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        let revocations = |r: &Runtime<'_>| -> Vec<u64> {
            r.lifecycle
                .all()
                .filter_map(|waiting| match &waiting.input {
                    Input::RevokeSession { guard } => Some(guard.session.get()),
                    _ => None,
                })
                .collect()
        };
        // Each session's revocation as queued: the number of passes after
        // which it appeared in the lifecycle having been absent before.
        let mut appearances = std::collections::BTreeMap::<u64, u32>::new();
        let mut present = Vec::new();
        // The pass after which the held answers were let on, the revocations
        // then queued, and the passes since.
        let mut late: Option<(usize, usize)> = None;
        let mut queued_after_late = Vec::new();
        let mut trace = Vec::new();
        let mut held = std::collections::VecDeque::new();
        let mut pass = 0;
        let served = served_frozen(
            runtime,
            &clock,
            false,
            |r| {
                r.reload.event.is_none()
                    && !records(directory, "policy_reload_completed").is_empty()
            },
            |r, until| {
                pass += 1;
                let mut sent = Vec::new();
                while let Ok(request) = control.try_recv() {
                    sent.push(match &request {
                        crate::writer::ControlRequest::Lifecycle(effect, _) => {
                            let effect = format!("{:?}", effect.effect());
                            effect[..effect.find([' ', '{', '(']).unwrap_or(effect.len())]
                                .to_owned()
                        }
                        _ => "other".to_owned(),
                    });
                    held.push_back(request);
                }
                let now = revocations(r);
                for session in &now {
                    if !present.contains(session) {
                        *appearances.entry(*session).or_default() += 1;
                    }
                }
                let queued: usize = appearances.values().map(|n| *n as usize).sum();
                trace.push((
                    pass,
                    now.len(),
                    r.lifecycle.expiries_waiting(),
                    queued,
                    until.is_some(),
                    held.len(),
                    sent,
                ));
                // After a late answer: the pass that reads it queues
                // nothing (the drain applies it after the step); a later
                // pass queues the next revocation.
                if let Some((at, before)) = late
                    && queued > before
                {
                    queued_after_late.push((pass - at, queued - before));
                    late = None;
                }
                present = now;
                // The pass waits with the room taken and a revoking
                // session not yet queued: the held answers go on now.
                if until.is_some()
                    && r.lifecycle.expiries_waiting() == 1
                    && sessions_of_alice(r) > present.len()
                    && !held.is_empty()
                {
                    for request in held.drain(..) {
                        assert!(
                            writer.try_send(request).is_ok(),
                            "the writer's control lane"
                        );
                    }
                    late = Some((pass, queued));
                } else if until.is_some() {
                    for request in held.drain(..) {
                        assert!(
                            writer.try_send(request).is_ok(),
                            "the writer's control lane"
                        );
                    }
                }
            },
        );
        while let Ok(request) = control.try_recv() {
            held.push_back(request);
        }
        for request in held.drain(..) {
            assert!(writer.try_send(request).is_ok());
        }
        runtime.writer.threaded_mut().control_sender = writer;
        runtime.reload.test_lifecycle_room = None;
        assert!(
            served.is_ok(),
            "the event did not end: {served:?}; {trace:?}"
        );
        assert!(
            queued_after_late.len() >= 2
                && queued_after_late
                    .iter()
                    .all(|(passes, queued)| *passes >= 2 && *queued == 1),
            "the pass after a late answer did not queue one revocation: {queued_after_late:?}; \
             (pass, revoking, expiries, queued, waits, held, sent) {trace:?}"
        );
        assert_eq!(appearances.len(), 3, "{appearances:?}");
        assert!(
            appearances.values().all(|n| *n == 1),
            "queued twice: {appearances:?}"
        );
        assert_eq!(
            sessions_of_alice(runtime),
            0,
            "a session of the removed user remains"
        );
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"closed_sessions\":3"),
            "{completed:?}"
        );
    });
}

thread_local! {
    /// How far the next pass's hook moves the frozen clock.
    static MID_PASS: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

/// The hook `test_mid_pass` runs: the frozen clock moves once, inside
/// the pass that read a deferral, between the reading of the writer's
/// results and the step.
fn advance_mid_pass(runtime: &Runtime<'_>) {
    if runtime
        .reload
        .event
        .as_deref()
        .is_some_and(|event| event.retry_at.is_some())
        && let Some(by) = MID_PASS.with(std::cell::Cell::take)
    {
        std::mem::forget(Frozen::at(crate::mono::now() + by));
    }
}

/// The model's `reach-due-crossed-in-pass`: the store defers the event's
/// first page. The pass that reads the deferral takes the retry instant
/// from a fresh reading of the clock; the clock then passes that instant
/// inside the pass, before the step, which judges it by the pass's
/// earlier instant: no page is sent in that pass and the event does not
/// make it runnable. The wait's bound is the retry instant, already past,
/// and the next pass sends the page with no move of the clock; the event
/// ends.
#[test]
fn a_retry_instant_passed_within_a_pass_is_acted_on_by_the_next_pass() {
    with_runtime(128, |runtime, directory| {
        let _ = super::reconcile_schedules::queued_for_offline(runtime, 2);
        let clock = Frozen::at(Instant::now());
        runtime.reload.test_deferrals = 1;
        runtime.reload.test_mid_pass = Some(advance_mid_pass);
        runtime.reload_begin_rules(narrowing_rules());
        // 0: the first page out; 1: the deferral read, the clock moved in
        // that pass; 2: the page sent again by the next pass.
        let mut phase = 0;
        let mut crossed_at = None;
        let served = served_frozen(
            runtime,
            &clock,
            true,
            |r| r.reload.event.is_none(),
            |r, until| {
                let event = r.reload.event.as_deref();
                match phase {
                    0 if event.is_some_and(|e| e.page_out && e.retry_at.is_none()) => {
                        // Twice the store's retry pause.
                        MID_PASS.with(|by| by.set(Some(Duration::from_millis(100))));
                        phase = 1;
                    }
                    1 if event.is_some_and(|e| e.retry_at.is_some()) => {
                        let retry = event.and_then(|e| e.retry_at).unwrap();
                        let now = clock.now();
                        assert!(retry <= now, "the clock did not pass the retry instant");
                        assert!(
                            !event.is_some_and(|e| e.page_out),
                            "the page was sent in the pass that read its deferral"
                        );
                        // The pass ran at the instant its hook left behind.
                        let pass_now = now - Duration::from_millis(100);
                        assert!(
                            !r.reload_immediate_work(),
                            "the deferred page made the pass runnable"
                        );
                        assert_eq!(
                            r.wait_bound(pass_now),
                            Some(retry),
                            "the wait's bound is not the retry instant ({until:?})"
                        );
                        crossed_at = Some(now);
                        phase = 2;
                    }
                    2 => {
                        assert_eq!(
                            Some(clock.now()),
                            crossed_at,
                            "the clock moved before the page"
                        );
                        assert!(
                            event.is_none_or(|e| e.page_out || e.purge_done),
                            "the next pass did not send the page"
                        );
                        phase = 3;
                    }
                    _ => {}
                }
            },
        );
        runtime.reload.test_mid_pass = None;
        MID_PASS.with(|by| by.set(None));
        assert!(served.is_ok(), "the event did not end: {served:?}");
        assert_eq!(phase, 3, "the deferral was not read in a pass of its own");
        assert_eq!(records(directory, "policy_reload_completed").len(), 1);
    });
}
