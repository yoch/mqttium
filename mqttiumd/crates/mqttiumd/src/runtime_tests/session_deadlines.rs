//! The expiry of detached sessions and the durable clock checkpoint,
//! waited for at their instants, so that a coordinator needs no tick to
//! find them.
//!
//! Each case is driven on the real runtime and its threaded writer. The
//! session clock is injected (`FakeClock`) and the coordinator's clock
//! frozen (`mono::Frozen`) where the instant matters; the case with the
//! system clock waits on the real clocks.
use super::*;
use crate::session_time::testing::FakeClock;

const DOMAIN: [u8; 32] = [0x5d; 32];
const START: u64 = 1_000_000_000_000;
const SECOND: u64 = 1_000_000_000;

fn reading(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: DOMAIN,
        tick,
    }
}

/// The removal of the coordinator's tick, for this thread until dropped.
struct Uncapped(bool);

impl Uncapped {
    fn on() -> Self {
        Self(UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true)))
    }
}

impl Drop for Uncapped {
    fn drop(&mut self) {
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(self.0));
    }
}

/// The message-expiry sweeps skipped while the store holds no expiring
/// message, as in the product, for this thread until dropped: no sweep
/// bounds the wait, and none competes with the checkpoint for the
/// control lane.
struct SkipEmptySweeps(bool);

impl SkipEmptySweeps {
    fn on() -> Self {
        Self(SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)))
    }
}

impl Drop for SkipEmptySweeps {
    fn drop(&mut self) {
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.0));
    }
}

/// Whether the tick is still listed for the sessions' obligations.
fn ticked_for_sessions(runtime: &Runtime<'_>, now: Instant) -> bool {
    runtime
        .tick_obligations(now)
        .iter()
        .any(|(name, _)| *name == "session_expiry")
}

/// A session of `client` that outlives its connection by `seconds`, its
/// connection closed: its expiry timer is armed.
fn detached(runtime: &mut Runtime<'_>, client: &[u8], seconds: u32) -> SessionId {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry: SessionExpiry::After(seconds),
        ..connect_packet(client)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20, "CONNACK");
    let session = runtime.peers[&generation].session.unwrap();
    runtime.close(generation, "test_lost").unwrap();
    until(runtime, |r| {
        r.expiry_timers.contains_key(&session)
            && !r.owner.session_status().lifecycle_pending
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
    });
    session
}

/// The logical instant `session` expires at.
fn deadline_of(runtime: &Runtime<'_>, session: SessionId) -> u64 {
    runtime.expiry_timers[&session]
        .detached
        .deadline
        .expect("a finite deadline")
}

/// Whether the expiry of `session` was queued.
fn queued(runtime: &Runtime<'_>, session: SessionId) -> bool {
    runtime
        .expiry_timers
        .get(&session)
        .is_none_or(|timer| timer.queued)
}

/// Moves the session clock and the coordinator's frozen clock together
/// by `by` nanoseconds.
fn advance(clock: &FakeClock, frozen: &crate::mono::Frozen, tick: &mut u64, by: u64) {
    *tick += by;
    clock.set(reading(*tick));
    frozen.advance(Duration::from_nanos(by));
}

/// The wait a pass at `now` ends with: `None` for another pass at once.
fn wait_after(runtime: &mut Runtime<'_>, now: Instant) -> Option<Option<Instant>> {
    runtime.turn_at(now).unwrap();
    runtime.after_pass(true, true, now).wait_until()
}

/// The sessions' part of the wait after a pass at `now` ends exactly at
/// `expected`, and the whole wait, `until`, ends after `now` and no later
/// (another obligation may end it earlier).
#[track_caller]
fn ends_at(runtime: &Runtime<'_>, now: Instant, until: Option<Option<Instant>>, expected: Instant) {
    assert_eq!(
        runtime.session_wait_until(now),
        Some(expected),
        "the sessions' wait does not end at the expiry"
    );
    assert!(
        matches!(until, Some(Some(until)) if until > now && until <= expected),
        "the wait ends at {:?}, the expiry is in {:?}; obligations {:?}, core timers {:?}, connections {:?}",
        until
            .flatten()
            .map(|until| until.saturating_duration_since(now)),
        expected.saturating_duration_since(now),
        runtime.tick_obligations(now),
        runtime
            .timers
            .values()
            .min()
            .map(|at| at.saturating_duration_since(now)),
        runtime
            .peer_deadlines
            .earliest()
            .map(|at| at.saturating_duration_since(now)),
    );
}

/// Two detached sessions expire each at its own instant, the earlier
/// first, and the wait after each pass ends at the next one: not at the
/// tick, not later.
#[test]
fn two_detached_sessions_expire_in_order_at_their_instants() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipEmptySweeps::on());
        let late = detached(runtime, b"expires-late", 2);
        let early = detached(runtime, b"expires-early", 1);
        let (early_at, late_at) = (deadline_of(runtime, early), deadline_of(runtime, late));
        assert!(early_at < late_at);
        let frozen = crate::mono::Frozen::at(Instant::now());
        let mut tick = START;
        let logical = runtime.session_now().unwrap();
        let now = frozen.now();
        assert!(
            !ticked_for_sessions(runtime, now),
            "the sessions' expiry is still a tick obligation"
        );
        let until = wait_after(runtime, now);
        ends_at(
            runtime,
            now,
            until,
            now + Duration::from_nanos(early_at - logical),
        );
        advance(&clock, &frozen, &mut tick, early_at - logical - 1);
        runtime.turn_at(frozen.now()).unwrap();
        assert!(!queued(runtime, early), "expired one nanosecond early");
        advance(&clock, &frozen, &mut tick, 1);
        let now = frozen.now();
        let until = wait_after(runtime, now);
        assert!(queued(runtime, early), "not expired at its instant");
        assert!(!queued(runtime, late), "the later session expired early");
        ends_at(
            runtime,
            now,
            until,
            now + Duration::from_nanos(late_at - early_at),
        );
        advance(&clock, &frozen, &mut tick, late_at - early_at);
        runtime.turn_at(frozen.now()).unwrap();
        assert!(queued(runtime, late), "not expired at its instant");
    });
}

/// One session more than a pass queues, due at once: a pass queues
/// `SESSION_EXPIRY_PER_TURN`, the last one the pass that follows at once,
/// with no wait between them.
#[test]
fn simultaneous_expiries_beyond_a_pass_take_two_passes_without_a_wait() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _uncapped = Uncapped::on();
        let sessions: Vec<SessionId> = (0..=SESSION_EXPIRY_PER_TURN)
            .map(|n| detached(runtime, format!("simultaneous-{n}").as_bytes(), 1))
            .collect();
        clock.set(reading(START + SECOND));
        let now = crate::mono::now();
        runtime.turn_at(now).unwrap();
        let first = sessions.iter().filter(|s| queued(runtime, **s)).count();
        assert_eq!(first, SESSION_EXPIRY_PER_TURN, "a pass queues its turn");
        assert_eq!(
            runtime.after_pass(true, true, now),
            PassEnd::Again(Runnable::ScanLeft),
            "the last waits"
        );
        runtime.turn_at(now).unwrap();
        assert!(
            sessions.iter().all(|s| queued(runtime, *s)),
            "the next pass leaves the last"
        );
    });
}

/// Runs `test` with the writer's control lane swapped for one of `slots`
/// places that the test reads: the writer never sees what the coordinator
/// sends. The writer's own sender is kept meanwhile and put back after,
/// also on unwind: a writer whose control lane had lost its every sender
/// would end at its own pace, and the coordinator's next pass, or the
/// teardown's `Stop`, would find it gone.
fn with_held_control_lane<R>(
    runtime: &mut Runtime<'_>,
    slots: usize,
    test: impl FnOnce(&mut Runtime<'_>, &crate::wake::LaneReceiver<ControlRequest>) -> R,
) -> R {
    let requests = crate::wake::Wake::new();
    let (sender, receiver) =
        crate::wake::signalled_with_space(slots, &requests, &runtime.wake.clone());
    let writers = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, sender);
    let outcome =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| test(runtime, &receiver)));
    runtime.writer.threaded_mut().control_sender = writers;
    outcome.unwrap_or_else(|payload| std::panic::resume_unwind(payload))
}

/// The `session_clock_degraded` rows of the event file.
fn degraded_rows(directory: &Path) -> usize {
    rows(directory, "session_clock_degraded")
}

/// The records of `kind` in the journal.
fn rows(directory: &Path, kind: &str) -> usize {
    let kind = format!("\"{kind}\"");
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains(&kind))
        .count()
}

/// A writer that refuses the checkpoint request for want of room through
/// both thresholds: the wait after the refusal at 30 s is not zero (the
/// submission waits for the writer's space signal), it ends at the
/// degradation's instant, 31 s and one nanosecond, which is recorded
/// then; one place freed signals the coordinator, and its next pass
/// submits the request.
#[test]
fn a_checkpoint_refused_through_both_thresholds_waits_for_space() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipEmptySweeps::on());
        detached(runtime, b"checkpoint-refused", 3600);
        with_held_control_lane(runtime, 1, |runtime, lane| {
            runtime
                .writer
                .try_send_control(ControlRequest::Barrier)
                .unwrap();
            let frozen = crate::mono::Frozen::at(Instant::now());
            let mut tick = START;
            runtime.last_clock_checkpoint = frozen.now();
            let base = frozen.now();
            let degrade = base + Duration::from_secs(31) + Duration::from_nanos(1);
            advance(&clock, &frozen, &mut tick, 30 * SECOND);
            let now = frozen.now();
            let until = wait_after(runtime, now);
            assert!(runtime.clock_checkpoint.is_none(), "the lane took it");
            assert!(
                !ticked_for_sessions(runtime, now),
                "the checkpoint is still a tick obligation"
            );
            assert!(
                matches!(until, Some(Some(until)) if until > now && until <= degrade),
                "a refused submission spins or loses its degradation: {until:?}"
            );
            advance(&clock, &frozen, &mut tick, SECOND);
            runtime.turn_at(frozen.now()).unwrap();
            assert!(!runtime.checkpoint_degraded, "degraded at 31 s");
            advance(&clock, &frozen, &mut tick, 1);
            assert_eq!(frozen.now(), degrade);
            runtime.turn_at(frozen.now()).unwrap();
            assert!(runtime.checkpoint_degraded, "not degraded after 31 s");
            assert_eq!(degraded_rows(directory), 1);
            assert!(runtime.clock_checkpoint.is_none(), "the lane took it");
            let _ = runtime.wake.take();
            assert!(matches!(lane.try_recv(), Ok(ControlRequest::Barrier)));
            assert!(
                runtime.wake.is_pending(),
                "the place freed left the refused coordinator unsignalled"
            );
            runtime.turn_at(frozen.now()).unwrap();
            assert!(
                runtime.clock_checkpoint.is_some(),
                "the signalled pass did not submit the checkpoint"
            );
            assert!(matches!(
                lane.try_recv(),
                Ok(ControlRequest::ClockCheckpoint { .. })
            ));
        });
    });
}

/// A checkpoint request the writer accepted and does not answer: the
/// wait after the submission ends at the degradation's instant, which is
/// recorded then, once.
#[test]
fn an_accepted_checkpoint_left_unanswered_degrades_at_its_instant() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipEmptySweeps::on());
        detached(runtime, b"checkpoint-held", 3600);
        with_held_control_lane(runtime, 4, |runtime, lane| {
            let frozen = crate::mono::Frozen::at(Instant::now());
            let mut tick = START;
            runtime.last_clock_checkpoint = frozen.now();
            let degrade = frozen.now() + Duration::from_secs(31) + Duration::from_nanos(1);
            advance(&clock, &frozen, &mut tick, 30 * SECOND);
            let now = frozen.now();
            let until = wait_after(runtime, now);
            assert!(runtime.clock_checkpoint.is_some(), "not submitted at 30 s");
            assert!(matches!(
                lane.try_recv(),
                Ok(ControlRequest::ClockCheckpoint { .. })
            ));
            assert!(
                !ticked_for_sessions(runtime, now),
                "the checkpoint is still a tick obligation"
            );
            assert!(
                matches!(until, Some(Some(until)) if until > now && until <= degrade),
                "{until:?}"
            );
            advance(&clock, &frozen, &mut tick, SECOND + 1);
            runtime.turn_at(frozen.now()).unwrap();
            assert!(runtime.checkpoint_degraded, "not degraded after 31 s");
            runtime.turn_at(frozen.now()).unwrap();
            assert_eq!(degraded_rows(directory), 1, "recorded once");
        });
    });
}

/// On the system clock, a waiter parked on the boot-time timer's own
/// `Wake`, which nothing else signals, with no earlier bound, is signalled
/// when a detached session's expiry comes, and not much later; with the
/// signal omitted after the timer's task read the expiration, it waits to
/// its bound, two seconds after the test sees that read. Either way the
/// next pass expires the session.
#[test]
fn a_parked_coordinator_is_signalled_at_a_session_expiry() {
    for silent in [false, true] {
        with_runtime(128, |runtime, _| {
            let isolated = crate::wake::Wake::new();
            runtime
                .session_deadlines
                .open_boot_timer_on(crate::net::reactor::Reactors::shared().unwrap(), &isolated);
            if silent {
                runtime.session_deadlines.silence_boot_timer();
            }
            let session = detached(runtime, b"boot-timer-threaded", 1);
            runtime.turn_at(Instant::now()).unwrap();
            let due = deadline_of(runtime, session);
            let logical = runtime.session_now().unwrap();
            let due_at = Instant::now() + Duration::from_nanos(due.saturating_sub(logical));
            let bound = if silent {
                // The timer's task reads the expiration on its own time; a
                // signal it sends then is kept for the waiter, which then
                // waits two seconds more for one.
                let patience = Instant::now() + PATIENCE;
                while runtime.session_deadlines.boot_timer_fired() == 0 {
                    assert!(
                        Instant::now() < patience,
                        "the timer's task did not read the expiration"
                    );
                    thread::sleep(Duration::from_millis(1));
                }
                due_at.max(Instant::now()) + Duration::from_secs(2)
            } else {
                due_at + PATIENCE
            };
            let woken = loop {
                if isolated.wait_until(Some(bound)) {
                    break Some(Instant::now());
                }
                if Instant::now() >= bound {
                    break None;
                }
            };
            if silent {
                assert_eq!(woken, None, "a silent timer signalled its waiter");
                assert_eq!(runtime.session_deadlines.boot_timer_fired(), 1);
            } else {
                let woken = woken.expect("no signal at the session's expiry");
                assert!(
                    runtime.session_now().unwrap() >= due,
                    "signalled before the expiry"
                );
                assert!(
                    woken < due_at + Duration::from_millis(500),
                    "signalled {:?} after the expiry",
                    woken.saturating_duration_since(due_at)
                );
            }
            runtime.turn_at(Instant::now()).unwrap();
            assert!(queued(runtime, session));
        });
    }
}

/// In the single-owner mode, the owner parked in its poll with no other
/// event is woken by the boot-time timer at a session's expiry: the timer
/// is a task of its own loop.
#[test]
fn a_boot_timer_wakes_the_single_owner_poll() {
    with_runtime(128, |runtime, _| {
        let inline = crate::net::reactor::Reactors::inline_for_test();
        let wake = runtime.wake.clone();
        runtime
            .session_deadlines
            .open_boot_timer_on(&inline.0, &wake);
        // The registration is taken by the owner's first pass.
        inline.pass(Duration::ZERO);
        let session = detached(runtime, b"boot-timer-inline", 1);
        runtime.turn_at(Instant::now()).unwrap();
        let left = runtime
            .session_deadlines
            .boot_timer_left()
            .flatten()
            .expect("an armed timer");
        assert!(left <= Duration::from_secs(1), "{left:?}");
        let started = Instant::now();
        let bound = Duration::from_secs(10);
        while runtime.session_deadlines.boot_timer_fired() == 0 && started.elapsed() < bound {
            inline.pass(bound);
        }
        let waited = started.elapsed();
        assert_eq!(runtime.session_deadlines.boot_timer_fired(), 1);
        assert!(
            waited < left + Duration::from_millis(500),
            "the poll ended {waited:?} after it began, the timer was due in {left:?}"
        );
        drop(inline);
        runtime.turn_at(Instant::now()).unwrap();
        assert!(queued(runtime, session));
    });
}

/// On the system clock, the boot-time timer is armed at the earliest
/// deadline, disarmed when the last detached session resumes, and armed
/// again when another one detaches.
#[test]
fn the_boot_timer_is_disarmed_and_armed_again() {
    with_runtime(128, |runtime, _| {
        assert_eq!(runtime.session_deadlines.boot_timer_left(), None);
        let (generation, mut socket) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            expiry: SessionExpiry::After(3600),
            ..connect_packet(b"boot-timer-resumed")
        };
        runtime.connect(generation, connect.clone()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut socket).0, 0x20);
        let session = runtime.peers[&generation].session.unwrap();
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| r.expiry_timers.contains_key(&session));
        runtime.turn_at(Instant::now()).unwrap();
        let left = runtime.session_deadlines.boot_timer_left().flatten();
        assert!(
            left.is_some_and(|left| left > Duration::from_secs(3590)),
            "{left:?}"
        );
        // The session resumes: no deadline is held.
        let (generation, mut socket) = peer(runtime);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut socket).0, 0x20);
        assert!(runtime.expiry_timers.is_empty());
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(runtime.session_deadlines.earliest(), None);
        assert_eq!(runtime.session_deadlines.boot_timer_left(), Some(None));
        let now = Instant::now();
        assert_eq!(runtime.session_wait_until(now), None);
        detached(runtime, b"boot-timer-again", 60);
        runtime.turn_at(Instant::now()).unwrap();
        let left = runtime.session_deadlines.boot_timer_left().flatten();
        assert!(
            left.is_some_and(
                |left| left > Duration::from_secs(50) && left <= Duration::from_secs(60)
            ),
            "{left:?}"
        );
    });
}

/// The timer is chosen by what the clock reads: a clock of
/// `CLOCK_BOOTTIME` whose origin is not recognized across runs still gets
/// one; an injected clock touches no host timer, and its projection alone
/// bounds the wait, without the tick.
#[test]
fn the_boot_timer_follows_the_clock_not_its_origin() {
    let clock = crate::session_time::SystemClock::unrecognized_for_test();
    assert!(!clock.origin_is_recognized());
    let reading = clock.read().unwrap();
    let anchor = SessionClockAnchor {
        reading,
        logical: 0,
    };
    let mut timers = BTreeMap::new();
    let detached = SessionDetachment {
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            OperationSeq::new(1),
        ),
        deadline: Some(60 * SECOND),
    };
    timers.insert(
        SessionId::new(7),
        ExpiryTimer {
            guard: SessionGuard {
                session: SessionId::new(7),
                opened_by: None,
            },
            detached,
            queued: false,
        },
    );
    let wake = crate::wake::Wake::new();
    let mut deadlines = SessionDeadlines::restored(&timers);
    deadlines.settle(&clock, anchor, &wake);
    let left = deadlines.boot_timer_left().flatten();
    assert!(
        left.is_some_and(|left| left > Duration::from_secs(50) && left <= Duration::from_secs(60)),
        "{left:?}"
    );
    assert!(!deadlines.needs_tick(&clock));

    let injected = FakeClock::new(reading);
    let mut deadlines = SessionDeadlines::restored(&timers);
    deadlines.settle(&injected, anchor, &wake);
    assert_eq!(
        deadlines.boot_timer_left(),
        None,
        "a host timer for an injected clock"
    );
    assert!(!deadlines.needs_tick(&injected));
}

/// What the next readings of a `FlakyBootClock` give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flake {
    Host,
    Fails,
    Foreign,
}

/// The host's `CLOCK_BOOTTIME`, whose readings a test makes fail or
/// report another domain.
struct FlakyBootClock {
    host: crate::session_time::SystemClock,
    flake: std::sync::Mutex<Flake>,
}

impl FlakyBootClock {
    fn new() -> Self {
        Self {
            host: crate::session_time::SystemClock::unrecognized_for_test(),
            flake: std::sync::Mutex::new(Flake::Host),
        }
    }

    fn set(&self, flake: Flake) {
        *self.flake.lock().unwrap() = flake;
    }
}

impl crate::session_time::SessionClock for FlakyBootClock {
    fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
        let reading = self.host.read()?;
        match *self.flake.lock().unwrap() {
            Flake::Host => Ok(reading),
            Flake::Fails => Err(crate::session_time::TimeError::InvalidReading),
            Flake::Foreign => Ok(SessionClockReading {
                domain: [0xf0; 32],
                ..reading
            }),
        }
    }

    fn reads_boottime(&self) -> bool {
        true
    }
}

/// The expiry timer of a detached `session` due at the logical instant
/// `due`.
fn finite_timer(session: u64, due: u64) -> ExpiryTimer {
    ExpiryTimer {
        guard: SessionGuard {
            session: SessionId::new(session),
            opened_by: None,
        },
        detached: SessionDetachment {
            operation: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(0),
                OperationSeq::new(session),
            ),
            deadline: Some(due),
        },
        queued: false,
    }
}

/// An earlier deadline held while the clock cannot be read, then while it
/// reads another domain: the boot-time timer cannot be armed at it, so it
/// keeps its earlier arm (never disarmed while a deadline is owed) and the
/// deadline waits on the tick, until a pass arms it.
#[test]
fn a_boot_timer_not_armed_at_the_earliest_deadline_leaves_it_to_the_tick() {
    let clock = FlakyBootClock::new();
    let anchor = SessionClockAnchor {
        reading: clock.read().unwrap(),
        logical: 0,
    };
    let mut timers = BTreeMap::new();
    timers.insert(SessionId::new(7), finite_timer(7, 600 * SECOND));
    let wake = crate::wake::Wake::new();
    let mut deadlines = SessionDeadlines::restored(&timers);
    deadlines.settle(&clock, anchor, &wake);
    let left = deadlines.boot_timer_left().flatten();
    assert!(
        left.is_some_and(|left| left > Duration::from_secs(590)),
        "{left:?}"
    );
    assert!(!deadlines.needs_tick(&clock));
    for (session, due, flake) in [(8, 300, Flake::Fails), (9, 100, Flake::Foreign)] {
        let due = due * SECOND;
        timers.insert(SessionId::new(session), finite_timer(session, due));
        deadlines.arm(SessionId::new(session), due, &timers);
        clock.set(flake);
        deadlines.settle(&clock, anchor, &wake);
        assert!(
            deadlines.needs_tick(&clock),
            "{flake:?}: a timer not armed at the earliest deadline suppresses the tick"
        );
        assert!(
            deadlines.boot_timer_left().flatten().is_some(),
            "{flake:?}: the timer was disarmed while a deadline is owed"
        );
        clock.set(Flake::Host);
        deadlines.settle(&clock, anchor, &wake);
        assert!(!deadlines.needs_tick(&clock), "{flake:?}: not armed again");
        let left = deadlines.boot_timer_left().flatten();
        assert!(
            left.is_some_and(|left| left <= Duration::from_nanos(due)
                && left > Duration::from_nanos(due) - Duration::from_secs(10)),
            "{flake:?}: armed {left:?} for a deadline in {:?}",
            Duration::from_nanos(due)
        );
    }
}

/// Deadlines recovered at start-up and already passed, some before the
/// anchor the recovery committed: the boot-time target is the reading
/// itself, not an underflow, and the first passes queue them
/// `SESSION_EXPIRY_PER_TURN` at a time, with no wait between them.
#[test]
fn overdue_deadlines_recovered_at_start_up_are_queued_at_once() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let sessions: Vec<SessionId> = (0..SESSION_EXPIRY_PER_TURN + 2)
            .map(|n| detached(runtime, format!("recovered-{n}").as_bytes(), 1))
            .collect();
        let latest = sessions
            .iter()
            .map(|s| deadline_of(runtime, *s))
            .max()
            .unwrap();
        // A restart: the anchor committed later logical progress than
        // every deadline, at a later reading.
        let now_tick = START + 50 * SECOND;
        clock.set(reading(now_tick));
        runtime.clock_anchor = SessionClockAnchor {
            reading: reading(now_tick),
            logical: latest + 10 * SECOND,
        };
        runtime.session_deadlines = SessionDeadlines::restored(&runtime.expiry_timers);
        assert_eq!(
            session_deadlines_target(runtime, deadline_of(runtime, sessions[0])),
            Some(now_tick),
            "a deadline before the anchor is due at the reading"
        );
        let now = crate::mono::now();
        assert_eq!(runtime.session_wait_until(now), Some(now));
        // The expiry step of the first passes.
        runtime.expire_sessions().unwrap();
        assert_eq!(
            sessions.iter().filter(|s| queued(runtime, **s)).count(),
            SESSION_EXPIRY_PER_TURN
        );
        assert_eq!(
            runtime.after_pass(true, true, now),
            PassEnd::Again(Runnable::ScanLeft)
        );
        runtime.expire_sessions().unwrap();
        assert!(sessions.iter().all(|s| queued(runtime, *s)));
        runtime.lifecycle.cancel_all_expiries();
    });
}

fn session_deadlines_target(runtime: &Runtime<'_>, due: u64) -> Option<u64> {
    crate::runtime::session_deadlines::boot_target(
        due,
        runtime.clock_anchor,
        runtime.clock.read().unwrap(),
    )
}

/// A simulated suspend: the session clock jumps 40 s while the
/// coordinator's clock does not move. The wait projected on the
/// coordinator's clock has not ended, but the boot-time target is past,
/// so the timer fires; the first pass after the resume expires the
/// session.
#[test]
fn a_session_due_during_a_suspend_expires_on_the_first_pass_after() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipEmptySweeps::on());
        let session = detached(runtime, b"suspended", 10);
        let frozen = crate::mono::Frozen::at(Instant::now());
        let now = frozen.now();
        let until = wait_after(runtime, now);
        let logical = runtime.session_now().unwrap();
        let due = deadline_of(runtime, session);
        ends_at(
            runtime,
            now,
            until,
            now + Duration::from_nanos(due - logical),
        );
        let target = session_deadlines_target(runtime, due).unwrap();
        // Suspended for 40 s: only the session clock moved.
        clock.set(reading(START + 40 * SECOND));
        assert!(target <= START + 40 * SECOND, "the timer would not fire");
        assert_eq!(frozen.now(), now);
        assert!(!queued(runtime, session));
        runtime.turn_at(frozen.now()).unwrap();
        assert!(queued(runtime, session), "not expired on the first pass");
    });
}

/// Runs `check` and returns the message it panicked with, if any.
fn panic_of(check: impl FnOnce()) -> Option<String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(check))
        .err()
        .map(|payload| {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        })
}

fn plant(defect: crate::runtime::session_deadlines::Planted) {
    crate::runtime::session_deadlines::PLANTED.with(|p| p.set(defect));
}

/// The oracle rejects a finite deadline the index misses: with a
/// detached session's deadline never held, the wait after a pass fails.
#[test]
fn the_oracle_rejects_a_missing_session_deadline() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        plant(crate::runtime::session_deadlines::Planted::NoArm);
        let session = detached(runtime, b"oracle-missing", 5);
        let now = crate::mono::now();
        runtime.turn_at(now).unwrap();
        let message = panic_of(|| {
            runtime.after_pass(true, true, now);
        });
        plant(crate::runtime::session_deadlines::Planted::None);
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("owes a deadline")),
            "the missing expiry passed the oracle: {message:?}"
        );
        // Held, the same state passes.
        let due = deadline_of(runtime, session);
        runtime
            .session_deadlines
            .arm(session, due, &runtime.expiry_timers);
        runtime.after_pass(true, true, now);
    });
}

/// The oracle rejects a missing expiry once it is overdue, whatever else
/// bounds the wait: with the session's deadline never held and passed,
/// neither a wait for a checkpoint due in 25 s nor, the checkpoint
/// degraded and its submission refused, a wait with no instant passes;
/// held, the same state waits zero and passes.
#[test]
fn the_oracle_rejects_a_missing_overdue_session_deadline() {
    for refused in [false, true] {
        let clock = Arc::new(FakeClock::new(reading(START)));
        with_runtime_clock(128, clock.clone(), |runtime, _| {
            let _skips = SkipEmptySweeps::on();
            plant(crate::runtime::session_deadlines::Planted::NoArm);
            let session = detached(runtime, b"oracle-overdue", 5);
            let check = |runtime: &mut Runtime<'_>| {
                let frozen = crate::mono::Frozen::at(Instant::now());
                let mut tick = START;
                advance(&clock, &frozen, &mut tick, 6 * SECOND);
                let now = frozen.now();
                let age = if refused { 40 } else { 5 };
                runtime.last_clock_checkpoint = now - Duration::from_secs(age);
                runtime.turn_at(now).unwrap();
                assert!(!queued(runtime, session));
                if refused {
                    assert!(runtime.checkpoint_degraded && runtime.clock_checkpoint.is_none());
                    assert_eq!(runtime.session_wait_until(now), None);
                } else {
                    assert_eq!(
                        runtime.session_wait_until(now),
                        Some(now + Duration::from_secs(25))
                    );
                }
                let message = panic_of(|| {
                    runtime.after_pass(true, true, now);
                });
                plant(crate::runtime::session_deadlines::Planted::None);
                assert!(
                    message.as_deref().is_some_and(|m| m.contains("is overdue")),
                    "refused {refused}: the overdue missing expiry passed the oracle: {message:?}"
                );
                let due = deadline_of(runtime, session);
                runtime
                    .session_deadlines
                    .arm(session, due, &runtime.expiry_timers);
                assert_eq!(runtime.session_wait_until(now), Some(now));
                runtime.after_pass(true, true, now);
            };
            if refused {
                with_held_control_lane(runtime, 1, |runtime, _| {
                    runtime
                        .writer
                        .try_send_control(ControlRequest::Barrier)
                        .unwrap();
                    check(runtime);
                });
            } else {
                check(runtime);
            }
        });
    }
}

/// The oracle rejects a zero wait in a genuinely idle broker: the entry
/// of a session that resumed, kept although no longer live, would make
/// the wait after a pass past its deadline zero, with nothing due.
#[test]
fn the_oracle_rejects_a_zero_wait_with_no_session_due() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let session = detached(runtime, b"oracle-stale", 1);
        let due = deadline_of(runtime, session);
        plant(crate::runtime::session_deadlines::Planted::NoPrune);
        runtime.forget_expiry(session);
        clock.set(reading(START + 2 * SECOND));
        let now = crate::mono::now();
        runtime.turn_at(now).unwrap();
        let message = panic_of(|| {
            runtime.after_pass(true, true, now);
        });
        plant(crate::runtime::session_deadlines::Planted::None);
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("would wait zero")),
            "a dead entry past passed the oracle: {message:?}"
        );
        assert!(
            runtime
                .session_deadlines
                .entries()
                .any(|(at, s)| at == due && s == session)
        );
        // Pruned, the entry is dropped and the same state passes.
        runtime.session_deadlines.prune(&runtime.expiry_timers);
        runtime.after_pass(true, true, now);
        assert_eq!(runtime.session_deadlines.earliest(), None);
    });
}

/// A checkpoint the durable store refuses does not end the run: it is
/// submitted again after its pause, reported late once, and its attempts
/// leave no record of their own. The store may hold
/// an anchor the coordinator never read, of a commit whose call failed: it
/// is the answer to the next submission, taken as such, and the one after
/// moves the clock on from it.
#[test]
fn a_checkpoint_the_durable_store_refuses_is_submitted_again() {
    use super::settled_wait::{START as STARTED, with_settling_store_in};
    with_settling_store_in(
        Limits::BOUNDED,
        crate::writer::StorageMode::Durable,
        128,
        |runtime, clock, directory| {
            detached(runtime, b"checkpoint-durable", 3600);
            let frozen = crate::mono::Frozen::at(Instant::now());
            let mut now = STARTED;
            runtime.last_clock_checkpoint = frozen.now();
            let started = runtime.clock_anchor;
            // The anchors the coordinator held after `count` passes, each
            // `every` nanoseconds after the one before.
            let mut passes = |runtime: &mut Runtime<'_>, count: usize, every: u64| {
                (0..count)
                    .map(|_| {
                        now.tick += every;
                        clock.set(now);
                        frozen.advance(Duration::from_nanos(every));
                        runtime
                            .turn_at(frozen.now())
                            .expect("the run goes on after a refused checkpoint");
                        runtime.clock_anchor
                    })
                    .collect::<Vec<_>>()
            };
            runtime.writer.direct_mut().refuse_writes(true);
            let mut refused = passes(runtime, 1, 30 * SECOND);
            let inventories = rows(directory, "expiry_inventory");
            refused.extend(passes(runtime, 40, SECOND / 20));
            assert!(refused.iter().all(|anchor| *anchor == started));
            assert!(runtime.checkpoint_degraded);
            assert_eq!(degraded_rows(directory), 1);
            assert_eq!(rows(directory, "expiry_inventory"), inventories);

            runtime.writer.direct_mut().refuse_writes(false);
            let unread = SessionClockReading {
                tick: started.reading.tick + SECOND,
                ..started.reading
            };
            runtime
                .writer
                .try_send_control(ControlRequest::ClockCheckpoint {
                    expected: started,
                    reading: unread,
                })
                .unwrap();
            let Ok(ControlResponse::ClockCheckpoint {
                result: Ok(written),
                ..
            }) = runtime.writer.try_recv_control()
            else {
                panic!("the anchor is written");
            };
            assert_eq!(written.reading, unread);
            let anchors = passes(runtime, 10, SECOND / 20);
            assert!(
                anchors.contains(&written),
                "the anchor held is not taken as the answer"
            );
            let last = anchors.last().unwrap();
            assert!(last.reading.tick > written.reading.tick + 30 * SECOND);
            assert_eq!(
                last.logical - started.logical,
                last.reading.tick - started.reading.tick
            );
            assert!(!runtime.checkpoint_degraded);
        },
    );
}
