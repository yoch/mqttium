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
/// request competes with the checkpoint for the control lane.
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
            && r.closing_inputs.is_empty()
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

/// Two detached sessions expire each at its own instant, the earlier
/// first, and the wait after each pass ends at the next one: not at the
/// tick, not later.
#[test]
fn two_detached_sessions_expire_in_order_at_their_instants() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _uncapped = Uncapped::on();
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
        assert_eq!(
            until,
            Some(Some(now + Duration::from_nanos(early_at - logical))),
            "the wait does not end at the earlier expiry"
        );
        advance(&clock, &frozen, &mut tick, early_at - logical - 1);
        runtime.turn_at(frozen.now()).unwrap();
        assert!(!queued(runtime, early), "expired one nanosecond early");
        advance(&clock, &frozen, &mut tick, 1);
        let now = frozen.now();
        let until = wait_after(runtime, now);
        assert!(queued(runtime, early), "not expired at its instant");
        assert!(!queued(runtime, late), "the later session expired early");
        assert_eq!(
            until,
            Some(Some(now + Duration::from_nanos(late_at - early_at))),
            "the wait does not end at the later expiry"
        );
        advance(&clock, &frozen, &mut tick, late_at - early_at);
        runtime.turn_at(frozen.now()).unwrap();
        assert!(queued(runtime, late), "not expired at its instant");
    });
}

/// Five sessions due at once: four are queued by a pass, the fifth by the
/// pass that follows at once, with no wait between them.
#[test]
fn five_simultaneous_expiries_take_two_passes_without_a_wait() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _uncapped = Uncapped::on();
        let sessions: Vec<SessionId> = (0..5)
            .map(|n| detached(runtime, format!("simultaneous-{n}").as_bytes(), 1))
            .collect();
        clock.set(reading(START + SECOND));
        let now = crate::mono::now();
        runtime.turn_at(now).unwrap();
        let first = sessions.iter().filter(|s| queued(runtime, **s)).count();
        assert_eq!(first, SESSION_EXPIRY_PER_TURN, "a pass queues four");
        assert_eq!(
            runtime.after_pass(true, true, now),
            PassEnd::Again(Runnable::ScanLeft),
            "the fifth waits"
        );
        runtime.turn_at(now).unwrap();
        assert!(
            sessions.iter().all(|s| queued(runtime, *s)),
            "the next pass leaves the fifth"
        );
    });
}

/// Swaps the writer's control lane for one of `slots` places that the
/// test reads: the writer never sees what the coordinator sends.
fn held_control_lane(
    runtime: &mut Runtime<'_>,
    slots: usize,
) -> crate::wake::LaneReceiver<ControlRequest> {
    let requests = crate::wake::Wake::new();
    let (sender, receiver) =
        crate::wake::signalled_with_space(slots, &requests, &runtime.wake.clone());
    runtime.writer.threaded_mut().control_sender = sender;
    receiver
}

/// The `session_clock_degraded` rows of the event file.
fn degraded_rows(directory: &Path) -> usize {
    std::fs::read_to_string(directory.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter(|line| line.contains("\"session_clock_degraded\""))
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
        let lane = held_control_lane(runtime, 1);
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
        assert!(matches!(
            lane.try_recv(),
            Ok(ControlRequest::Barrier)
        ));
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
        let lane = held_control_lane(runtime, 4);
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
}

/// On the system clock, a coordinator parked with no earlier bound is
/// signalled when a detached session's expiry comes, and not much later.
#[test]
fn a_parked_coordinator_is_signalled_at_a_session_expiry() {
    with_runtime(128, |runtime, _| {
        let session = detached(runtime, b"boot-timer-threaded", 1);
        runtime.turn_at(Instant::now()).unwrap();
        let due = deadline_of(runtime, session);
        let logical = runtime.session_now().unwrap();
        let due_at = Instant::now() + Duration::from_nanos(due.saturating_sub(logical));
        let bound = Instant::now() + Duration::from_secs(10);
        let woken = loop {
            let signalled = runtime.wake.wait_until(Some(bound));
            if Instant::now() >= bound {
                break None;
            }
            if signalled && runtime.session_now().unwrap() >= due {
                break Some(Instant::now());
            }
        };
        let woken = woken.expect("no signal at the session's expiry");
        assert!(
            woken < due_at + Duration::from_millis(500),
            "signalled {:?} after the expiry",
            woken.saturating_duration_since(due_at)
        );
        runtime.turn_at(Instant::now()).unwrap();
        assert!(queued(runtime, session));
    });
}
