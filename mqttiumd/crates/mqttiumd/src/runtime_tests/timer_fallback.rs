//! The boot-time timer's fallback: while a session deadline owed on
//! `CLOCK_BOOTTIME` has no live timer armed at it, the coordinator's wait
//! is bounded by a re-check interval, so that a deadline a suspend brought
//! forward is still served; with a live timer armed, no wait is bounded
//! for it. Each case runs without the 20 ms tick (`UNCAPPED_IDLE`), the
//! coordinator served as its threaded loop is, with actual waits on its
//! `Wake`, and a session clock whose suspend the test simulates.
use super::*;
use crate::runtime::session_deadlines::{Fallback, PLANTED, Planted};
use std::sync::atomic::AtomicU64;

const SECOND: u64 = 1_000_000_000;

/// The host's `CLOCK_BOOTTIME`, ahead of it by the time a test says the
/// host was suspended: the coordinator's monotonic clock does not see it.
struct SuspendClock {
    host: crate::session_time::SystemClock,
    suspended: AtomicU64,
}

impl SuspendClock {
    fn new() -> Self {
        Self {
            host: crate::session_time::SystemClock::unrecognized_for_test(),
            suspended: AtomicU64::new(0),
        }
    }

    fn suspend(&self, nanoseconds: u64) {
        self.suspended.fetch_add(nanoseconds, Ordering::SeqCst);
    }
}

impl SessionClock for SuspendClock {
    fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
        let reading = self.host.read()?;
        Ok(SessionClockReading {
            tick: reading.tick + self.suspended.load(Ordering::SeqCst),
            ..reading
        })
    }

    fn fixed_domain(&self) -> Option<[u8; 32]> {
        self.host.fixed_domain()
    }

    fn reads_boottime(&self) -> bool {
        true
    }
}

/// The 20 ms tick removed and the message-expiry sweeps skipped while the
/// store holds no expiring message, for this thread until dropped; and the
/// planted defect of the session deadlines.
struct Untick {
    uncapped: bool,
    skips: bool,
}

impl Untick {
    fn on(defect: Planted) -> Self {
        PLANTED.with(|planted| planted.set(defect));
        Self {
            uncapped: UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true)),
            skips: SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)),
        }
    }
}

impl Drop for Untick {
    fn drop(&mut self) {
        PLANTED.with(|planted| planted.set(Planted::None));
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(self.uncapped));
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.skips));
    }
}

/// A detached session of `client` whose expiry is `seconds` away, its
/// connection closed.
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

/// Whether the expiry of `session` was queued.
fn queued(runtime: &Runtime<'_>, session: SessionId) -> bool {
    runtime
        .expiry_timers
        .get(&session)
        .is_none_or(|timer| timer.queued)
}

/// A wait the coordinator decided: its time bound (`None` for a wait only
/// a signal ends), and whether the fallback's re-check bounded it.
type Wait = (Option<Duration>, bool);

/// Serves the coordinator as its threaded loop does, a pass then the wait
/// it decides on its `Wake`, until `done` or for `bound`; returns whether
/// `done` held, when, and each wait decided.
fn serve(
    runtime: &mut Runtime<'_>,
    bound: Duration,
    done: impl Fn(&Runtime<'_>) -> bool,
) -> (Option<Instant>, Vec<Wait>) {
    let end = Instant::now() + bound;
    let mut waits = Vec::new();
    loop {
        if done(runtime) {
            return (Some(Instant::now()), waits);
        }
        let now = Instant::now();
        if now >= end {
            return (None, waits);
        }
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        if let Some(until) = runtime.after_pass(idle, true, now).wait_until() {
            waits.push((
                until.map(|until| until.saturating_duration_since(now)),
                !runtime.tick_obligations(now).is_empty(),
            ));
            runtime
                .wake
                .wait_until(Some(until.map_or(end, |until| until.min(end))));
        }
    }
}

/// The `session_timer_fallback` records of the journal, as `(state, cause)`.
fn fallback_records(directory: &Path) -> Vec<(String, String)> {
    std::fs::read_to_string(directory.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|event| event["kind"] == "session_timer_fallback")
        .map(|event| {
            let details = &event["details"];
            (
                details["state"].as_str().unwrap_or_default().to_owned(),
                details["cause"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// How a case brings the boot-time timer to its state.
#[derive(Clone, Copy, Debug)]
enum State {
    /// The timer cannot be created.
    NotCreated,
    /// Its task ends after it was armed.
    TaskEnded,
    /// Its arm fails.
    ArmFails,
    /// The reading that converts the deadline fails: it is not armed at
    /// the earliest deadline.
    NotArmed,
}

/// In `state`, a session due in 600 s, the coordinator waiting, the host
/// suspended for 601 s: the coordinator is in the fallback, journalled
/// with its cause, and its next re-check expires the session soon after
/// the resume, with no tick.
fn a_suspend_in_the_fallback_is_served(state: State, expected: Fallback) {
    let clock = Arc::new(SuspendClock::new());
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let _untick = Untick::on(match state {
            State::NotCreated => Planted::OpenFails,
            State::ArmFails => Planted::ArmFails,
            State::NotArmed => Planted::Unconverted,
            State::TaskEnded => Planted::None,
        });
        let session = detached(runtime, b"fallback", 600);
        runtime.turn_at(Instant::now()).unwrap();
        if let State::TaskEnded = state {
            assert_eq!(runtime.session_deadlines.fallback(&*clock), None);
            runtime.session_deadlines.end_boot_timer_task();
            // The task's end signals the coordinator: its next pass sees it.
            let (entered, _) = serve(runtime, Duration::from_secs(5), |runtime| {
                runtime
                    .session_deadlines
                    .fallback(&*runtime.clock)
                    .is_some()
            });
            assert!(entered.is_some(), "the task's end was not seen");
        }
        assert_eq!(
            runtime.session_deadlines.fallback(&*clock),
            Some(expected),
            "{state:?}"
        );
        assert_eq!(
            fallback_records(directory),
            vec![("entered".to_owned(), expected.code().to_owned())],
            "{state:?}: the journal does not say the broker is in the fallback"
        );
        let suspender = {
            let clock = clock.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                clock.suspend(601 * SECOND);
                Instant::now()
            })
        };
        let (served, waits) = serve(runtime, Duration::from_secs(5), |runtime| {
            queued(runtime, session)
        });
        let resumed = suspender.join().unwrap();
        let served = served.unwrap_or_else(|| panic!("{state:?}: not expired; waits {waits:?}"));
        let late = served.saturating_duration_since(resumed);
        assert!(
            late < Duration::from_millis(500),
            "{state:?}: expired {late:?} after the resume"
        );
        assert!(
            waits.iter().all(|(wait, rechecked)| *rechecked
                && wait.is_some_and(|wait| wait <= Duration::from_millis(20))),
            "{state:?}: a wait not bounded by the re-check: {waits:?}"
        );
        runtime.expiry_inputs.clear();
    });
}

#[test]
fn a_timer_not_created_falls_back_and_serves_the_expiry() {
    a_suspend_in_the_fallback_is_served(State::NotCreated, Fallback::Unavailable);
}

#[test]
fn a_timer_whose_task_ended_falls_back_and_serves_the_expiry() {
    a_suspend_in_the_fallback_is_served(State::TaskEnded, Fallback::Ended);
}

#[test]
fn a_timer_whose_arm_failed_falls_back_and_serves_the_expiry() {
    a_suspend_in_the_fallback_is_served(State::ArmFails, Fallback::ArmFailed);
}

#[test]
fn a_timer_not_armed_at_the_earliest_falls_back_and_serves_the_expiry() {
    a_suspend_in_the_fallback_is_served(State::NotArmed, Fallback::Unarmed);
}

/// With a live boot-time timer armed at the earliest deadline, the same
/// coordinator makes no bounded wait for it: its waits end at a signal or
/// at the session's projected expiry, not at a re-check. Once the timer
/// is armed again after a reading that did not convert, the fallback is
/// left and journalled so.
#[test]
fn a_healthy_timer_makes_no_bounded_wait() {
    let clock = Arc::new(SuspendClock::new());
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let untick = Untick::on(Planted::None);
        detached(runtime, b"healthy", 600);
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(runtime.session_deadlines.fallback(&*clock), None);
        let (_, waits) = serve(runtime, Duration::from_millis(300), |_| false);
        // The first waits may end at a maintenance owed after the steps
        // that detached the session; none is a re-check, and the last one
        // ends at a signal or far away.
        assert!(
            waits.iter().all(|(_, rechecked)| !rechecked),
            "a re-check with a live timer armed: {waits:?}"
        );
        assert!(
            waits
                .last()
                .is_some_and(|(wait, _)| wait.is_none_or(|wait| wait > Duration::from_secs(1))),
            "a short wait with a live timer armed: {waits:?}"
        );
        assert!(fallback_records(directory).is_empty());
        PLANTED.with(|planted| planted.set(Planted::Unconverted));
        detached(runtime, b"healthy-earlier", 300);
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(
            runtime.session_deadlines.fallback(&*clock),
            Some(Fallback::Unarmed)
        );
        PLANTED.with(|planted| planted.set(Planted::None));
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(runtime.session_deadlines.fallback(&*clock), None);
        assert_eq!(
            fallback_records(directory),
            vec![
                ("entered".to_owned(), "not_armed".to_owned()),
                ("left".to_owned(), String::new()),
            ]
        );
        drop(untick);
    });
}
