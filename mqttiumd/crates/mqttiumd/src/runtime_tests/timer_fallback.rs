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
            && r.closing_facts() == 0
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
/// a signal ends), whether the fallback's re-check bounded it, whether it
/// ran to that bound with no signal ending it, and when it ended.
#[derive(Clone, Copy, Debug)]
struct Wait {
    bound: Option<Duration>,
    rechecked: bool,
    timed_out: bool,
    ended: Instant,
}

/// The wait implementation of a serving mode: the threaded loop's on the
/// coordinator's `Wake` (`start::served_wait`), or the single-owner
/// loop's poll of its own reactor (`start::owner_poll`), which runs the
/// boot-time timer's task.
enum Mode {
    Threaded,
    Owner(crate::net::reactor::InlinePool),
}

impl Mode {
    /// Waits until `until` at the latest; whether a signal or an event
    /// ended the wait before it.
    fn wait(&self, runtime: &Runtime<'_>, until: Instant) -> bool {
        match self {
            Self::Threaded => runtime.wake.wait_until(Some(until)),
            Self::Owner(pool) => {
                let _ = crate::wake::take_owner_signal();
                pool.pass(until.saturating_duration_since(Instant::now()));
                crate::wake::take_owner_signal() || Instant::now() < until
            }
        }
    }
}

/// Serves the coordinator as the loop of `mode` does, a pass then the wait
/// it decides, until `done` or for `bound`; returns whether `done` held,
/// when, and each wait decided.
fn serve(
    runtime: &mut Runtime<'_>,
    mode: &Mode,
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
            // The single-owner loop bounds its parked poll by its own
            // reading of the clock (`start::owner_wait`), not by
            // `after_pass`'s; its bound is measured from a reading taken
            // after that one.
            let (until, read) = match mode {
                Mode::Threaded => (until, now),
                Mode::Owner(_) => (
                    super::super::start::owner_wait(runtime, false, false),
                    Instant::now(),
                ),
            };
            let rechecked = !runtime.tick_obligations(read).is_empty();
            let bounded = until.map_or(end, |until| until.min(end));
            let signalled = mode.wait(runtime, bounded);
            waits.push(Wait {
                bound: until.map(|until| until.saturating_duration_since(read)),
                rechecked,
                timed_out: !signalled && until.is_some_and(|until| until <= end),
                ended: Instant::now(),
            });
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
    for owner in [false, true] {
        a_suspend_in_the_fallback_is_served_in(state, expected, owner);
    }
}

/// `a_suspend_in_the_fallback_is_served` in the threaded mode or, if
/// `owner`, in the single-owner mode, whose poll runs the timer's task.
/// The re-check must run out with no signal at least once before the
/// suspend, and the expiry come only after it.
fn a_suspend_in_the_fallback_is_served_in(state: State, expected: Fallback, owner: bool) {
    let clock = Arc::new(SuspendClock::new());
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let _untick = Untick::on(match state {
            State::NotCreated => Planted::OpenFails,
            State::ArmFails => Planted::ArmFails,
            State::NotArmed => Planted::Unconverted,
            State::TaskEnded => Planted::None,
        });
        let mode = if owner {
            let pool = crate::net::reactor::Reactors::inline_for_test();
            let wake = runtime.wake.clone();
            if !matches!(state, State::NotCreated) {
                runtime.session_deadlines.open_boot_timer_on(&pool.0, &wake);
                // The registration is taken by the owner's first pass.
                pool.pass(Duration::ZERO);
            }
            Mode::Owner(pool)
        } else {
            Mode::Threaded
        };
        let session = detached(runtime, b"fallback", 600);
        runtime.turn_at(Instant::now()).unwrap();
        if let State::TaskEnded = state {
            assert_eq!(runtime.session_deadlines.fallback(&*clock), None);
            runtime.session_deadlines.end_boot_timer_task();
            // The task's end signals the coordinator: its next pass gives
            // the timer up and journals the fallback.
            let (entered, _) = serve(runtime, &mode, Duration::from_secs(5), |_| {
                !fallback_records(directory).is_empty()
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
        // The coordinator serves until one of its re-checks has run out
        // with no signal, then the host is suspended: a re-check that ran
        // out precedes the suspend, however slow the machine.
        let mut before = Vec::new();
        let watchdog = Instant::now() + PATIENCE;
        while !before
            .iter()
            .any(|wait: &Wait| wait.rechecked && wait.timed_out)
        {
            assert!(
                Instant::now() < watchdog,
                "{state:?}, owner {owner}: no re-check ran out: {before:?}"
            );
            let (expired, waits) = serve(runtime, &mode, TIMER_FALLBACK_RECHECK * 2, |runtime| {
                queued(runtime, session)
            });
            assert!(expired.is_none(), "{state:?}: expired before the suspend");
            before.extend(waits);
        }
        // Read before the jump is published: a service seen after this
        // instant cannot precede the suspend.
        let resumed = Instant::now();
        clock.suspend(601 * SECOND);
        let (served, after) = serve(runtime, &mode, PATIENCE, |runtime| queued(runtime, session));
        let served = served.unwrap_or_else(|| panic!("{state:?}: not expired; waits {after:?}"));
        assert!(served >= resumed, "{state:?}: expired before the suspend");
        // Soon after the resume: at the first re-check that runs out after
        // it, not at a later one (each wait is bounded by the re-check, as
        // asserted below).
        let timed_out_after = after.iter().filter(|wait| wait.timed_out).count();
        assert!(
            timed_out_after <= 1,
            "{state:?}, owner {owner}: expired after {timed_out_after} re-checks ran out since the resume: {after:?}"
        );
        let waits: Vec<Wait> = before.into_iter().chain(after).collect();
        assert!(
            waits.iter().all(|wait| wait.rechecked
                && wait
                    .bound
                    .is_some_and(|bound| bound <= TIMER_FALLBACK_RECHECK)),
            "{state:?}, owner {owner}: a wait not bounded by the re-check: {waits:?}"
        );
        runtime.lifecycle.cancel_all_expiries();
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
        let (_, waits) = serve(runtime, &Mode::Threaded, Duration::from_millis(300), |_| {
            false
        });
        // The first waits may end at a maintenance owed after the steps
        // that detached the session; none is a re-check, and the last one
        // ends at a signal or far away.
        assert!(
            waits.iter().all(|wait| !wait.rechecked),
            "a re-check with a live timer armed: {waits:?}"
        );
        assert!(
            waits.last().is_some_and(|wait| wait
                .bound
                .is_none_or(|bound| bound > Duration::from_secs(1))),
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

/// The re-check is the longest a wait in the fallback lasts: a nearer
/// instant owed (here the counters' summary, 5 ms away) ends it first.
#[test]
fn a_nearer_instant_shortens_the_re_check() {
    let clock = Arc::new(SuspendClock::new());
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _untick = Untick::on(Planted::OpenFails);
        detached(runtime, b"nearer", 600);
        runtime.counters_due.set(None);
        // Passes until what the detach left owed is done: the re-check
        // alone bounds the wait.
        let deadline = Instant::now() + Duration::from_secs(5);
        let now = loop {
            let now = Instant::now();
            assert!(now < deadline, "the re-check never bounds the wait alone");
            runtime.turn_at(now).unwrap();
            runtime.counters_due.set(None);
            if runtime.wait_until(now) == Some(now + TIMER_FALLBACK_RECHECK) {
                break now;
            }
            thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(
            runtime.session_deadlines.fallback(&*clock),
            Some(Fallback::Unavailable)
        );
        runtime
            .counters_due
            .set(Some(now + Duration::from_millis(5)));
        assert_eq!(
            runtime.wait_until(now),
            Some(now + Duration::from_millis(5)),
            "a nearer instant does not shorten the re-check"
        );
    });
}

/// With a live boot-time timer armed at a detached session's expiry and
/// no fallback, the coordinator's pass decides a wait for a signal or the
/// projected expiry, not a re-check; the timer fires at the expiry and
/// signals the coordinator's `Wake`, and the pass after the signal serves
/// the expiry.
///
/// Two real-time races are taken out by hand-shakes. The session is
/// detached for an hour, and its expiry then brought to one second after
/// the set-up ended: a set-up whose durable commits a busy machine slows
/// past a short expiry would find it already due, and no timer is armed
/// for a deadline served at once. And the coordinator's own wait is bounded
/// by the expiry projected onto its clock, the instant the timer is armed
/// at, so which of the two ends a served wait is the scheduler's choice (a
/// pass that serves the expiry first disarms the timer, which then never
/// fires): after the pass that arms it, the case waits on the `Wake` for
/// the fire alone, then runs the pass after it.
#[test]
fn a_healthy_timer_fires_and_wakes_the_coordinator() {
    with_runtime(128, |runtime, _| {
        let _untick = Untick::on(Planted::None);
        let session = detached(runtime, b"healthy-fire", 3600);
        let due = runtime.session_now().unwrap() + SECOND;
        runtime
            .expiry_timers
            .get_mut(&session)
            .unwrap()
            .detached
            .deadline = Some(due);
        runtime
            .session_deadlines
            .arm(session, due, &runtime.expiry_timers);
        let fired = |runtime: &Runtime<'_>| runtime.session_deadlines.boot_timer_fired() >= 1;
        // The passes the coordinator runs until it decides a wait.
        let projected = Instant::now() + Duration::from_secs(1);
        let (now, until) = loop {
            let now = Instant::now();
            assert!(now < projected, "no wait decided before the expiry");
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            if let Some(until) = runtime.after_pass(idle, true, now).wait_until() {
                break (now, until);
            }
        };
        assert_eq!(runtime.session_deadlines.fallback(&*runtime.clock), None);
        assert!(
            runtime.tick_obligations(now).is_empty(),
            "the wait is a re-check: {:?}",
            runtime.tick_obligations(now)
        );
        assert!(
            until.is_none_or(|until| until <= projected),
            "the wait ends after the projected expiry: {until:?}"
        );
        assert!(!queued(runtime, session), "served before its expiry");
        let left = runtime.session_deadlines.boot_timer_left().flatten();
        assert!(
            left.is_some_and(|left| left <= Duration::from_secs(1)),
            "the timer is not armed at the expiry: {left:?}"
        );
        let guard = Instant::now() + PATIENCE;
        let signalled = loop {
            let signal = runtime.wake.wait_until(Some(guard));
            if fired(runtime) {
                // The fire is counted before its signal: one counted
                // after a wait that ended without it is still to come.
                break signal || runtime.wake.wait_until(Some(guard));
            }
            assert!(Instant::now() < guard, "the timer did not fire");
        };
        assert!(signalled, "the fire did not signal the coordinator");
        runtime.turn_at(Instant::now()).unwrap();
        assert!(
            queued(runtime, session),
            "the pass after the fire left the expiry"
        );
        assert_eq!(runtime.session_deadlines.fallback(&*runtime.clock), None);
        runtime.lifecycle.cancel_all_expiries();
    });
}
