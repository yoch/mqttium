//! The exits of the coordinator's loops after a pass or a step: each
//! branch of the decision, read through the value the code computes, and
//! what the loop then does.
//!
//! - The served loop's decision after a pass (`Runtime::pass_runnable`,
//!   `Runtime::end_pass`): progress made with work left, an input the pass
//!   did not reach, and nothing runnable. The first two are followed by
//!   another pass with no wait; the last waits, until the earliest owed
//!   instant or, with none, until a signal. The scan left over has its own
//!   test (`simultaneous_expiries_beyond_a_pass_take_two_passes_without_a_wait`).
//!
//! Each case clears the wake's pending flag before the decision, as if no
//! producer had signalled: a signal ends the wait at once on its own
//! (`Runtime::served_end`), which would hide the branch.
use super::peer_deadlines::Uncapped;
use super::scalar_waits::SkipsEmptySweeps;
use super::settled_wait::{quiesce, unmatched_publication, with_settling_runtime};
use super::*;
use mqttiumd_contract::ids::DeadlineToken;

/// A pass of the served loop at `now`; whether it made no progress.
fn pass(runtime: &mut Runtime<'_>, now: Instant) -> bool {
    let before = runtime.progress;
    runtime.turn_at(now).unwrap();
    let _ = runtime.wake.take();
    runtime.progress == before
}

/// A quiet pass at rest: it applies nothing and leaves nothing runnable.
/// The counters summary the set-up owes is written first, as at its
/// instant: nothing is owed after it.
#[track_caller]
fn at_rest(runtime: &mut Runtime<'_>) {
    if let Some(due) = runtime.counters_due {
        runtime.counters_at(due).unwrap();
    }
    let now = Instant::now();
    assert!(pass(runtime, now), "the pass at rest made progress");
    assert_eq!(runtime.pass_runnable(true, true), None, "not at rest");
}

/// Serves the passes, each ended by its own decision, until one leaves
/// nothing runnable and owes no instant: the scans the set-up left due
/// (the first message-expiry sweep, the Will discovery) are made first.
#[track_caller]
fn rest(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        at_rest_or_progress(runtime);
        let now = Instant::now();
        match runtime.end_pass(true, true, now) {
            PassEnd::WaitUntil(None) => break,
            end => {
                assert!(Instant::now() < deadline, "never at rest: {end:?}");
                if let Some(Some(until)) = end.wait_until() {
                    thread::sleep(until.saturating_duration_since(now).min(PATIENCE / 10));
                }
            }
        }
    }
    at_rest(runtime);
}

/// A pass, after the counters summary owed is written.
fn at_rest_or_progress(runtime: &mut Runtime<'_>) {
    if let Some(due) = runtime.counters_due {
        runtime.counters_at(due).unwrap();
    }
    let _ = pass(runtime, Instant::now());
}

/// `n` deadline tokens the owner issued and no longer owes: a deadline
/// input of one is stepped and ignored (a cancelled deadline's token).
/// The set-up's connection issued them.
fn stale_tokens(runtime: &Runtime<'_>, n: usize) -> Vec<DeadlineToken> {
    let tokens: Vec<_> = (0..64)
        .map(DeadlineToken::new)
        .filter(|token| {
            !runtime.owner.deadline_is_live(*token) && !runtime.timers.contains_key(token)
        })
        .take(n)
        .collect();
    assert_eq!(tokens.len(), n, "too few stale tokens");
    tokens
}

/// A deadline input of `token`.
fn deadline_input(token: DeadlineToken) -> Input {
    Input::Deadline {
        token,
        now: LogicalTime::new(0),
    }
}

/// Arms the core deadline `token` at `at`, as the sink writes an accepted
/// deadline into `Runtime::timers`: a source of the wait's bound like any
/// other.
fn arm(runtime: &mut Runtime<'_>, token: u64, at: Instant) {
    runtime.timers.insert(DeadlineToken::new(token), at);
}

/// `pass_runnable`, progress: a productive pass that left input queued at
/// its transport (the ordinary lane's budget cut the burst short, and
/// nothing announces the rest again) ends in `Progress`, and the passes
/// follow one another with no wait until that input is taken.
#[test]
fn a_productive_pass_that_left_work_is_followed_by_another_without_a_wait() {
    const BURST: usize = 24;
    let limits = Limits {
        ordinary_inputs: 8,
        ..Limits::BOUNDED
    };
    with_settling_runtime(limits, |runtime, _| {
        let _uncapped = Uncapped::on();
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"loop-progress"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        quiesce(runtime);
        let mut burst = Vec::new();
        for sequence in 0..BURST {
            let body = unmatched_publication(sequence as u8);
            burst.push(0x30);
            burst.push(body.len() as u8);
            burst.extend_from_slice(&body);
        }
        client.write_all(&burst).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&generation].io.queued_incoming() < BURST {
            assert!(Instant::now() < deadline, "the transport did not read it");
            thread::sleep(Duration::from_millis(1));
        }
        let now = Instant::now();
        assert!(!pass(runtime, now), "the first pass applied nothing");
        let left = runtime.peers[&generation].io.queued_incoming();
        assert!(left > 0, "the lane budget did not cut the burst");
        assert_eq!(
            runtime.pass_runnable(false, true),
            Some(Runnable::Progress),
            "a productive pass with {left} packet(s) left"
        );
        assert_eq!(
            runtime.end_pass(false, true, now),
            PassEnd::Again(Runnable::Progress),
            "the productive pass is followed by a wait"
        );
        // The served loop: another pass while the decision says so, and
        // no wait before every packet is taken.
        let mut passes = 1;
        loop {
            let now = Instant::now();
            let idle = pass(runtime, now);
            passes += 1;
            assert!(passes <= 64, "64 passes without a wait");
            if runtime.end_pass(idle, true, now).wait_until().is_some() {
                break;
            }
        }
        assert_eq!(
            runtime.peers[&generation].io.queued_incoming(),
            0,
            "a wait after {passes} passes left input that nothing announces"
        );
    });
}

/// `pass_runnable`, untried input: a pass that applied nothing, and an
/// input queued after its drain (the pass did not reach it), ends in
/// `Untried`; the next pass follows with no wait and takes it.
#[test]
fn an_input_the_pass_did_not_reach_is_taken_by_another_without_a_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        let _ = super::external_release::connected(runtime, b"loop-untried", SessionExpiry::Never);
        quiesce(runtime);
        rest(runtime);
        let now = Instant::now();
        let stale = stale_tokens(runtime, 1)[0];
        runtime.queue(deadline_input(stale)).unwrap();
        let _ = runtime.wake.take();
        assert!(runtime.untried_inputs() > 0, "the input is not queued");
        assert_eq!(
            runtime.pass_runnable(true, true),
            Some(Runnable::Untried),
            "an idle pass with an input queued after its drain"
        );
        assert_eq!(
            runtime.end_pass(true, true, now),
            PassEnd::Again(Runnable::Untried),
            "the input waits for a signal nothing raises"
        );
        let _ = pass(runtime, Instant::now());
        assert_eq!(runtime.untried_inputs(), 0, "the next pass left the input");
        assert_eq!(runtime.inputs.total(), 0);
    });
}

/// `pass_runnable`, nothing runnable: the decision is a wait. At rest it
/// has no bound (only a signal ends it); with core deadlines armed it ends
/// at the earliest, whichever was armed first, and the served loop waits
/// that long and no longer.
#[test]
fn a_pass_that_leaves_nothing_runnable_waits_until_the_earliest_owed_instant() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        quiesce(runtime);
        rest(runtime);
        let now = Instant::now();
        assert_eq!(
            runtime.end_pass(true, true, now),
            PassEnd::WaitUntil(None),
            "at rest, the wait has a bound"
        );
        let later = now + Duration::from_secs(60);
        let earlier = now + Duration::from_millis(200);
        arm(runtime, u64::MAX, later);
        assert_eq!(runtime.pass_runnable(true, true), None);
        assert_eq!(
            runtime.end_pass(true, true, now),
            PassEnd::WaitUntil(Some(later))
        );
        arm(runtime, u64::MAX - 1, earlier);
        assert_eq!(
            runtime.end_pass(true, true, now),
            PassEnd::WaitUntil(Some(earlier)),
            "the wait does not end at the earliest deadline"
        );
        // The served loop's wait: no signal is pending, the wait ends at
        // its bound, not before.
        let _ = runtime.wake.take();
        let _ = runtime.wake.take_waits_for_test();
        let end = runtime
            .served_end(true, true, now)
            .expect("no signal is pending");
        assert_eq!(end, PassEnd::WaitUntil(Some(earlier)));
        assert_eq!(super::start::served_wait(&runtime.wake, end), Some(false));
        assert!(Instant::now() >= earlier, "the wait ended before its bound");
        let waits = runtime.wake.take_waits_for_test();
        assert_eq!(waits.len(), 1, "{waits:?}");
        assert!(
            waits[0]
                .bound
                .is_some_and(|bound| bound > Duration::ZERO && bound <= Duration::from_millis(200)),
            "{waits:?}"
        );
        runtime.timers.clear();
    });
}
