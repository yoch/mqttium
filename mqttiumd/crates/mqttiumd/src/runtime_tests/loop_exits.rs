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
//! - The single-owner loop's decision after a coordinator step
//!   (`start::owner_step_end`): `Wait` sleeps until the wait's bound,
//!   `Deferred` sleeps at most `DEFERRED_WAIT` and never zero, `Leftover`
//!   ends the pass at the step budget with work left and polls the sockets
//!   without blocking. `Again` has its own test
//!   (`a_single_owner_step_that_left_an_untried_input_is_followed_by_another`).
//! - A core deadline due without a wait to end: one armed already due
//!   after the pass's scan of due deadlines, and one the scan cannot queue
//!   for want of room (an ordinary place occupied, a control lane without
//!   room): each is queued once, and no pass sleeps past it.
//! - A writer lane's release: one freed place facing two refused requests
//!   serves one and leaves the other refused for a second release, and a
//!   release between a refusal and the end of its pass is not slept over.
//!
//! Each case clears the wake's pending flag before the decision, as if no
//! producer had signalled: a signal ends the wait at once on its own
//! (`Runtime::served_end`), which would hide the branch.
use super::peer_deadlines::Uncapped;
use super::scalar_waits::{SkipsEmptySweeps, signals};
use super::settled_wait::{quiesce, unmatched_publication, with_settling_runtime};
use super::start::{
    DEFERRED_WAIT_FOR_TEST, OWNER_STEPS_FOR_TEST, OwnerStep, OwnerStepEnd, owner_step_end,
    owner_wait,
};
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
    if let Some(due) = runtime.counters_due.get() {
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
    if let Some(due) = runtime.counters_due.get() {
        runtime.counters_at(due).unwrap();
    }
    let _ = pass(runtime, Instant::now());
}

/// What the single-owner loop does after a step that ended in `end`, as
/// `serve_single_owner` maps it: `None` for another step of the pass,
/// otherwise the instant its next poll ends at (`owner_wait` with the
/// flags the loop sets), `Some(None)` for a poll only an event ends.
fn owner_next(runtime: &mut Runtime<'_>, end: OwnerStepEnd) -> Option<Option<Instant>> {
    match end {
        OwnerStepEnd::Again => None,
        OwnerStepEnd::Wait => Some(owner_wait(runtime, false, false)),
        OwnerStepEnd::Deferred => Some(owner_wait(runtime, false, true)),
        OwnerStepEnd::Leftover => Some(owner_wait(runtime, true, false)),
    }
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
    runtime.timers.rearm(DeadlineToken::new(token), at);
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

/// `owner_step_end`, `Wait`: a step that applied nothing, ran no transport
/// turn and was not signalled, with nothing runnable, ends the pass; the
/// next poll sleeps until the wait's bound: none at rest, the earliest
/// core deadline once one is armed.
#[test]
fn a_single_owner_step_with_nothing_left_sleeps_until_the_bound() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        quiesce(runtime);
        rest(runtime);
        let step = OwnerStep {
            turned: false,
            drove: false,
            wrote_only: false,
            signalled: false,
            steps: 1,
        };
        let end = owner_step_end(runtime, step, Instant::now());
        assert_eq!(end, OwnerStepEnd::Wait);
        assert_eq!(
            owner_next(runtime, end),
            Some(None),
            "at rest, the poll has a bound"
        );
        let at = Instant::now() + Duration::from_secs(60);
        arm(runtime, u64::MAX, at);
        let end = owner_step_end(runtime, step, Instant::now());
        assert_eq!(end, OwnerStepEnd::Wait);
        assert_eq!(
            owner_next(runtime, end),
            Some(Some(at)),
            "the poll does not end at the deadline"
        );
        runtime.timers.clear();
    });
}

/// `owner_step_end`, `Deferred`: a step whose transport turn only wrote
/// (it published write completions, no input), with nothing runnable,
/// ends the pass; the next poll ends `DEFERRED_WAIT` after it is
/// computed, never at once (no spin) and never later, even with a later
/// deadline armed.
#[test]
fn a_single_owner_step_that_deferred_its_completions_sleeps_a_bounded_positive_while() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        quiesce(runtime);
        rest(runtime);
        let step = OwnerStep {
            turned: false,
            drove: true,
            wrote_only: true,
            signalled: false,
            steps: 1,
        };
        for armed in [None, Some(Duration::from_secs(60))] {
            if let Some(after) = armed {
                arm(runtime, u64::MAX, Instant::now() + after);
            }
            let end = owner_step_end(runtime, step, Instant::now());
            assert_eq!(end, OwnerStepEnd::Deferred, "deadline {armed:?}");
            let before = Instant::now();
            let next = owner_next(runtime, end);
            let after = Instant::now();
            let until = next.flatten().unwrap_or_else(|| {
                panic!("deadline {armed:?}: the deferred completions wait for {next:?}")
            });
            // Read against the clock the wait read: `DEFERRED_WAIT` after
            // it, never at it (no spin) and never later.
            assert!(
                until >= before + DEFERRED_WAIT_FOR_TEST,
                "deadline {armed:?}: the poll ends {:?} after it was computed, the loop spins",
                until.saturating_duration_since(before)
            );
            assert!(
                until <= after + DEFERRED_WAIT_FOR_TEST,
                "deadline {armed:?}: the poll ends later than DEFERRED_WAIT"
            );
        }
        runtime.timers.clear();
    });
}

/// `owner_step_end`, `Leftover`: steps that leave an input untried are
/// followed by another until the pass has taken `OWNER_STEPS`; the step
/// that reaches the budget ends the pass, so that the sockets are polled
/// again, and that poll does not block, as work is left. The next pass
/// takes the input. At the budget with nothing left, the pass sleeps as
/// any other.
#[test]
fn a_single_owner_pass_at_its_step_budget_with_work_left_polls_without_sleeping() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        let _ = super::external_release::connected(runtime, b"loop-budget", SessionExpiry::Never);
        quiesce(runtime);
        rest(runtime);
        let at = Instant::now() + Duration::from_secs(60);
        arm(runtime, u64::MAX, at);
        let stale = stale_tokens(runtime, 1)[0];
        runtime.queue(deadline_input(stale)).unwrap();
        let _ = runtime.wake.take();
        assert_eq!(runtime.pass_runnable(true, true), Some(Runnable::Untried));
        let step = |steps| OwnerStep {
            turned: false,
            drove: false,
            wrote_only: false,
            signalled: false,
            steps,
        };
        for steps in 1..OWNER_STEPS_FOR_TEST {
            assert_eq!(
                owner_step_end(runtime, step(steps), Instant::now()),
                OwnerStepEnd::Again,
                "step {steps} of {OWNER_STEPS_FOR_TEST}"
            );
        }
        let end = owner_step_end(runtime, step(OWNER_STEPS_FOR_TEST), Instant::now());
        assert_eq!(
            end,
            OwnerStepEnd::Leftover,
            "the pass goes on past its budget: the sockets wait"
        );
        let next = owner_next(runtime, end);
        let after = Instant::now();
        assert!(
            next.flatten().is_some_and(|until| until <= after),
            "the poll after a pass that left work blocks until {:?}",
            next.flatten()
                .map(|until| until.saturating_duration_since(after))
        );
        let _ = pass(runtime, Instant::now());
        assert_eq!(runtime.untried_inputs(), 0, "the next pass left the input");
        // At the budget with nothing left: a sleep until the bound.
        runtime.timers.clear();
        rest(runtime);
        arm(runtime, u64::MAX, at);
        let end = owner_step_end(runtime, step(OWNER_STEPS_FOR_TEST), Instant::now());
        assert_eq!(end, OwnerStepEnd::Wait);
        assert_eq!(owner_next(runtime, end), Some(Some(at)));
        runtime.timers.clear();
    });
}

/// A core deadline armed already due after the pass's scan of due
/// deadlines (by a step of the input drain that follows the scan, through
/// the sink's write into `Runtime::timers`): the pass's decision is a wait
/// bounded at that instant, which has passed, so the wait does not block,
/// and the next pass queues and steps the token. It does not sleep past it.
#[test]
fn a_deadline_armed_due_after_the_scan_ends_the_wait_at_once() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        let _ =
            super::external_release::connected(runtime, b"loop-armed-due", SessionExpiry::Never);
        quiesce(runtime);
        rest(runtime);
        let now = Instant::now();
        let token = stale_tokens(runtime, 1)[0];
        arm(runtime, token.get(), now);
        assert_eq!(runtime.pass_runnable(true, true), None);
        let end = runtime.end_pass(true, true, now);
        assert_eq!(
            end,
            PassEnd::WaitUntil(Some(now)),
            "the wait is not bounded by the deadline armed due"
        );
        let _ = runtime.wake.take_waits_for_test();
        let before = Instant::now();
        assert_eq!(super::start::served_wait(&runtime.wake, end), Some(false));
        let waits = runtime.wake.take_waits_for_test();
        assert_eq!(
            waits.first().and_then(|wait| wait.bound),
            Some(Duration::ZERO),
            "the wait with a due deadline blocks: {waits:?}"
        );
        assert!(before.elapsed() < Duration::from_millis(50));
        runtime.test_controls.selection_trace = Some(Vec::new());
        let now = Instant::now();
        let idle = pass(runtime, now);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        assert!(!runtime.timers.contains_key(&token), "the token is left");
        assert_eq!(selected_deadlines(&trace, token), 1, "{trace:?}");
        // No second zero wait: the next decision owes nothing at once.
        let end = runtime.end_pass(idle, true, now);
        assert_ne!(
            end.timeout(now),
            Some(Duration::ZERO),
            "the pass after the token's is followed by a second zero wait"
        );
    });
}

/// The steps of the deadline `token` in a selection trace.
fn selected_deadlines(trace: &[String], token: DeadlineToken) -> usize {
    let token = format!("token: {token:?}");
    trace
        .iter()
        .filter(|line| line.contains("Deadline") && line.contains(&token))
        .count()
}

/// A due core deadline whose ordinary place is occupied: with the
/// deadline inputs already queued (`DEADLINE_INPUTS` of them, not tried
/// yet), the scan of due deadlines leaves it among the timers, at every
/// scan, and the wait's bound leaves its past instant out; those inputs
/// are untried, so the decision is another pass, never a sleep. Once one
/// of them has left the lane, the scan queues the token, exactly once.
#[test]
fn a_due_deadline_without_an_ordinary_place_is_queued_once_room_returns() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        let _ = super::external_release::connected(runtime, b"loop-ordinary", SessionExpiry::Never);
        quiesce(runtime);
        rest(runtime);
        let [filler, token] = stale_tokens(runtime, 2)[..] else {
            unreachable!()
        };
        for _ in 0..DEADLINE_INPUTS {
            runtime.queue(deadline_input(filler)).unwrap();
        }
        let now = Instant::now();
        arm(runtime, token.get(), now - Duration::from_millis(1));
        for scan in 1..=3 {
            runtime.due_deadlines_at(now).unwrap();
            assert_eq!(runtime.inputs.deadlines(), DEADLINE_INPUTS);
            assert!(
                runtime.timers.contains_key(&token),
                "scan {scan} queued the token with no room"
            );
            assert_eq!(
                runtime.pass_runnable(true, true),
                Some(Runnable::Untried),
                "scan {scan}: an occupied place has nothing untried"
            );
            assert!(
                runtime.timers_due(now).is_none_or(|at| at > now),
                "scan {scan}: the bound is the past instant of a token without room"
            );
        }
        // One deadline input leaves the lane: the next scan queues the
        // token, once.
        let _ = runtime.inputs.pop_front();
        assert_eq!(runtime.inputs.deadlines(), DEADLINE_INPUTS - 1);
        let queued = |runtime: &Runtime<'_>| {
            runtime
                .inputs
                .all()
                .filter(|input| matches!(input, Input::Deadline { token: t, .. } if *t == token))
                .count()
        };
        for scan in 1..=2 {
            runtime.due_deadlines_at(now).unwrap();
            assert_eq!(queued(runtime), 1, "scan {scan} after the room returned");
            assert!(!runtime.timers.contains_key(&token));
        }
        // The passes take the deadline inputs, none of them owed.
        let _ = pass(runtime, Instant::now());
        assert_eq!(runtime.inputs.deadlines(), 0);
    });
}

/// A due maintenance deadline (the store command of a session's end, in
/// flight: its request held in the writer's lane) while the control lane
/// has no room: the room counts only the control inputs no attempt
/// refused, so a lane without room has an input untried and the pass is
/// followed by another, never by a sleep; the scan leaves the token among
/// the timers, at every pass, and the wait's bound leaves its past
/// instant out. Once one input has left the lane, the scan queues the
/// token, exactly once.
#[test]
fn a_due_maintenance_deadline_without_control_room_is_queued_once_room_returns() {
    with_runtime(128, |runtime, _| {
        let (_uncapped, _skips) = (Uncapped::on(), SkipsEmptySweeps::on());
        let (generation, _client) = super::external_release::connected(
            runtime,
            b"loop-maintenance",
            SessionExpiry::After(60),
        );
        let requests = crate::wake::Wake::new();
        let ((held, lane), (held_control, control_lane)) =
            crate::writer::owner_request_lanes(64, 64, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        let original_control = std::mem::replace(
            &mut runtime.writer.threaded_mut().control_sender,
            held_control,
        );
        runtime.close(generation, "test_lost").unwrap();
        let deadline = Instant::now() + PATIENCE;
        let token = loop {
            let _ = pass(runtime, Instant::now());
            if let Some(token) = runtime
                .timers
                .keys()
                .find(|token| runtime.owner.lifecycle_deadline_is_live(*token))
            {
                break token;
            }
            assert!(Instant::now() < deadline, "no session end in flight");
            thread::sleep(Duration::from_millis(1));
        };
        let deadline_input = Input::Deadline {
            token,
            now: LogicalTime::new(0),
        };
        assert!(runtime.maintenance_input(&deadline_input));
        let now = Instant::now();
        arm(runtime, token.get(), now - Duration::from_millis(1));
        let fillers = crate::writer::CONTROL_QUEUE - runtime.control_inputs.untried();
        for _ in 0..fillers {
            runtime.control_inputs.push_back(Input::DiscoverWills);
        }
        assert_eq!(runtime.control_room(), 0);
        let queued = |runtime: &Runtime<'_>| {
            runtime
                .control_inputs
                .iter()
                .filter(|input| matches!(input, Input::Deadline { token: t, .. } if *t == token))
                .count()
        };
        for scan in 1..=3 {
            runtime.due_deadlines_at(now).unwrap();
            assert!(
                runtime.timers.contains_key(&token) && queued(runtime) == 0,
                "scan {scan} queued the token with no room"
            );
            assert_eq!(
                runtime.pass_runnable(true, true),
                Some(Runnable::Untried),
                "scan {scan}: a lane without room has nothing untried"
            );
            assert!(
                runtime.timers_due(now).is_none_or(|at| at > now),
                "scan {scan}: the bound is the past instant of a token without room"
            );
        }
        // One input leaves the lane: the next scan queues the token, once.
        let _ = runtime.control_inputs.pop_front();
        assert_eq!(runtime.control_room(), 1);
        for scan in 1..=2 {
            runtime.due_deadlines_at(now).unwrap();
            assert_eq!(queued(runtime), 1, "scan {scan} after the room returned");
            assert!(!runtime.timers.contains_key(&token));
        }
        // The fillers and the deadline are taken back; the held requests
        // go to the writer.
        runtime
            .control_inputs
            .retain(|input| !matches!(input, Input::DiscoverWills | Input::Deadline { .. }));
        runtime.writer.threaded_mut().sender = original.clone();
        runtime.writer.threaded_mut().control_sender = original_control.clone();
        while let Ok(request) = lane.try_recv() {
            assert!(original.try_send(request).is_ok());
        }
        while let Ok(request) = control_lane.try_recv() {
            assert!(original_control.try_send(request).is_ok());
        }
        until(runtime, |r| !r.owner.session_status().lifecycle_pending);
    });
}

/// QoS 1 publications toward a writer lane of one place (the business lane,
/// built as the writer builds it, signalling the coordinator for space):
/// the first `Persist` fills it, the next two are refused and wait at the
/// head of the box. The pass ends in a wait (nothing runnable: the release
/// signals). One place freed signals the coordinator: one refused request
/// is served, the other refused again, and no signal is left pending, so
/// that the coordinator waits again; a second release signals again and
/// the third is served. No reply of the writer came meanwhile: each wake
/// was the release's own. Every acknowledgement then arrives.
#[test]
fn one_release_facing_two_refused_requests_serves_one_and_a_second_release_the_other() {
    with_runtime(128, |runtime, _| {
        let _untick = super::external_release::Untick::on();
        let (publisher, mut client) =
            super::external_release::connected(runtime, b"loop-two-refused", SessionExpiry::Never);
        let (lane, original) = hold_business_lane(runtime);
        for id in 1..=3u8 {
            runtime
                .packet(publisher, 0x33, vec![0, 1, b'l', 0, id, 0, b'v'])
                .unwrap();
        }
        let refused = |runtime: &Runtime<'_>| {
            runtime
                .owner
                .outbox()
                .pending()
                .filter(|effect| matches!(effect.effect(), Effect::Persist { .. }))
                .count()
        };
        let mut taken = Vec::new();
        for (release, left) in [(0, 2), (1, 1), (2, 0)] {
            if release > 0 {
                taken.push(lane.try_recv().expect("the lane holds a request"));
                let (signalled, other) = signals(runtime);
                assert!(
                    !signalled.is_empty() && runtime.wake.is_pending(),
                    "release {release}: the freed place did not signal (other threads: {other:?})"
                );
            }
            let end = served_to_a_wait(runtime);
            assert!(
                lane.has_items(),
                "release {release}: the lane is not full again"
            );
            assert_eq!(refused(runtime), left, "release {release}: {end:?}");
            let (signalled, other) = signals(runtime);
            assert!(
                signalled.is_empty(),
                "release {release}: a signal is left that no release raised: {signalled:?} (other threads: {other:?})"
            );
        }
        assert!(
            !super::page_admission::received(&mut client)
                .iter()
                .any(|(kind, _)| *kind == 0x40),
            "a reply of the writer came before the releases"
        );
        taken.push(lane.try_recv().unwrap());
        runtime.writer.threaded_mut().sender = original.clone();
        for request in taken {
            assert!(original.try_send(request).is_ok());
        }
        let mut frames = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while !super::external_release::arrived(&mut client, &mut frames, 0x40, 3) {
            assert!(Instant::now() < deadline, "acknowledgements {frames:?}");
            let _ = pass(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
    });
}

/// The writer's business lane replaced by one of one place that the test
/// reads, signalling the coordinator for space, as the writer builds it
/// (`writer::owner_request_lanes`). What the set-up still sends is passed
/// on to the writer until the set-up owes the lane nothing more, so that
/// the case's first request is the first the lane holds, and no other
/// takes a place the case frees. The writer's own sender is returned.
fn hold_business_lane(
    runtime: &mut Runtime<'_>,
) -> (
    crate::wake::LaneReceiver<crate::writer::Request>,
    crate::wake::Signalled<crate::writer::Request>,
) {
    let requests = crate::wake::Wake::new();
    let ((held, lane), _control) =
        crate::writer::owner_request_lanes(1, 1, &requests, &runtime.wake);
    let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
    let deadline = Instant::now() + PATIENCE;
    loop {
        let idle = pass(runtime, Instant::now());
        let mut sent = false;
        while let Ok(request) = lane.try_recv() {
            sent = true;
            assert!(original.try_send(request).is_ok());
        }
        if idle && !sent && owes_the_business_lane_nothing(runtime) {
            break;
        }
        assert!(Instant::now() < deadline, "the set-up does not settle");
        thread::sleep(Duration::from_millis(1));
    }
    let _ = runtime.wake.take();
    (lane, original)
}

/// No request of the set-up is still to come on the business lane, however
/// long the set-up took: the first read of the Will inventory, which the
/// broker owes from its start and asks for a tenth of a second later, is
/// made, and no answer, no frame and no input that could ask for another
/// request is awaited.
fn owes_the_business_lane_nothing(runtime: &Runtime<'_>) -> bool {
    !runtime.owner.will_discovery_owed()
        && runtime.will_reads.is_none()
        && runtime.stored_reads.in_flight.is_empty()
        && runtime.inflight.is_empty()
        && runtime.lifecycle_inflight.is_empty()
        && runtime.frames.is_empty()
        && runtime.pending_work.is_empty()
        && runtime.inputs.total() == 0
        && runtime.ack_inputs.is_empty()
        && runtime.control_inputs.is_empty()
        && runtime.deferred_inputs.is_empty()
        && runtime.owner.outbox_is_empty()
}

/// The served loop's passes until one ends in a wait (`Runtime::served_end`:
/// a signal raised during the pass is another pass); that wait's decision.
#[track_caller]
fn served_to_a_wait(runtime: &mut Runtime<'_>) -> PassEnd {
    for _ in 0..64 {
        let before = runtime.progress;
        let now = Instant::now();
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        // The end of the pass consumes what it signalled.
        let _ = signals(runtime);
        if let Some(end) = runtime.served_end(idle, true, now)
            && end.wait_until().is_some()
        {
            return end;
        }
    }
    panic!("64 passes without a wait");
}

/// A release after the pass's refusal and before its end (the place freed
/// between the pass and its decision): its signal is pending, so the pass
/// is followed by another, not by a sleep, and that pass serves the
/// refused request.
#[test]
fn a_release_between_the_refusal_and_the_end_of_the_pass_is_not_slept_over() {
    with_runtime(128, |runtime, _| {
        let _untick = super::external_release::Untick::on();
        let (publisher, mut client) = super::external_release::connected(
            runtime,
            b"loop-release-in-pass",
            SessionExpiry::Never,
        );
        let (lane, original) = hold_business_lane(runtime);
        let refused = |runtime: &Runtime<'_>| {
            runtime
                .owner
                .outbox()
                .pending()
                .filter(|effect| matches!(effect.effect(), Effect::Persist { .. }))
                .count()
        };
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x33, vec![0, 1, b'l', 0, id, 0, b'v'])
                .unwrap();
        }
        let _ = served_to_a_wait(runtime);
        assert_eq!(refused(runtime), 1, "the second request was not refused");
        // The pass that refuses again: the lane is full, and its place is
        // freed after the refusal, before the pass's decision.
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        assert_eq!(refused(runtime), 1);
        let first = lane.try_recv().expect("the lane holds the first request");
        let end = runtime.served_end(runtime.progress == before, true, now);
        assert_eq!(
            end, None,
            "the pass sleeps with the release's signal pending"
        );
        let _ = runtime.turn_at(Instant::now());
        assert_eq!(
            refused(runtime),
            0,
            "the next pass left the request refused"
        );
        let second = lane.try_recv().expect("the next pass submitted it");
        runtime.writer.threaded_mut().sender = original.clone();
        for request in [first, second] {
            assert!(original.try_send(request).is_ok());
        }
        let mut frames = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while !super::external_release::arrived(&mut client, &mut frames, 0x40, 2) {
            assert!(Instant::now() < deadline, "acknowledgements {frames:?}");
            let _ = pass(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
    });
}

/// What a thread defers while it holds the wake-ups of the reactors would wait
/// with it: it drops its hold first.
#[test]
#[should_panic(expected = "the owner waits while it holds the wake-ups of the reactors")]
fn an_owner_that_holds_wake_ups_does_not_wait() {
    let _held = net::hold_wakes().expect("the reactors of the process");
    super::start::served_wait(
        &crate::wake::Wake::new(),
        PassEnd::WaitUntil(Some(Instant::now())),
    );
}
