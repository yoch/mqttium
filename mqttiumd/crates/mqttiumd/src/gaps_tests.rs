//! The gaps of a thread, played by hand on instants: nothing sleeps here.
use super::{GAP, GRACE, judged_at, look, nothing_before, sleep_until, sleeps};
use std::time::{Duration, Instant};

const MS: Duration = Duration::from_millis(1);

/// A thread that runs, then looks, for `time`: a look every 100 ms.
fn run(now: &mut Instant, time: Duration) {
    let end = *now + time;
    while *now < end {
        *now = end.min(*now + 100 * MS);
        look(*now);
    }
}

/// It does not run for `time`, then looks.
fn stop(now: &mut Instant, time: Duration) {
    *now += time;
    look(*now);
}

/// What the gaps before gave is used up.
fn rests(now: &mut Instant) -> Instant {
    run(now, 2 * GRACE);
    *now
}

/// When a wait that began at `start`, for `span`, ends if the thread goes on.
fn end(now: &mut Instant, start: Instant, span: Duration) -> Duration {
    while *now < judged_at(start, start + span) {
        run(now, 10 * MS);
    }
    *now - start
}

#[test]
fn a_thread_that_looks_in_time_judges_at_the_deadline() {
    let start = Instant::now();
    let mut now = start;
    look(now);
    run(&mut now, 2 * GRACE);
    // Half a second is no gap yet.
    stop(&mut now, GAP);
    assert_eq!(judged_at(start, start + GRACE), start + GRACE);
    assert_eq!(judged_at(start, now), now);
}

#[test]
fn a_wait_cut_by_a_stop_is_judged_once_the_thread_has_run() {
    let mut now = Instant::now();
    for left in [MS, 20 * MS, GAP, 3 * GRACE] {
        let start = rests(&mut now);
        run(&mut now, 60 * GRACE - left);
        stop(&mut now, 20 * GRACE);
        let resumed = now;
        assert!(end(&mut now, start, 60 * GRACE) >= resumed + GRACE - start);
        assert!(now <= resumed + GRACE + 10 * MS);
        // One that begins now has its own time, and no more.
        assert_eq!(judged_at(now, now + MS), now + MS);
    }
}

/// The first gap has used up its time long before the deadline.
#[test]
fn a_long_pass_early_in_a_wait_takes_nothing_from_a_stop_at_its_end() {
    let start = Instant::now();
    let mut now = start;
    look(now);
    run(&mut now, 1_000 * MS);
    stop(&mut now, 600 * MS);
    run(&mut now, 60_000 * MS);
    stop(&mut now, 120_000 * MS);
    let resumed = now;
    end(&mut now, start, Duration::from_secs(90));
    assert!(now >= resumed + GRACE);
}

/// What an earlier gap still had is used up in the time that the stop counts
/// for: that was before the deadline, not when the stop ended.
#[test]
fn a_stop_does_not_use_up_at_its_end_what_an_earlier_one_gave() {
    let start = Instant::now();
    let mut now = start;
    look(now);
    stop(&mut now, 600 * MS);
    run(&mut now, GRACE - 100 * MS);
    let deadline = now + 200 * MS;
    stop(&mut now, 4 * GRACE);
    assert_eq!(judged_at(start, deadline), now + GRACE);
}

#[test]
fn a_second_stop_takes_nothing_of_what_the_first_gave() {
    let start = Instant::now();
    let mut now = start;
    look(now);
    run(&mut now, 1_000 * MS);
    stop(&mut now, 6 * GRACE);
    run(&mut now, 2_000 * MS);
    stop(&mut now, 6 * GRACE);
    // 2 s have gone, and half a second of the stop.
    assert_eq!(
        judged_at(start, start + GRACE),
        now + GRACE - 2_500 * MS,
        "the rest is not counted while the thread is stopped"
    );
    // A wait that began between the two has the time of the second.
    let between = now - 6 * GRACE - 1_000 * MS;
    assert_eq!(judged_at(between, between + 1_500 * MS), now + GRACE);
}

#[test]
fn a_wait_ends_however_often_the_thread_stops() {
    let mut now = Instant::now();
    for stopped in [GAP + MS, 2 * GAP, GRACE, 60 * GRACE] {
        let start = rests(&mut now);
        let deadline = start + 3 * GRACE;
        let mut late = 0;
        while now < judged_at(start, deadline) {
            stop(&mut now, stopped);
            late += u32::from(now >= deadline);
            assert!(late <= 11, "a wait is put off for ever");
        }
        super::GAPS.with(|gaps| assert!(gaps.borrow().live.len() <= 10));
    }
}

#[test]
fn a_thread_that_sleeps_until_a_deadline_judges_in_time() {
    let mut now = Instant::now();
    for span in [20 * MS, 300 * MS, 3_000 * MS, 5_300 * MS, 90_000 * MS] {
        let start = rests(&mut now);
        let mut slept = 0;
        while now < judged_at(start, start + span) {
            // The system wakes it a little late.
            now = sleep_until(judged_at(start, start + span), now) + 50 * Duration::from_micros(1);
            look(now);
            slept += 1;
        }
        assert!(now - start < span + MS, "{span:?}: {:?}", now - start);
        assert!(slept <= sleeps(span) + 1, "{span:?}: {slept} sleeps");
    }
}

#[test]
fn a_thread_without_work_has_not_stopped() {
    let begun = Instant::now();
    look(begun);
    let asked = begun + 100 * GRACE;
    nothing_before(asked);
    look(asked + MS);
    assert_eq!(judged_at(asked, asked + MS), asked + MS);
    // The stop that follows is seen, and `nothing_before` forgets no look.
    nothing_before(asked - GRACE);
    look(asked + GRACE);
    assert_eq!(judged_at(asked, asked + MS), asked + 2 * GRACE);
}
