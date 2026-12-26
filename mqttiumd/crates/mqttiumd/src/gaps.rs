//! The time in which the broker did not run counts against nobody.
//!
//! Every wait that can end a connection has a deadline on the real clock.
//! While the broker is stopped (a paused container, a machine that swaps), or
//! held by a long pass, that clock goes on, and a client that did nothing
//! wrong would be closed by the first look that follows. So a thread that
//! judges such waits notes when it looks at its clock, after each of its
//! sleeps (`look`). More than `GAP` between two looks is a gap: a stop, a long
//! pass and a sleep that was planned cannot be told apart.
//!
//! A gap gives `GRACE`, counted in the time that the thread runs: of a later
//! gap, only `GAP` counts. At its deadline, a wait gets what is left of the
//! first gap that ended since it began and still has some (`judged_at`). Once
//! that is used up the wait is judged, whatever gaps came later: a client that
//! is gone is found, however often the broker stops. What a gap gave before
//! the deadline is not counted, or a pass of 600 ms early in a wait of a
//! minute would take from it what a stop at its end needs.
//!
//! A thread that sleeps until a deadline would find it reached after a gap. It
//! wakes `GRACE` before, then looks often enough (`sleep_until`): the end
//! comes on time, and a stop is seen. The model is `MStoppedReading`.
use std::cell::RefCell;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// More than this between two looks is a gap, and what a gap counts for in the
/// time that others gave.
const GAP: Duration = Duration::from_millis(500);
/// What a gap gives to the waits that it cut.
pub(crate) const GRACE: Duration = Duration::from_secs(5);
/// The sleeps of the last `GRACE` before a deadline.
const STEP: Duration = Duration::from_millis(400);

struct Gaps {
    looked: Option<Instant>,
    /// How long the thread has run, a gap counted for `GAP`.
    ran: Duration,
    /// The gaps that still give time: when each ended, and the value of `ran`
    /// at which its time is used up. Ten at most: each counts for `GAP`.
    live: VecDeque<(Instant, Duration)>,
    /// The last gap whose time was used up: when it ended, and when it was.
    over: Option<(Instant, Instant)>,
}

thread_local! {
    static GAPS: RefCell<Gaps> = const {
        RefCell::new(Gaps {
            looked: None,
            ran: Duration::ZERO,
            live: VecDeque::new(),
            over: None,
        })
    };
}

impl Gaps {
    #[inline]
    fn look(&mut self, now: Instant) {
        let Some(looked) = self.looked.replace(now) else {
            return;
        };
        let since = now.saturating_duration_since(looked);
        if since > GAP || !self.live.is_empty() {
            self.count(looked, since, now);
        }
    }

    #[cold]
    fn count(&mut self, looked: Instant, since: Duration, now: Instant) {
        let counted = since.min(GAP);
        while let Some(&(ended, until)) = self.live.front()
            && until <= self.ran + counted
        {
            self.over = Some((ended, looked + (until - self.ran)));
            self.live.pop_front();
        }
        self.ran += counted;
        if since > GAP {
            self.live.push_back((now, self.ran + GRACE));
        }
    }

    fn judged_at(&self, start: Instant, at: Instant) -> Instant {
        if self
            .over
            .is_some_and(|(ended, used_up)| ended > start && used_up > at)
        {
            return at;
        }
        let cut = self.live.iter().find(|(ended, _)| *ended > start);
        match (cut, self.looked) {
            (Some((_, until)), Some(looked)) => at.max(looked + (*until - self.ran)),
            _ => at,
        }
    }
}

/// This thread looks at its clock, which reads `now`.
#[inline]
pub(crate) fn look(now: Instant) {
    GAPS.with(|gaps| gaps.borrow_mut().look(now));
}

/// This thread had nothing to look at before `at`: that was no gap.
pub(crate) fn nothing_before(at: Instant) {
    GAPS.with(|gaps| {
        let looked = &mut gaps.borrow_mut().looked;
        *looked = (*looked).max(Some(at));
    });
}

/// When a wait that began at `start` and has its deadline at `at` is judged:
/// then, or once the gaps that cut it leave it no more time.
#[inline]
pub(crate) fn judged_at(start: Instant, at: Instant) -> Instant {
    GAPS.with(|gaps| gaps.borrow().judged_at(start, at))
}

/// Until when a thread sleeps at `now`, if its next deadline is at `at`.
#[inline]
pub(crate) fn sleep_until(at: Instant, now: Instant) -> Instant {
    #[cfg(test)]
    if WHOLE_SLEEPS.with(std::cell::Cell::get) {
        return at;
    }
    let step = now + STEP;
    match at.checked_sub(GRACE) {
        Some(early) if early > step => early,
        _ => at.min(step),
    }
}

#[cfg(test)]
thread_local! {
    /// `sleep_until` gives the deadline itself: for the tests of what else ends
    /// a sleep.
    pub(crate) static WHOLE_SLEEPS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How many sleeps a thread makes at most until a deadline that is `span` away.
#[cfg(test)]
pub(crate) fn sleeps(span: Duration) -> usize {
    usize::try_from(span.min(GRACE).as_millis().div_ceil(STEP.as_millis())).unwrap() + 1
}

#[cfg(test)]
#[path = "gaps_tests.rs"]
mod tests;
