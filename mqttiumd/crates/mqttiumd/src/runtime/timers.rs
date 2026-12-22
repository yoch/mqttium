//! The deadline timers of one owner of the core, the coordinator's or a
//! delivery shard's, in the order of their instants, with the earliest
//! kept beside them (`Timers::earliest`).
//!
//! The core arms a deadline for each command it submits and does not name
//! the ones that end: most end long before their instant, with the answer
//! of the store. A timer whose deadline ended is dropped once it is the
//! earliest (`drop_ended`), so each is visited once, a wait never ends for
//! one, and `is_empty` says that no deadline is live. One that ended
//! behind a live one stays until then, or until the timers near their
//! bound, where all those that ended go together.
use mqttiumd_contract::ids::DeadlineToken;
use std::collections::BTreeSet;
use std::time::Instant;

/// How near their bound the timers may come before every ended one goes:
/// the deadlines one dispatch arms find room.
const BOUND_MARGIN: usize = 16;

#[derive(Default)]
pub(crate) struct Timers {
    by_instant: BTreeSet<(Instant, DeadlineToken)>,
    /// The instant of the first of `by_instant`.
    earliest: Option<Instant>,
    /// Whether some that ended may wait behind a live one.
    ended_behind: bool,
}

impl Timers {
    /// The earliest instant armed, if any.
    #[inline]
    pub(crate) fn earliest(&self) -> Option<Instant> {
        self.earliest
    }

    fn refresh(&mut self) {
        self.earliest = self.by_instant.first().map(|(at, _)| *at);
    }

    /// Arms `token` at `at`: the core names each deadline once.
    #[inline]
    pub(crate) fn insert(&mut self, token: DeadlineToken, at: Instant) {
        self.by_instant.insert((at, token));
        self.earliest = Some(self.earliest.map_or(at, |earliest| earliest.min(at)));
    }

    /// Removes the timer `token` armed at `at`.
    #[inline]
    pub(crate) fn remove(&mut self, token: DeadlineToken, at: Instant) {
        self.by_instant.remove(&(at, token));
        #[cfg(test)]
        if super::wait_bound::PLANTED.with(std::cell::Cell::get)
            == super::wait_bound::Planted::RemovedTimerKept
        {
            return;
        }
        self.refresh();
    }

    /// Whether the timers near `bound`, the most the owner keeps.
    fn near(&self, bound: usize) -> bool {
        self.by_instant.len() >= bound.saturating_sub(BOUND_MARGIN)
    }

    /// Whether the timers near `bound` and some may have ended: one did
    /// since the last `drop_ended` (`dirty`), or waits behind a live one.
    #[inline]
    pub(crate) fn crowded(&self, bound: usize, dirty: bool) -> bool {
        self.near(bound) && (dirty || self.ended_behind)
    }

    /// Drops the earliest timers while their deadline ended (`live` says
    /// no), and every one that ended when the timers near `bound`.
    pub(crate) fn drop_ended(&mut self, bound: usize, live: impl Fn(DeadlineToken) -> bool) {
        while let Some((_, token)) = self.by_instant.first() {
            super::note_end_visited(1);
            if live(*token) {
                break;
            }
            self.by_instant.pop_first();
        }
        self.ended_behind = !self.by_instant.is_empty();
        if self.near(bound) {
            super::note_end_visited(self.by_instant.len());
            self.by_instant.retain(|(_, token)| live(*token));
            self.ended_behind = false;
        }
        self.refresh();
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.by_instant.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.by_instant.is_empty()
    }

    /// The timers, the earliest first.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (DeadlineToken, Instant)> + '_ {
        self.by_instant.iter().map(|(at, token)| (*token, *at))
    }
}

#[cfg(test)]
impl Timers {
    pub(crate) fn clear(&mut self) {
        self.by_instant.clear();
        self.refresh();
    }

    pub(crate) fn contains_key(&self, token: &DeadlineToken) -> bool {
        self.keys().any(|armed| armed == *token)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = DeadlineToken> + '_ {
        self.iter().map(|(token, _)| token)
    }

    /// Removes the timer of `token`, whatever its instant.
    pub(crate) fn remove_token(&mut self, token: DeadlineToken) {
        let armed = self.iter().find(|(armed, _)| *armed == token);
        if let Some((_, at)) = armed {
            self.remove(token, at);
        }
    }

    /// Arms `token` at `at` in the place of its timer, if it has one.
    pub(crate) fn rearm(&mut self, token: DeadlineToken, at: Instant) {
        self.remove_token(token);
        self.insert(token, at);
    }

    /// Every timer armed is due at `now`.
    pub(crate) fn all_due_at(&mut self, now: Instant) {
        self.by_instant = self.keys().map(|token| (now, token)).collect();
        self.refresh();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// After every insertion, removal and drop of a sequence that takes
    /// the earliest, a later one and ties, the kept earliest is the first
    /// of the timers.
    #[test]
    fn the_kept_earliest_is_the_first_after_every_change() {
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let token = DeadlineToken::new;
        let mut timers = Timers::default();
        let check = |timers: &Timers, step: &str| {
            assert_eq!(
                timers.earliest(),
                timers.iter().map(|(_, at)| at).min(),
                "after {step}"
            );
        };
        for (step, raw, ms, armed) in [
            ("insert 1 at 30", 1, 30, true),
            ("insert 2 at 10", 2, 10, true),
            ("insert 3 at 10 (tie)", 3, 10, true),
            ("remove 2 (tied earliest)", 2, 10, false),
            ("remove 1 (later)", 1, 30, false),
            ("insert 4 at 50", 4, 50, true),
            ("remove 3 (earliest)", 3, 10, false),
            ("remove 4 (last)", 4, 50, false),
            ("insert 5 at 20, none armed", 5, 20, true),
            ("insert 6 at 40", 6, 40, true),
            ("insert 7 at 60", 7, 60, true),
        ] {
            if armed {
                timers.insert(token(raw), at(ms));
            } else {
                timers.remove(token(raw), at(ms));
            }
            check(&timers, step);
        }
        // The first live one keeps those behind it, near the bound none.
        timers.drop_ended(100, |armed| armed == token(6));
        check(&timers, "a drop behind which one ended stays");
        assert_eq!(timers.keys().collect::<Vec<_>>(), [token(6), token(7)]);
        assert!(!timers.crowded(100, true), "far from the bound");
        assert!(timers.crowded(18, false), "one ended behind a live one");
        timers.drop_ended(18, |armed| armed == token(6));
        check(&timers, "a drop near the bound");
        assert_eq!(timers.keys().collect::<Vec<_>>(), [token(6)]);
        assert!(!timers.crowded(17, false), "none ended since");
        timers.drop_ended(100, |_| false);
        check(&timers, "a drop of every timer");
        assert!(timers.is_empty());
    }

    /// Deadlines armed one after the other, each ended before the next one
    /// while earlier ones stay: no turn visits those that stay.
    #[test]
    fn a_deadline_that_ends_visits_no_other() {
        const STAYING: u64 = 500;
        const ENDED: u64 = 1_000;
        const BOUND: usize = 1_024;
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let mut timers = Timers::default();
        for n in 0..STAYING {
            timers.insert(DeadlineToken::new(n), at(n));
        }
        let visits = || super::super::END_VISITED.with(std::cell::Cell::get);
        let before = visits();
        for n in STAYING..STAYING + ENDED {
            timers.insert(DeadlineToken::new(n), at(n));
            // The deadline ended: the turn that ended it drops the timers
            // nothing waits for, then reads the earliest.
            timers.drop_ended(BOUND, |token| token.get() < STAYING);
            assert_eq!(timers.earliest(), Some(at(0)));
        }
        let each = (visits() - before) / ENDED;
        println!("timers visited by one ended deadline among {STAYING}: {each}");
        assert!(
            each <= 2,
            "one ended deadline visited {each} timers among {STAYING} others"
        );
        timers.drop_ended(0, |token| token.get() < STAYING);
        assert_eq!(timers.len(), usize::try_from(STAYING).unwrap());
    }
}
