//! The core's deadline timers, by token, with their earliest instant
//! kept beside them (`Timers::earliest`), so that a wait does not scan
//! the map for it.
//!
//! An insertion tightens the kept instant; a removal or a replacement
//! keeps it when the instant removed was later than it, and records an
//! empty map as such; every other change (a removal of the earliest, a
//! retain, a mutable visit) forgets it, and the next read scans the map
//! once and keeps the result. A forgotten instant is never read stale: the
//! read that follows a change rescans.
use mqttiumd_contract::ids::DeadlineToken;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::btree_map;
use std::time::Instant;

#[derive(Default)]
pub(crate) struct Timers {
    map: BTreeMap<DeadlineToken, Instant>,
    /// The earliest instant of `map`, `None` while unknown (`Some(None)`:
    /// no timer).
    earliest: Cell<Option<Option<Instant>>>,
}

impl Timers {
    /// The earliest instant armed, if any.
    #[inline]
    pub(crate) fn earliest(&self) -> Option<Instant> {
        if let Some(earliest) = self.earliest.get() {
            return earliest;
        }
        self.rescan()
    }

    #[cold]
    #[inline(never)]
    fn rescan(&self) -> Option<Instant> {
        super::note_end_visited(self.map.len());
        let earliest = self.map.values().min().copied();
        self.earliest.set(Some(earliest));
        earliest
    }

    #[inline]
    fn forget(&mut self) {
        self.earliest.set(None);
    }

    #[inline]
    pub(crate) fn insert(&mut self, token: DeadlineToken, at: Instant) -> Option<Instant> {
        let replaced = self.map.insert(token, at);
        match (replaced, self.earliest.get()) {
            (_, None) => {}
            // The replaced instant was the earliest, or tied with it.
            (Some(old), Some(Some(earliest))) if old <= earliest => self.forget(),
            (_, Some(earliest)) => self
                .earliest
                .set(Some(Some(earliest.map_or(at, |earliest| earliest.min(at))))),
        }
        replaced
    }

    #[inline]
    pub(crate) fn remove(&mut self, token: &DeadlineToken) -> Option<Instant> {
        let removed = self.map.remove(token);
        #[cfg(test)]
        if super::wait_bound::PLANTED.with(std::cell::Cell::get)
            == super::wait_bound::Planted::RemovedTimerKept
        {
            return removed;
        }
        if let Some(removed) = removed {
            if self.map.is_empty() {
                self.earliest.set(Some(None));
            } else if self
                .earliest
                .get()
                .is_some_and(|earliest| earliest.is_none_or(|earliest| removed <= earliest))
            {
                // The earliest, or tied with it.
                self.forget();
            }
        }
        removed
    }

    pub(crate) fn retain(&mut self, keep: impl FnMut(&DeadlineToken, &mut Instant) -> bool) {
        super::note_end_visited(self.map.len());
        self.forget();
        self.map.retain(keep);
    }

    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.map.clear();
        self.earliest.set(Some(None));
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, token: &DeadlineToken) -> bool {
        self.map.contains_key(token)
    }

    pub(crate) fn iter(&self) -> btree_map::Iter<'_, DeadlineToken, Instant> {
        self.map.iter()
    }

    #[cfg(test)]
    pub(crate) fn keys(&self) -> btree_map::Keys<'_, DeadlineToken, Instant> {
        self.map.keys()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn values(&self) -> btree_map::Values<'_, DeadlineToken, Instant> {
        self.map.values()
    }

    /// Instants changed through it are read again at the next
    /// `earliest`.
    #[cfg(test)]
    pub(crate) fn values_mut(&mut self) -> btree_map::ValuesMut<'_, DeadlineToken, Instant> {
        self.forget();
        self.map.values_mut()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// After every insertion, replacement and removal of a sequence that
    /// removes and replaces the earliest, a later one and ties, the kept
    /// earliest is the minimum of the map.
    #[test]
    fn the_kept_earliest_is_the_minimum_after_every_change() {
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let token = DeadlineToken::new;
        let mut timers = Timers::default();
        let check = |timers: &Timers, step: &str| {
            assert_eq!(
                timers.earliest(),
                timers.map.values().min().copied(),
                "after {step}"
            );
        };
        let steps: [(&str, u64, Option<u64>); 12] = [
            ("insert 1 at 30", 1, Some(30)),
            ("insert 2 at 10", 2, Some(10)),
            ("insert 3 at 10 (tie)", 3, Some(10)),
            ("remove 2 (tied earliest)", 2, None),
            ("remove 1 (later)", 1, None),
            ("insert 4 at 50", 4, Some(50)),
            ("replace 3 later, at 60", 3, Some(60)),
            ("replace 4 earlier, at 5", 4, Some(5)),
            ("replace 3 at 70 (not the earliest)", 3, Some(70)),
            ("remove 4 (earliest)", 4, None),
            ("remove 3 (last)", 3, None),
            ("insert 5 at 20 into the empty map", 5, Some(20)),
        ];
        for (step, raw, instant) in steps {
            match instant {
                Some(ms) => {
                    timers.insert(token(raw), at(ms));
                }
                None => {
                    timers.remove(&token(raw));
                }
            }
            check(&timers, step);
            // A second read, from the kept instant.
            check(&timers, step);
        }
    }

    /// Deadlines armed one after the other, each ended before the next one
    /// while earlier ones stay: no turn visits those that stay.
    #[test]
    fn a_deadline_that_ends_visits_no_other() {
        const STAYING: u64 = 500;
        const ENDED: u64 = 1_000;
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let mut timers = Timers::default();
        for n in 0..STAYING {
            timers.insert(DeadlineToken::new(n), at(n));
        }
        let visits = || super::super::END_VISITED.with(Cell::get);
        let before = visits();
        for n in STAYING..STAYING + ENDED {
            timers.insert(DeadlineToken::new(n), at(n));
            // The deadline ended: the turn that ended it drops the timers
            // nothing waits for, then reads the earliest.
            timers.retain(|token, _| token.get() < STAYING);
            assert_eq!(timers.earliest(), Some(at(0)));
        }
        let each = (visits() - before) / ENDED;
        println!("timers visited by one ended deadline among {STAYING}: {each}");
        assert!(
            each <= 2,
            "one ended deadline visited {each} timers among {STAYING} others"
        );
        assert_eq!(timers.len(), usize::try_from(STAYING).unwrap());
    }
}
