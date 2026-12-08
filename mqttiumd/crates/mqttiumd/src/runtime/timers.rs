//! The core's deadline timers, by token, with their earliest instant
//! kept beside them (`Timers::earliest`), so that a wait does not scan
//! the map for it.
//!
//! An insertion tightens the kept instant; every other change (a
//! removal, a retain, a mutable visit) forgets it, and the next read
//! scans the map once and keeps the result. A forgotten instant is never
//! read stale: the read that follows a change rescans.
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
            // A replaced instant may have been the earliest.
            (Some(_), _) => self.forget(),
            (None, Some(earliest)) => self
                .earliest
                .set(Some(Some(earliest.map_or(at, |earliest| earliest.min(at))))),
            (None, None) => {}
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
        if removed.is_some() {
            self.forget();
        }
        removed
    }

    pub(crate) fn retain(&mut self, keep: impl FnMut(&DeadlineToken, &mut Instant) -> bool) {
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
