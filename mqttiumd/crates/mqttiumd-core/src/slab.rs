//! Fixed-capacity stable-index slab and inline small index set for `Owner`.
//!
//! Both structures are `no_std + alloc`, `#![forbid(unsafe_code)]`, and
//! strictly deterministic.

use alloc::vec::Vec;
use core::ops::{Index, IndexMut};

use crate::contract::capacity::AllocationFailed;

/// Fixed-capacity slab with O(1) LIFO free-list reuse and stable indices.
///
/// Removing an element never relocates any other element, eliminating
/// swap-remove copies and secondary-index fixups on hot transitions.
#[derive(Debug)]
pub(crate) struct BoundedSlab<T> {
    entries: Vec<Option<T>>,
    free: Vec<u32>,
    len: usize,
    capacity: usize,
}

impl<T> BoundedSlab<T> {
    /// The bytes reserved for each entry.
    pub(crate) const ROW: usize = size_of::<Option<T>>() + size_of::<u32>();

    /// Reserves storage for up to `capacity` entries up front.
    pub(crate) fn with_capacity(capacity: usize) -> Result<Self, AllocationFailed> {
        if u32::try_from(capacity).is_err() {
            return Err(AllocationFailed);
        }
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .map_err(|_| AllocationFailed)?;
        let mut free = Vec::new();
        free.try_reserve_exact(capacity)
            .map_err(|_| AllocationFailed)?;
        Ok(Self {
            entries,
            free,
            len: 0,
            capacity,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn get(&self, index: usize) -> Option<&T> {
        self.entries.get(index).and_then(Option::as_ref)
    }

    pub(crate) fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        self.entries.get_mut(index).and_then(Option::as_mut)
    }

    /// Inserts the value `make` builds, once a place for it is known:
    /// nothing fails between its construction and its place, so it is
    /// written there without a copy of the whole row. `Err` when full.
    #[inline]
    pub(crate) fn insert_with(&mut self, make: impl FnOnce() -> T) -> Result<usize, ()> {
        if let Some(idx) = self.free.pop() {
            let idx = idx as usize;
            self.entries[idx] = Some(make());
            self.len += 1;
            return Ok(idx);
        }
        if self.entries.len() >= self.capacity {
            return Err(());
        }
        let idx = self.entries.len();
        self.entries.push(Some(make()));
        self.len += 1;
        Ok(idx)
    }

    pub(crate) fn insert(&mut self, value: T) -> Result<usize, T> {
        if let Some(idx) = self.free.pop() {
            let idx = idx as usize;
            self.entries[idx] = Some(value);
            self.len += 1;
            return Ok(idx);
        }
        if self.entries.len() >= self.capacity {
            return Err(value);
        }
        let idx = self.entries.len();
        self.entries.push(Some(value));
        self.len += 1;
        Ok(idx)
    }

    /// Drops the entry at `index` in place and frees its slot; `false`
    /// when the slot is empty. Nothing is moved out: the owner's rows are
    /// several hundred bytes and their callers keep none of them.
    pub(crate) fn discard(&mut self, index: usize) -> bool {
        let Some(slot) = self.entries.get_mut(index) else {
            return false;
        };
        if slot.is_none() {
            return false;
        }
        *slot = None;
        self.len -= 1;
        if self.len == 0 {
            self.entries.clear();
            self.free.clear();
        } else {
            self.free.push(index as u32);
        }
        true
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &T)> + '_ {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| slot.as_ref().map(|v| (i, v)))
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &T> + '_ {
        self.entries.iter().filter_map(Option::as_ref)
    }
}

impl<T> Index<usize> for BoundedSlab<T> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        self.entries[index].as_ref().expect("occupied slab entry")
    }
}

impl<T> IndexMut<usize> for BoundedSlab<T> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        self.entries[index].as_mut().expect("occupied slab entry")
    }
}

/// For `proofs/slab`: a slab made from its rows and its list of free places,
/// and the check of what ties them.
#[cfg(kani)]
pub(crate) mod proof {
    use super::*;

    /// The places of the slab.
    pub(crate) const PLACES: usize = 3;

    impl<T: Copy + PartialEq> BoundedSlab<T> {
        /// The slab whose first `made` rows are `rows`, and whose free list is
        /// the first `free_len` of `free`, the last one given first.
        pub(crate) fn from_rows(
            rows: [Option<T>; PLACES],
            made: usize,
            free: [u32; PLACES],
            free_len: usize,
        ) -> Self {
            let mut slab = Self::with_capacity(PLACES).unwrap();
            slab.entries.push(rows[0]);
            slab.entries.push(rows[1]);
            slab.entries.push(rows[2]);
            slab.entries.truncate(made);
            slab.free.push(free[0]);
            slab.free.push(free[1]);
            slab.free.push(free[2]);
            slab.free.truncate(free_len);
            slab.len = made - free_len;
            slab
        }

        /// How many times the free list names `place`.
        fn listed(&self, place: usize) -> usize {
            let named = |at: usize| usize::from(self.free.get(at) == Some(&(place as u32)));
            named(0) + named(1) + named(2)
        }

        /// The free list names each empty row once and nothing else, and the
        /// count is that of the other rows. Neither vector passes the storage
        /// it had from the start.
        pub(crate) fn is_valid(&self) -> bool {
            let made = self.entries.len();
            let empty = |at: usize| usize::from(at < made && self.entries[at].is_none());
            let row = |at: usize| self.listed(at) == empty(at);
            made <= PLACES
                && self.capacity == PLACES
                && self.free.len() == empty(0) + empty(1) + empty(2)
                && self.len == made - self.free.len()
                && row(0)
                && row(1)
                && row(2)
                && self.entries.capacity() == PLACES
                && self.free.capacity() == PLACES
        }
    }
}

const SMALL_SET_INLINE: usize = 8;

/// Inline sorted index set (zero heap allocations for up to 8 active entries
/// per session/window, spilling transparently to a sorted `Vec<usize>` above 8).
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum SmallIndexSet {
    Inline {
        len: u8,
        items: [u32; SMALL_SET_INLINE],
    },
    Large(Vec<usize>),
}

impl Default for SmallIndexSet {
    fn default() -> Self {
        Self::Inline {
            len: 0,
            items: [0; SMALL_SET_INLINE],
        }
    }
}

impl SmallIndexSet {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Large(v) => v.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn insert(&mut self, value: usize) -> bool {
        match self {
            Self::Inline { len, items } => {
                let n = usize::from(*len);
                if let Ok(val32) = u32::try_from(value) {
                    let mut pos = 0;
                    while pos < n {
                        let cur = items[pos];
                        if cur == val32 {
                            return false;
                        }
                        if cur > val32 {
                            break;
                        }
                        pos += 1;
                    }
                    if n < SMALL_SET_INLINE {
                        items.copy_within(pos..n, pos + 1);
                        items[pos] = val32;
                        *len += 1;
                        return true;
                    }
                }
                let mut v = Vec::with_capacity(SMALL_SET_INLINE * 2);
                for &x in &items[..n] {
                    v.push(x as usize);
                }
                let inserted = match v.binary_search(&value) {
                    Ok(_) => false,
                    Err(pos) => {
                        v.insert(pos, value);
                        true
                    }
                };
                *self = Self::Large(v);
                inserted
            }
            Self::Large(v) => match v.binary_search(&value) {
                Ok(_) => false,
                Err(pos) => {
                    v.insert(pos, value);
                    true
                }
            },
        }
    }

    pub(crate) fn remove(&mut self, value: &usize) -> bool {
        match self {
            Self::Inline { len, items } => {
                let Ok(val32) = u32::try_from(*value) else {
                    return false;
                };
                let n = usize::from(*len);
                let mut pos = 0;
                while pos < n {
                    if items[pos] == val32 {
                        items.copy_within((pos + 1)..n, pos);
                        *len -= 1;
                        return true;
                    }
                    if items[pos] > val32 {
                        return false;
                    }
                    pos += 1;
                }
                false
            }
            Self::Large(v) => match v.binary_search(value) {
                Ok(pos) => {
                    v.remove(pos);
                    true
                }
                Err(_) => false,
            },
        }
    }

    /// Adds every index of `other` in one pass over both sets, each entry
    /// written once: an insertion per entry would shift the higher entries
    /// of `self` at each. Returns the entries visited, those of both sets.
    pub(crate) fn merge(&mut self, other: Self) -> usize {
        let visited = self.len() + other.len();
        if other.is_empty() {
            return visited;
        }
        if self.is_empty() {
            *self = other;
            return visited;
        }
        if visited <= SMALL_SET_INLINE {
            for index in other.iter() {
                self.insert(index);
            }
            return visited;
        }
        let mut merged = Vec::with_capacity(visited);
        let mut ours = self.iter().peekable();
        let mut theirs = other.iter().peekable();
        while let (Some(&a), Some(&b)) = (ours.peek(), theirs.peek()) {
            if a <= b {
                merged.push(a);
                ours.next();
                if a == b {
                    theirs.next();
                }
            } else {
                merged.push(b);
                theirs.next();
            }
        }
        merged.extend(ours);
        merged.extend(theirs);
        *self = Self::Large(merged);
        visited
    }

    /// Removes the entries `taken` selects and returns them, in one pass,
    /// both sets in order.
    pub(crate) fn take_where(&mut self, mut taken: impl FnMut(usize) -> bool) -> Self {
        let mut out = Self::default();
        match self {
            Self::Inline { len, items } => {
                let n = usize::from(*len);
                let mut kept: u8 = 0;
                let mut pos = 0;
                while pos < n {
                    let item = items[pos];
                    if taken(item as usize) {
                        out.insert(item as usize);
                    } else {
                        items[usize::from(kept)] = item;
                        kept += 1;
                    }
                    pos += 1;
                }
                *len = kept;
            }
            Self::Large(v) => v.retain(|&index| {
                let take = taken(index);
                if take {
                    out.insert(index);
                }
                !take
            }),
        }
        out
    }

    pub(crate) fn iter(&self) -> SmallIndexIter<'_> {
        match self {
            Self::Inline { len, items } => SmallIndexIter::Inline {
                items: &items[..usize::from(*len)],
                pos: 0,
            },
            Self::Large(v) => SmallIndexIter::Large(v.iter()),
        }
    }
}

/// A [`SmallIndexSet`] whose iteration order is unspecified, for indexes
/// whose every reader is indifferent to order. An inline entry is pushed
/// and swap-removed instead of kept sorted with `copy_within`; above eight
/// entries the set spills to the same sorted `Vec` as [`SmallIndexSet`].
#[derive(Clone, Default, Debug)]
pub(crate) struct UnorderedIndexSet(SmallIndexSet);

impl UnorderedIndexSet {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn insert(&mut self, value: usize) -> bool {
        if let SmallIndexSet::Inline { len, items } = &mut self.0
            && let Ok(val32) = u32::try_from(value)
        {
            let n = usize::from(*len);
            if items[..n].contains(&val32) {
                return false;
            }
            if n < SMALL_SET_INLINE {
                items[n] = val32;
                *len += 1;
                return true;
            }
            let mut v = Vec::with_capacity(SMALL_SET_INLINE * 2);
            v.extend(items[..n].iter().map(|&x| x as usize));
            v.sort_unstable();
            self.0 = SmallIndexSet::Large(v);
        }
        self.0.insert(value)
    }

    pub(crate) fn remove(&mut self, value: &usize) -> bool {
        match &mut self.0 {
            SmallIndexSet::Inline { len, items } => {
                let Ok(val32) = u32::try_from(*value) else {
                    return false;
                };
                let n = usize::from(*len);
                let Some(pos) = items[..n].iter().position(|&x| x == val32) else {
                    return false;
                };
                items[pos] = items[n - 1];
                *len -= 1;
                true
            }
            SmallIndexSet::Large(_) => self.0.remove(value),
        }
    }

    #[inline]
    pub(crate) fn iter(&self) -> SmallIndexIter<'_> {
        self.0.iter()
    }
}

impl<'a> IntoIterator for &'a UnorderedIndexSet {
    type Item = usize;
    type IntoIter = SmallIndexIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl IntoIterator for UnorderedIndexSet {
    type Item = usize;
    type IntoIter = SmallIndexIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

pub(crate) enum SmallIndexIter<'a> {
    Inline { items: &'a [u32], pos: usize },
    Large(core::slice::Iter<'a, usize>),
}

impl Iterator for SmallIndexIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline { items, pos } => {
                let &item = items.get(*pos)?;
                *pos += 1;
                Some(item as usize)
            }
            Self::Large(iter) => iter.next().copied(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Inline { items, pos } => {
                let rem = items.len().saturating_sub(*pos);
                (rem, Some(rem))
            }
            Self::Large(iter) => iter.size_hint(),
        }
    }
}

impl<'a> IntoIterator for &'a SmallIndexSet {
    type Item = usize;
    type IntoIter = SmallIndexIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub(crate) enum SmallIndexIntoIter {
    Inline {
        items: [u32; SMALL_SET_INLINE],
        pos: usize,
        len: usize,
    },
    Large(alloc::vec::IntoIter<usize>),
}

impl Iterator for SmallIndexIntoIter {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline { items, pos, len } => {
                if *pos >= *len {
                    return None;
                }
                let item = items[*pos] as usize;
                *pos += 1;
                Some(item)
            }
            Self::Large(iter) => iter.next(),
        }
    }
}

impl IntoIterator for SmallIndexSet {
    type Item = usize;
    type IntoIter = SmallIndexIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Inline { len, items } => SmallIndexIntoIter::Inline {
                items,
                pos: 0,
                len: usize::from(len),
            },
            Self::Large(v) => SmallIndexIntoIter::Large(v.into_iter()),
        }
    }
}

#[cfg(test)]
mod test_support {
    use super::*;

    impl<T> BoundedSlab<T> {
        pub(crate) fn to_vec(&self) -> Vec<T>
        where
            T: Clone,
        {
            self.values().cloned().collect()
        }

        /// The former removal by value, kept as the reference `discard`
        /// is compared with.
        pub(crate) fn remove(&mut self, index: usize) -> Option<T> {
            let removed = self.entries.get_mut(index)?.take()?;
            self.len -= 1;
            if self.len == 0 {
                self.entries.clear();
                self.free.clear();
            } else {
                self.free.push(index as u32);
            }
            Some(removed)
        }

        pub(crate) fn last_mut(&mut self) -> Option<&mut T> {
            self.entries.iter_mut().rev().find_map(Option::as_mut)
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_merge_is_the_union_in_order_and_visits_both_sets_once() {
        let set = |items: &[usize]| {
            let mut set = SmallIndexSet::default();
            for &item in items {
                set.insert(item);
            }
            set
        };
        let low: alloc::vec::Vec<usize> = (0..20).collect();
        let high: alloc::vec::Vec<usize> = (20..40).collect();
        let odd: alloc::vec::Vec<usize> = (0..40).filter(|i| i % 2 == 1).collect();
        for (ours, theirs) in [
            (&[][..], &[3, 1][..]),
            (&[3, 1][..], &[][..]),
            (&[1, 5][..], &[2, 5, 9][..]),
            (&low[..], &high[..]),
            (&high[..], &low[..]),
            (&low[..], &odd[..]),
            (&[7][..], &high[..]),
            (&[usize::MAX, 4][..], &[2, 3][..]),
        ] {
            let mut merged = set(ours);
            let visited = merged.merge(set(theirs));
            let mut model = alloc::collections::BTreeSet::new();
            model.extend(ours.iter().copied());
            model.extend(theirs.iter().copied());
            assert_eq!(visited, ours.len() + theirs.len());
            assert_eq!(
                merged.iter().collect::<alloc::vec::Vec<_>>(),
                model.into_iter().collect::<alloc::vec::Vec<_>>(),
                "{ours:?} {theirs:?}"
            );
        }
    }

    #[test]
    fn taking_entries_keeps_both_parts_in_order() {
        for count in [0, 5, 8, 9, 40] {
            let mut set = SmallIndexSet::default();
            for item in (0..count).rev() {
                set.insert(item);
            }
            let taken = set.take_where(|item| item % 3 == 0);
            assert_eq!(
                taken.iter().collect::<alloc::vec::Vec<_>>(),
                (0..count)
                    .filter(|i| i % 3 == 0)
                    .collect::<alloc::vec::Vec<_>>()
            );
            assert_eq!(
                set.iter().collect::<alloc::vec::Vec<_>>(),
                (0..count)
                    .filter(|i| i % 3 != 0)
                    .collect::<alloc::vec::Vec<_>>()
            );
        }
    }

    #[test]
    fn an_unordered_set_is_a_set_inline_and_spilled() {
        let mut set = UnorderedIndexSet::default();
        let mut model = alloc::collections::BTreeSet::new();
        let mut seed = 0x9e37_79b9_u32;
        for step in 0..4000 {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            // Mostly few values, so the set crosses eight entries both ways.
            let value = (seed % if step < 3000 { 12 } else { 40 }) as usize;
            if seed & 0x100 == 0 {
                assert_eq!(set.insert(value), model.insert(value), "step {step}");
            } else {
                assert_eq!(set.remove(&value), model.remove(&value), "step {step}");
            }
            let mut seen: Vec<usize> = set.iter().collect();
            seen.sort_unstable();
            assert_eq!(
                seen,
                model.iter().copied().collect::<Vec<_>>(),
                "step {step}"
            );
            assert_eq!(set.len(), model.len());
            assert_eq!(set.is_empty(), model.is_empty());
        }
        let mut owned: Vec<usize> = set.into_iter().collect();
        owned.sort_unstable();
        assert_eq!(owned, model.into_iter().collect::<Vec<_>>());
    }

    use super::*;
    use alloc::rc::Rc;

    fn state<T>(slab: &BoundedSlab<T>) -> (usize, usize, Vec<u32>) {
        (slab.len, slab.entries.len(), slab.free.clone())
    }

    /// `discard` leaves the slab exactly as `remove` does: the same length,
    /// free list and reuse order, the storage reset once empty, and the
    /// value dropped.
    #[test]
    fn discard_leaves_the_slab_as_remove_does_and_drops_the_value() {
        let token = Rc::new(());
        let mut by_remove = BoundedSlab::with_capacity(4).unwrap();
        let mut by_discard = BoundedSlab::with_capacity(4).unwrap();
        for _ in 0..3 {
            by_remove.insert(Rc::clone(&token)).unwrap();
            by_discard.insert(Rc::clone(&token)).unwrap();
        }
        assert_eq!(Rc::strong_count(&token), 7);
        for index in [1, 0] {
            assert!(by_remove.remove(index).is_some());
            assert!(by_discard.discard(index));
            assert_eq!(state(&by_remove), state(&by_discard));
        }
        assert_eq!(Rc::strong_count(&token), 3);
        assert!(by_remove.remove(1).is_none());
        assert!(!by_discard.discard(1));
        assert!(!by_discard.discard(9));
        assert_eq!(state(&by_remove), state(&by_discard));
        assert_eq!(by_remove.insert(Rc::clone(&token)).unwrap(), 0);
        assert_eq!(by_discard.insert(Rc::clone(&token)).unwrap(), 0);
        for index in [0, 2] {
            assert!(by_remove.remove(index).is_some());
            assert!(by_discard.discard(index));
        }
        assert_eq!(state(&by_discard), (0, 0, Vec::new()));
        assert_eq!(state(&by_remove), state(&by_discard));
        assert_eq!(Rc::strong_count(&token), 1);
        assert_eq!(by_discard.insert(Rc::clone(&token)).unwrap(), 0);
    }
}
