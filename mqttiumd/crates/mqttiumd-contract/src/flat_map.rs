//! Deterministic open-addressed hash map (`FlatMap`), set (`FlatSet`), and
//! prefix-stripped active-scope map (`ScopedFlatMap`).
//!
//! A `FlatMap` is one table: when it doubles, every entry moves. A
//! `SegmentedMap` is several, each of which doubles alone, for the maps a
//! limit of the operator may let grow past a few thousand entries. Its
//! `Layout` says whether they are large tables or many small ones.
//!
//! Designed strictly for `#![no_std]` + `alloc` + `#![forbid(unsafe_code)]`
//! point-lookup tables inside the pure core, runtime, and in-memory store:
//! - Uses a deterministic Fibonacci multiply-shift mixer (zero randomness, zero
//!   `std`).
//! - Uses backward-shift deletion instead of tombstones so high-churn steady-
//!   state tables (in-flight slots, deliveries, frames, obligations) never
//!   degrade or allocate after warm-up.
//! - Its iteration order is that of the table, not of the keys: a reader
//!   whose output depends on order sorts what it reads, and a table that
//!   needs range queries stays in `BTreeMap` / `ScopedMap`.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;

use crate::ids::{
    ConnectionGeneration, ConnectionKey, DeadlineToken, DeliveryId, EffectId, EffectSeq,
    InboundPacketId, OperationId, OperationSeq, OutboundPacketId, PayloadId, PayloadSeq,
    PublicationId, PublicationSeq, SessionId,
};
use crate::scoped_map::ScopedKey;

mod part;
use part::Part;

const MIN_CAPACITY: usize = 16;

/// Deterministic 64-bit Fibonacci mixer (2 instructions on ARM64: `mul` +
/// shifted `eor`, zero collisions on sequential IDs in power-of-two tables).
fn mix64(x: u64) -> u64 {
    let h = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    h ^ (h >> 32)
}

fn combine64(a: u64, b: u64) -> u64 {
    let h = a.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ b.wrapping_mul(0x517c_c1b7_2722_0a95);
    h ^ (h >> 32)
}

/// Monotonically increasing integer key eligible for direct-indexed ring lookup
/// in [`SeqMap`].
pub trait SeqKey: FlatKey {
    fn seq_u64(self) -> u64;
}

impl SeqKey for u64 {
    fn seq_u64(self) -> u64 {
        self
    }
}

impl SeqKey for usize {
    fn seq_u64(self) -> u64 {
        self as u64
    }
}

impl SeqKey for SessionId {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for ConnectionGeneration {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for DeadlineToken {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for OperationSeq {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for PublicationSeq {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for PayloadSeq {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for EffectSeq {
    fn seq_u64(self) -> u64 {
        self.get()
    }
}

impl SeqKey for (PublicationSeq, u32) {
    fn seq_u64(self) -> u64 {
        self.0
            .get()
            .wrapping_add(u64::from(self.1).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }
}

/// A compact `Copy + Eq` key with a deterministic 64-bit hash.
pub trait FlatKey: Copy + Eq {
    fn flat_hash(self) -> u64;

    /// What chooses the table of the key in a map [`InParts`]: keys of one
    /// block are in one table. A number gives the block of 64 consecutive
    /// numbers it is in, so that those worked on together are held together;
    /// any other key its hash.
    fn block(self) -> u64 {
        self.flat_hash()
    }
}

/// A block is two to the power of this consecutive numbers.
const BLOCK_BITS: u32 = 6;

/// The block of a number. Those of a run of 2^20 numbers follow one another,
/// which a multiplication spreads evenly (`SegmentedMap::at`). The hash of the
/// run keeps numbers at a distance from one another, one in 832,040 for
/// example, from gathering in a few tables.
fn block_of(number: u64) -> u64 {
    (number >> BLOCK_BITS).wrapping_add(mix64(number >> 20))
}

impl FlatKey for u64 {
    fn flat_hash(self) -> u64 {
        mix64(self)
    }

    fn block(self) -> u64 {
        block_of(self)
    }
}

impl FlatKey for usize {
    fn flat_hash(self) -> u64 {
        mix64(self as u64)
    }

    fn block(self) -> u64 {
        block_of(self as u64)
    }
}

impl FlatKey for SessionId {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for ConnectionGeneration {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for DeadlineToken {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for OperationSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for PublicationSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for PayloadSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for EffectSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }

    fn block(self) -> u64 {
        block_of(self.get())
    }
}

impl FlatKey for InboundPacketId {
    fn flat_hash(self) -> u64 {
        mix64(u64::from(self.get()))
    }
}

impl FlatKey for OutboundPacketId {
    fn flat_hash(self) -> u64 {
        mix64(u64::from(self.get()))
    }
}

impl FlatKey for ConnectionKey {
    fn flat_hash(self) -> u64 {
        combine64(self.session.get(), self.generation.get())
    }
}

impl FlatKey for (SessionId, InboundPacketId) {
    fn flat_hash(self) -> u64 {
        combine64(self.0.get(), u64::from(self.1.get()))
    }

    fn block(self) -> u64 {
        combine64(self.0.get(), u64::from(self.1.get()) >> BLOCK_BITS)
    }
}

impl FlatKey for (SessionId, OutboundPacketId) {
    fn flat_hash(self) -> u64 {
        combine64(self.0.get(), u64::from(self.1.get()))
    }
}

impl FlatKey for (SessionId, ConnectionGeneration) {
    fn flat_hash(self) -> u64 {
        combine64(self.0.get(), self.1.get())
    }
}

impl FlatKey for (ConnectionKey, OutboundPacketId) {
    fn flat_hash(self) -> u64 {
        combine64(
            self.0.generation.get(),
            self.0.session.get().wrapping_shl(16) ^ u64::from(self.1.get()),
        )
    }
}

impl FlatKey for (PublicationSeq, u32) {
    fn flat_hash(self) -> u64 {
        combine64(self.0.get(), u64::from(self.1))
    }

    /// Each of the first 64 indexes has blocks of its own, one for 64
    /// consecutive publications; beyond, 64 indexes of one publication are a
    /// block.
    fn block(self) -> u64 {
        let index = u64::from(self.1);
        if index >> BLOCK_BITS == 0 {
            block_of(self.0.get()).wrapping_add(index << 40)
        } else {
            combine64(self.0.get(), index >> BLOCK_BITS)
        }
    }
}

impl FlatKey for OperationId {
    fn flat_hash(self) -> u64 {
        combine64(
            self.sequence().get(),
            self.epoch().get() ^ self.owner().get().wrapping_shl(32),
        )
    }
}

impl FlatKey for PublicationId {
    fn flat_hash(self) -> u64 {
        combine64(
            self.sequence().get(),
            self.epoch().get() ^ self.owner().get().wrapping_shl(32),
        )
    }
}

impl FlatKey for PayloadId {
    fn flat_hash(self) -> u64 {
        combine64(
            self.sequence().get(),
            self.epoch().get() ^ self.owner().get().wrapping_shl(32),
        )
    }
}

impl FlatKey for DeliveryId {
    fn flat_hash(self) -> u64 {
        combine64(self.publication.sequence().get(), u64::from(self.index))
    }
}

impl FlatKey for EffectId {
    fn flat_hash(self) -> u64 {
        combine64(
            self.sequence.get(),
            self.epoch.get() ^ self.owner.get().wrapping_shl(32),
        )
    }
}

/// Deterministic open-addressed hash map using linear probing and
/// backward-shift deletion (zero tombstones, zero steady-state allocations).
#[derive(Clone, Debug)]
pub struct FlatMap<K: FlatKey, V> {
    slots: Vec<Option<(K, V)>>,
    len: usize,
}

impl<K: FlatKey, V> Default for FlatMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: FlatKey, V> FlatMap<K, V> {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The places a walk (`iter`, `keys`, `values`) visits: the capacity
    /// the table grew to, whatever it holds now.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    pub fn clear(&mut self) {
        if self.len != 0 {
            for slot in &mut self.slots {
                *slot = None;
            }
            self.len = 0;
        }
    }

    #[cold]
    #[inline(never)]
    fn resize(&mut self, min_cap: usize) {
        let new_cap = min_cap.max(MIN_CAPACITY).next_power_of_two();
        let mask = new_cap - 1;
        let mut new_slots: Vec<Option<(K, V)>> = Vec::with_capacity(new_cap);
        new_slots.resize_with(new_cap, || None);
        for (k, v) in self.slots.drain(..).flatten() {
            let mut idx = (k.flat_hash() as usize) & mask;
            while new_slots[idx].is_some() {
                idx = (idx + 1) & mask;
            }
            new_slots[idx] = Some((k, v));
        }
        self.slots = new_slots;
    }

    #[inline]
    fn ensure_capacity_for_insert(&mut self) {
        let cap = self.slots.len();
        if cap == 0 {
            self.resize(MIN_CAPACITY);
        } else if (self.len + 1) * 2 > cap {
            self.resize(cap * 2);
        }
    }

    #[inline]
    fn find_slot(&self, hash: u64, key: K) -> Option<usize> {
        let cap = self.slots.len();
        if cap == 0 || self.len == 0 {
            return None;
        }
        let mask = cap - 1;
        let mut idx = (hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Some((k, _)) if *k == key => return Some(idx),
                Some(_) => idx = (idx + 1) & mask,
                None => return None,
            }
        }
    }

    /// The place of a key by its hash. Past the end where the table has no
    /// place yet.
    #[inline]
    fn home(&self, hash: u64) -> usize {
        (hash as usize) & self.slots.len().wrapping_sub(1)
    }

    /// The value of `key`, read where it is found: mostly at its own place.
    #[inline]
    fn find(&self, hash: u64, key: K) -> Option<&V> {
        let home = self.home(hash);
        match self.slots.get(home)? {
            Some((k, v)) if *k == key => Some(v),
            Some(_) => self.find_further(home, key),
            None => None,
        }
    }

    #[inline]
    fn find_mut(&mut self, hash: u64, key: K) -> Option<&mut V> {
        let home = self.home(hash);
        let (k, _) = self.slots.get(home)?.as_ref()?;
        if *k == key {
            self.slots.get_mut(home)?.as_mut().map(|(_, v)| v)
        } else {
            self.find_further_mut(home, key)
        }
    }

    #[inline]
    fn take(&mut self, hash: u64, key: K) -> Option<V> {
        let home = self.home(hash);
        let (k, _) = self.slots.get(home)?.as_ref()?;
        if *k == key {
            self.take_at(home)
        } else {
            let at = self.further(home, key)?;
            self.take_at(at)
        }
    }

    /// Whether the table doubles before it takes one more key, as number
    /// `at` of two to the power of `bits`. The first table does at 17/32 of
    /// its places, the last one close to 19/32. Keys that fill the tables
    /// evenly, as those of a counter do, then double them one after the
    /// other; and a map filled to its limit, whose tables are half full on
    /// average, has as many places as a single table.
    #[inline]
    fn is_full(&self, at: usize, bits: u32) -> bool {
        let places = self.slots.len();
        let margin = places.wrapping_mul(at).wrapping_shr(bits);
        // In 32nds of the places.
        let most = places.wrapping_mul(17).wrapping_add(margin.wrapping_mul(2));
        self.len.wrapping_mul(32) >= most
    }

    // Past `home`, which another key holds.
    #[cold]
    #[inline(never)]
    fn find_further(&self, home: usize, key: K) -> Option<&V> {
        let (_, v) = self.slots[self.further(home, key)?].as_ref()?;
        Some(v)
    }

    #[cold]
    #[inline(never)]
    fn find_further_mut(&mut self, home: usize, key: K) -> Option<&mut V> {
        let at = self.further(home, key)?;
        self.slots[at].as_mut().map(|(_, v)| v)
    }

    fn further(&self, home: usize, key: K) -> Option<usize> {
        let mask = self.slots.len() - 1;
        let mut idx = (home + 1) & mask;
        loop {
            match &self.slots[idx] {
                Some((k, _)) if *k == key => return Some(idx),
                Some(_) => idx = (idx + 1) & mask,
                None => return None,
            }
        }
    }

    /// The places a lookup of `key` visits, the last one included: its own,
    /// or the empty one that shows it is absent. None in a table that never
    /// held anything.
    #[must_use]
    pub fn visited(&self, key: &K) -> usize {
        let Some(mask) = self.slots.len().checked_sub(1) else {
            return 0;
        };
        let home = (key.flat_hash() as usize) & mask;
        let mut visited = 1;
        while matches!(&self.slots[(home + visited - 1) & mask], Some((k, _)) if k != key) {
            visited += 1;
        }
        visited
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        self.find_slot(key.flat_hash(), *key).is_some()
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        let idx = self.find_slot(key.flat_hash(), *key)?;
        self.slots[idx].as_ref().map(|(_, v)| v)
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let idx = self.find_slot(key.flat_hash(), *key)?;
        self.slots[idx].as_mut().map(|(_, v)| v)
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.ensure_capacity_for_insert();
        self.place(key.flat_hash(), key, value)
    }

    /// `insert`, in a table that has room.
    #[inline]
    fn place(&mut self, hash: u64, key: K, value: V) -> Option<V> {
        let mask = self.slots.len() - 1;
        let mut idx = (hash as usize) & mask;
        loop {
            match &mut self.slots[idx] {
                Some((k, v)) if *k == key => {
                    return Some(core::mem::replace(v, value));
                }
                Some(_) => idx = (idx + 1) & mask,
                slot @ None => {
                    *slot = Some((key, value));
                    self.len += 1;
                    return None;
                }
            }
        }
    }

    #[inline]
    pub fn get_or_insert_with(&mut self, key: K, f: impl FnOnce() -> V) -> &mut V {
        self.ensure_capacity_for_insert();
        self.place_with(key.flat_hash(), key, f)
    }

    /// `get_or_insert_with`, in a table that has room.
    #[inline]
    fn place_with(&mut self, hash: u64, key: K, f: impl FnOnce() -> V) -> &mut V {
        let mask = self.slots.len() - 1;
        let mut idx = (hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Some((k, _)) if *k == key => break,
                Some(_) => idx = (idx + 1) & mask,
                None => {
                    self.slots[idx] = Some((key, f()));
                    self.len += 1;
                    break;
                }
            }
        }
        match &mut self.slots[idx] {
            Some((_, v)) => v,
            None => unreachable_slot(),
        }
    }

    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        self.get_or_insert_with(key, V::default)
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let idx = self.find_slot(key.flat_hash(), *key)?;
        self.take_at(idx)
    }

    #[inline]
    fn take_at(&mut self, idx: usize) -> Option<V> {
        let removed = self.slots[idx].take().map(|(_, v)| v);
        self.len -= 1;
        // At the load the map keeps, the next place is mostly empty and
        // nothing moves back.
        let mask = self.slots.len() - 1;
        if self.slots[(idx + 1) & mask].is_some() {
            self.backward_shift_from(idx);
        }
        removed
    }

    #[cold]
    #[inline(never)]
    fn backward_shift_from(&mut self, mut hole: usize) {
        let mask = self.slots.len() - 1;
        let mut curr = (hole + 1) & mask;
        while let Some((k, _)) = &self.slots[curr] {
            let home = (k.flat_hash() as usize) & mask;
            let dist_curr = curr.wrapping_sub(home) & mask;
            let dist_hole = hole.wrapping_sub(home) & mask;
            if dist_hole < dist_curr {
                self.slots.swap(hole, curr);
                hole = curr;
            }
            curr = (curr + 1) & mask;
        }
    }

    /// Keeps the entries `f` accepts. `f` sees every entry once.
    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut V) -> bool) {
        if self.len == 0 {
            return;
        }
        // The scan starts after an empty slot, and the table always has
        // one: no run of entries then goes round the place it started, so
        // a removal only moves entries the scan has not reached yet.
        let Some(start) = self.slots.iter().position(Option::is_none) else {
            return;
        };
        let mask = self.slots.len() - 1;
        let mut offset = 1;
        while offset <= mask {
            let i = (start + offset) & mask;
            let keep = match &mut self.slots[i] {
                Some((k, v)) => f(k, v),
                None => true,
            };
            if keep {
                offset += 1;
            } else {
                self.slots[i] = None;
                self.len -= 1;
                // The entry that takes this place, if any, is seen next.
                self.backward_shift_from(i);
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.slots
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, v)| (k, v)))
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> + '_ {
        self.slots
            .iter_mut()
            .filter_map(|slot| slot.as_mut().map(|(k, v)| (&*k, v)))
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> + '_ {
        self.slots
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, _)| k))
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.slots
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(_, v)| v))
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> + '_ {
        self.slots
            .iter_mut()
            .filter_map(|slot| slot.as_mut().map(|(_, v)| v))
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.slots.into_iter().flatten()
    }
}

impl<K: FlatKey + Ord, V: PartialEq> PartialEq<BTreeMap<K, V>> for FlatMap<K, V> {
    fn eq(&self, other: &BTreeMap<K, V>) -> bool {
        self.len == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: PartialEq> PartialEq for FlatMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: Eq> Eq for FlatMap<K, V> {}

impl<K: FlatKey, V> IntoIterator for FlatMap<K, V> {
    type Item = (K, V);
    type IntoIter = core::iter::Flatten<alloc::vec::IntoIter<Option<(K, V)>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.slots.into_iter().flatten()
    }
}

impl<K: FlatKey, V> core::ops::Index<&K> for FlatMap<K, V> {
    type Output = V;

    fn index(&self, key: &K) -> &Self::Output {
        match self.get(key) {
            Some(v) => v,
            None => panic!("flat_map key not found"),
        }
    }
}

#[cold]
#[inline(never)]
fn unreachable_slot() -> ! {
    panic!("flat_map slot populated above")
}

/// Deterministic open-addressed hash set backed by [`FlatMap`].
#[derive(Clone, Debug)]
pub struct FlatSet<K: FlatKey> {
    inner: FlatMap<K, ()>,
}

impl<K: FlatKey> Default for FlatSet<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: FlatKey> FlatSet<K> {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            inner: FlatMap::new(),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// The places a walk (`iter`) visits: the capacity the set grew to,
    /// whatever it holds now.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.inner.slots()
    }

    pub fn clear(&mut self) {
        self.inner.clear();
    }

    #[must_use]
    pub fn contains(&self, key: &K) -> bool {
        self.inner.contains_key(key)
    }

    pub fn insert(&mut self, key: K) -> bool {
        self.inner.insert(key, ()).is_none()
    }

    pub fn remove(&mut self, key: &K) -> bool {
        self.inner.remove(key).is_some()
    }

    pub fn iter(&self) -> impl Iterator<Item = &K> + '_ {
        self.inner.keys()
    }
}

/// The tables a [`SegmentedMap`] is made of, chosen where the map is
/// declared: [`Whole`] or [`InParts`].
pub trait Layout {
    type Table<K: FlatKey, V>: Table<K, V>;
    /// The ring of a [`SeqMap`].
    type Ring<T>: Ring<T>;
    /// The most entries per table, on average, in a map that holds as many
    /// as it was made for, up to a million.
    const TABLE_ENTRIES: usize;
    /// Two to the power of this is the most tables: enough for a million
    /// entries.
    const MAX_TABLE_BITS: u32;

    /// What chooses the table of a key.
    fn chooser<K: FlatKey>(key: K) -> u64;
}

/// Up to 256 tables, chosen by the hash of the key, that keep the places
/// they grew to: a map whose entries come and go allocates nothing.
#[derive(Clone, Copy, Debug)]
pub struct Whole;

/// Up to 4,096 tables, for the maps that may hold many entries for long.
/// The block of a key ([`FlatKey::block`]) chooses its table, so that
/// entries that come and go together do so in a few small tables, already in
/// the caches of the processor. A table gives back the places that removals
/// left: with so many of them, each would otherwise keep those of the most
/// entries it ever held.
///
/// Two maps can share their entries (`share`): a table, or a block of a
/// ring, is copied when one of the two first changes it, and never before.
#[derive(Clone, Copy, Debug)]
pub struct InParts;

impl Layout for Whole {
    type Table<K: FlatKey, V> = FlatMap<K, V>;
    type Ring<T> = Vec<Option<T>>;
    const TABLE_ENTRIES: usize = 4_096;
    const MAX_TABLE_BITS: u32 = 8;

    #[inline]
    fn chooser<K: FlatKey>(key: K) -> u64 {
        key.flat_hash()
    }
}

impl Layout for InParts {
    type Table<K: FlatKey, V> = Part<ShrinkingTable<K, V>>;
    type Ring<T> = Blocks<T>;
    const TABLE_ENTRIES: usize = 256;
    const MAX_TABLE_BITS: u32 = 12;

    #[inline]
    fn chooser<K: FlatKey>(key: K) -> u64 {
        key.block()
    }
}

/// One of the tables of a [`SegmentedMap`].
pub trait Table<K: FlatKey, V>: Default {
    fn map(&self) -> &FlatMap<K, V>;
    /// The table, to change it: it is copied first where it is shared.
    fn map_mut(&mut self) -> &mut FlatMap<K, V>;
    fn into_map(self) -> FlatMap<K, V>;
    /// Whether another map may read it too.
    fn is_shared(&self) -> bool;
    /// Told of the entries just removed.
    fn count_removed(&mut self, entries: usize);
}

impl<K: FlatKey, V> Table<K, V> for FlatMap<K, V> {
    #[inline]
    fn map(&self) -> &FlatMap<K, V> {
        self
    }

    #[inline]
    fn map_mut(&mut self) -> &mut FlatMap<K, V> {
        self
    }

    #[inline]
    fn into_map(self) -> FlatMap<K, V> {
        self
    }

    #[inline]
    fn is_shared(&self) -> bool {
        false
    }

    #[inline]
    fn count_removed(&mut self, _: usize) {}
}

/// A table that shrinks.
#[derive(Clone, Debug)]
pub struct ShrinkingTable<K: FlatKey, V> {
    map: FlatMap<K, V>,
    /// The entries removed since the table last shrank.
    removed: usize,
}

impl<K: FlatKey, V> Default for ShrinkingTable<K, V> {
    fn default() -> Self {
        Self {
            map: FlatMap::new(),
            removed: 0,
        }
    }
}

impl<K: FlatKey, V> Default for Part<ShrinkingTable<K, V>> {
    fn default() -> Self {
        Self::Own(ShrinkingTable::default())
    }
}

impl<K: FlatKey, V> Table<K, V> for Part<ShrinkingTable<K, V>> {
    #[inline]
    fn map(&self) -> &FlatMap<K, V> {
        &self.read().map
    }

    #[inline]
    fn map_mut(&mut self) -> &mut FlatMap<K, V> {
        &mut self.write().map
    }

    fn into_map(self) -> FlatMap<K, V> {
        self.into_inner().map
    }

    #[inline]
    fn is_shared(&self) -> bool {
        self.is_shared()
    }

    #[inline]
    fn count_removed(&mut self, entries: usize) {
        self.write().count_removed(entries);
    }
}

impl<K: FlatKey, V> ShrinkingTable<K, V> {
    /// Shrinks the table once at most a quarter of its places is used and
    /// as many entries were removed, since it last shrank, as are left to
    /// move. A removal then moves one entry on average at most: entries that
    /// come and go do not resize the table at every turn.
    #[inline]
    fn count_removed(&mut self, entries: usize) {
        let places = self.map.slots.len();
        if places > MIN_CAPACITY {
            self.removed += entries;
            if self.map.len * 4 <= places && self.map.len <= self.removed {
                self.shrink();
            }
        }
    }

    /// Halves the places until more than a quarter is used.
    #[cold]
    #[inline(never)]
    fn shrink(&mut self) {
        let mut places = self.map.slots.len();
        while places > MIN_CAPACITY && self.map.len * 4 <= places {
            places /= 2;
        }
        self.map.resize(places);
        self.removed = 0;
    }
}

/// The places of a [`SeqMap`].
pub trait Ring<T>: Sized {
    /// As many empty places: none, or a power of two and 64 at least.
    fn with_places(places: usize) -> Self;
    fn size(&self) -> usize;
    fn place(&self, at: usize) -> &Option<T>;
    /// The place, to change it.
    fn place_mut(&mut self, at: usize) -> &mut Option<T>;
    fn places<'a>(&'a self) -> impl Iterator<Item = &'a Option<T>>
    where
        T: 'a;
    fn places_mut<'a>(&'a mut self) -> impl Iterator<Item = &'a mut Option<T>>
    where
        T: 'a;
    fn into_places(self) -> impl Iterator<Item = Option<T>>;
}

impl<T> Ring<T> for Vec<Option<T>> {
    fn with_places(places: usize) -> Self {
        let mut ring = Self::with_capacity(places);
        ring.resize_with(places, || None);
        ring
    }

    #[inline]
    fn size(&self) -> usize {
        self.len()
    }

    #[inline]
    fn place(&self, at: usize) -> &Option<T> {
        &self[at]
    }

    #[inline]
    fn place_mut(&mut self, at: usize) -> &mut Option<T> {
        &mut self[at]
    }

    fn places<'a>(&'a self) -> impl Iterator<Item = &'a Option<T>>
    where
        T: 'a,
    {
        self.iter()
    }

    fn places_mut<'a>(&'a mut self) -> impl Iterator<Item = &'a mut Option<T>>
    where
        T: 'a,
    {
        self.iter_mut()
    }

    fn into_places(self) -> impl Iterator<Item = Option<T>> {
        self.into_iter()
    }
}

/// A ring in parts of 64 places, each for a block of consecutive numbers.
#[derive(Clone, Debug)]
pub struct Blocks<T>(Vec<Part<Box<[Option<T>]>>>);

const BLOCK_PLACES: usize = 1 << BLOCK_BITS;

impl<T> Ring<T> for Blocks<T> {
    fn with_places(places: usize) -> Self {
        let block = |_| Part::Own((0..BLOCK_PLACES).map(|_| None).collect());
        Self((0..places / BLOCK_PLACES).map(block).collect())
    }

    #[inline]
    fn size(&self) -> usize {
        self.0.len() * BLOCK_PLACES
    }

    #[inline]
    fn place(&self, at: usize) -> &Option<T> {
        &self.0[at / BLOCK_PLACES].read()[at % BLOCK_PLACES]
    }

    #[inline]
    fn place_mut(&mut self, at: usize) -> &mut Option<T> {
        &mut self.0[at / BLOCK_PLACES].write()[at % BLOCK_PLACES]
    }

    fn places<'a>(&'a self) -> impl Iterator<Item = &'a Option<T>>
    where
        T: 'a,
    {
        self.0.iter().flat_map(|block| block.read().iter())
    }

    fn places_mut<'a>(&'a mut self) -> impl Iterator<Item = &'a mut Option<T>>
    where
        T: 'a,
    {
        self.0.iter_mut().flat_map(|block| block.write().iter_mut())
    }

    fn into_places(self) -> impl Iterator<Item = Option<T>> {
        self.0.into_iter().flat_map(Part::into_inner)
    }
}

/// A [`FlatMap`] for more entries than one insertion may move: up to 256
/// tables, their number fixed from the limit of the map when it is made.
/// Each doubles alone, between 17/32 and 19/32 full. A map made for 8,192
/// entries at most has one, whose last doubling moves 4,352 entries. In a
/// larger one, up to a million entries, an insertion moves 2,431 at most
/// where the keys fill the tables evenly. Filled to its limit, a map has the
/// places of a single table. One [`InParts`] has 16 times the tables, each
/// for a 16th of the entries.
#[derive(Clone, Debug)]
pub struct SegmentedMap<K: FlatKey, V, L: Layout = Whole> {
    /// A power of two of them, made at the first insertion.
    tables: Box<[L::Table<K, V>]>,
    len: usize,
    /// The tables are two to the power of this.
    bits: u32,
}

impl<K: FlatKey, V> Default for SegmentedMap<K, V> {
    fn default() -> Self {
        Self::with_limit(0)
    }
}

impl<K: FlatKey, V> SegmentedMap<K, V> {
    /// A map its user keeps at `limit` entries at most. It holds no place
    /// before its first entry.
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self::of_limit(limit)
    }
}

impl<K: FlatKey, V> SegmentedMap<K, V, InParts> {
    /// `with_limit`, for a map in small parts.
    #[must_use]
    pub fn in_parts(limit: usize) -> Self {
        Self::of_limit(limit)
    }

    /// A second map of the same entries. None is copied: each of the two
    /// maps copies a table when it first changes it, unless the other is
    /// gone by then. To read an entry, or to look for one to change or to
    /// remove that the map does not have, copies nothing; `retain`,
    /// `iter_mut` and `values_mut` copy every table.
    #[must_use]
    pub fn share(&mut self) -> Self
    where
        V: Clone,
    {
        Self {
            tables: self.tables.iter_mut().map(Part::share).collect(),
            len: self.len,
            bits: self.bits,
        }
    }
}

impl<K: FlatKey, V, L: Layout> SegmentedMap<K, V, L> {
    fn of_limit(limit: usize) -> Self {
        let bits = if limit <= 2 * L::TABLE_ENTRIES {
            0
        } else {
            let tables = limit.div_ceil(L::TABLE_ENTRIES).next_power_of_two();
            tables.trailing_zeros().min(L::MAX_TABLE_BITS)
        };
        Self {
            tables: Box::default(),
            len: 0,
            bits,
        }
    }

    /// An empty map for as many entries as this one.
    fn emptied(&self) -> Self {
        Self {
            tables: Box::default(),
            len: 0,
            bits: self.bits,
        }
    }

    /// The table of a key among `tables` of them. The hash alone gathers
    /// keys at some distances from one another in a few tables, and its low
    /// bits already choose the place in the table: one more multiplication
    /// separates the two, and spreads successive blocks. The result times
    /// the number of tables, in its high half, is below that number.
    #[inline]
    fn at(key: K, tables: usize) -> usize {
        let spread = L::chooser(key).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (u128::from(spread).wrapping_mul(tables as u128) >> 64) as usize
    }

    #[inline]
    fn table(&self, key: K) -> Option<&FlatMap<K, V>> {
        let at = Self::at(key, self.tables.len());
        self.tables.get(at).map(L::Table::map)
    }

    /// The table of `key`, to change its entry. None where the table is
    /// shared and has no such entry: it is not copied for that.
    #[inline]
    fn table_with(&mut self, key: K) -> Option<&mut L::Table<K, V>> {
        let at = Self::at(key, self.tables.len());
        let table = self.tables.get_mut(at)?;
        if table.is_shared() && !table.map().contains_key(&key) {
            return None;
        }
        Some(table)
    }

    fn tables(&self) -> impl Iterator<Item = &FlatMap<K, V>> {
        self.tables.iter().map(L::Table::map)
    }

    /// Makes room for `key` in its table.
    #[cold]
    #[inline(never)]
    fn make_room(&mut self, key: K) {
        if self.tables.is_empty() {
            self.tables = (0..1usize << self.bits)
                .map(|_| L::Table::default())
                .collect();
        }
        let at = Self::at(key, self.tables.len());
        if let Some(table) = self.tables.get_mut(at) {
            let table = table.map_mut();
            table.resize(table.slots.len() * 2);
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The places a walk (`iter`, `keys`, `values`) visits: the capacity
    /// the tables grew to, whatever they hold now, or in small parts the
    /// present one.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.tables().map(FlatMap::slots).sum()
    }

    /// Removes every entry. The tables keep their places, except those
    /// that are shared.
    pub fn clear(&mut self) {
        for table in &mut self.tables {
            if table.is_shared() {
                *table = L::Table::default();
            } else {
                table.map_mut().clear();
            }
        }
        self.len = 0;
    }

    /// `FlatMap::visited`.
    #[must_use]
    pub fn visited(&self, key: &K) -> usize {
        self.table(*key).map_or(0, |table| table.visited(key))
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        // The sets asked on a hot path are mostly empty.
        self.len != 0 && self.get(key).is_some()
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        self.table(*key)?.find(key.flat_hash(), *key)
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let table = self.table_with(*key)?.map_mut();
        table.find_mut(key.flat_hash(), *key)
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let at = Self::at(key, self.tables.len());
        let table = match self.tables.get_mut(at) {
            Some(table) if !table.map().is_full(at, self.bits) => table.map_mut(),
            _ => {
                self.make_room(key);
                return self.insert(key, value);
            }
        };
        let old = table.place(key.flat_hash(), key, value);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    #[inline]
    pub fn get_or_insert_with(&mut self, key: K, f: impl FnOnce() -> V) -> &mut V {
        let mut at = Self::at(key, self.tables.len());
        if (self.tables.get(at)).is_none_or(|table| table.map().is_full(at, self.bits)) {
            self.make_room(key);
            at = Self::at(key, self.tables.len());
        }
        let table = self.tables[at].map_mut();
        table.place_with(key.flat_hash(), key, || {
            self.len += 1;
            f()
        })
    }

    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        self.get_or_insert_with(key, V::default)
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let table = self.table_with(*key)?;
        let removed = table.map_mut().take(key.flat_hash(), *key)?;
        table.count_removed(1);
        self.len -= 1;
        Some(removed)
    }

    /// Keeps the entries `f` accepts. `f` sees every entry once.
    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut V) -> bool) {
        for table in &mut self.tables {
            let map = table.map_mut();
            let before = map.len;
            map.retain(&mut f);
            let removed = before - map.len;
            table.count_removed(removed);
        }
        self.len = self.tables().map(FlatMap::len).sum();
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.tables().flat_map(FlatMap::iter)
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> + '_ {
        self.tables
            .iter_mut()
            .flat_map(|table| table.map_mut().iter_mut())
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> + '_ {
        self.tables().flat_map(FlatMap::keys)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.tables().flat_map(FlatMap::values)
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> + '_ {
        self.tables
            .iter_mut()
            .flat_map(|table| table.map_mut().values_mut())
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.tables
            .into_iter()
            .flat_map(|table| table.into_map().into_entries())
    }
}

impl<K: FlatKey + Ord, V: PartialEq, L: Layout> PartialEq<BTreeMap<K, V>>
    for SegmentedMap<K, V, L>
{
    fn eq(&self, other: &BTreeMap<K, V>) -> bool {
        self.len == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: PartialEq, L: Layout> PartialEq for SegmentedMap<K, V, L> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: Eq, L: Layout> Eq for SegmentedMap<K, V, L> {}

impl<K: FlatKey, V, L: Layout> core::ops::Index<&K> for SegmentedMap<K, V, L> {
    type Output = V;

    fn index(&self, key: &K) -> &Self::Output {
        match self.get(key) {
            Some(v) => v,
            None => panic!("segmented_map key not found"),
        }
    }
}

/// Deterministic open-addressed hash set backed by [`SegmentedMap`].
#[derive(Clone, Debug)]
pub struct SegmentedSet<K: FlatKey> {
    inner: SegmentedMap<K, ()>,
}

impl<K: FlatKey> Default for SegmentedSet<K> {
    fn default() -> Self {
        Self::with_limit(0)
    }
}

impl<K: FlatKey> SegmentedSet<K> {
    /// A set its user keeps at `limit` keys at most
    /// (`SegmentedMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            inner: SegmentedMap::with_limit(limit),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// The places a walk (`iter`) visits: the capacity the set grew to,
    /// whatever it holds now.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.inner.slots()
    }

    pub fn clear(&mut self) {
        self.inner.clear();
    }

    #[must_use]
    pub fn contains(&self, key: &K) -> bool {
        self.inner.contains_key(key)
    }

    pub fn insert(&mut self, key: K) -> bool {
        self.inner.insert(key, ()).is_none()
    }

    pub fn remove(&mut self, key: &K) -> bool {
        self.inner.remove(key).is_some()
    }

    pub fn iter(&self) -> impl Iterator<Item = &K> + '_ {
        self.inner.keys()
    }
}

/// Prefix-stripped O(1) deterministic point-lookup map for scoped identifiers.
///
/// Active-scope keys live in a compact `SegmentedMap<K::Local, V>` (8-byte
/// keys, zero steady-state allocations, backward-shift deletion); those of
/// each other scope in a table of the same kind of its own, which goes with
/// its last entry.
///
/// The active scope is that of the first key received, until a key of a
/// later run arrives: its scope then becomes the active one, and the table
/// of the one before is set aside whole. A table rebuilt after a restart
/// receives what earlier runs left before the keys of its own run.
#[derive(Clone, Debug)]
pub struct ScopedFlatMap<K: ScopedKey, V>
where
    K::Local: FlatKey,
{
    hot_scope: Option<K::Scope>,
    hot: SegmentedMap<K::Local, V>,
    /// What other scopes left, none of them empty.
    older: BTreeMap<K::Scope, SegmentedMap<K::Local, V>>,
    /// The entries of `older`.
    older_len: usize,
}

impl<K: ScopedKey, V> Default for ScopedFlatMap<K, V>
where
    K::Local: FlatKey,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K: ScopedKey, V> ScopedFlatMap<K, V>
where
    K::Local: FlatKey,
{
    /// A map of a few thousand entries at most.
    #[must_use]
    pub fn new() -> Self {
        Self::with_limit(0)
    }

    /// A map its user keeps at `limit` entries at most
    /// (`SegmentedMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            hot_scope: None,
            hot: SegmentedMap::with_limit(limit),
            older: BTreeMap::new(),
            older_len: 0,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.hot.len() + self.older_len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.older_len == 0
    }

    pub fn clear(&mut self) {
        self.hot.clear();
        self.older.clear();
        self.older_len = 0;
    }

    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        if self.hot_scope == Some(key.scope()) {
            self.hot.contains_key(&key.local())
        } else {
            self.older_get(key).is_some()
        }
    }

    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get(&key.local())
        } else {
            self.older_get(key)
        }
    }

    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get_mut(&key.local())
        } else {
            self.older_get_mut(key)
        }
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if hot == scope => self.hot.insert(key.local(), value),
            Some(hot) if !K::later_run(scope, hot) => self.older_insert(key, value),
            _ => {
                self.activate(scope);
                self.hot.insert(key.local(), value)
            }
        }
    }

    // The other scopes: earlier runs, and other owners. Rare on a hot path.
    #[cold]
    #[inline(never)]
    fn older_get(&self, key: &K) -> Option<&V> {
        self.older.get(&key.scope())?.get(&key.local())
    }

    #[cold]
    #[inline(never)]
    fn older_get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.older.get_mut(&key.scope())?.get_mut(&key.local())
    }

    #[cold]
    #[inline(never)]
    fn older_remove(&mut self, key: &K) -> Option<V> {
        let table = self.older.get_mut(&key.scope())?;
        let removed = table.remove(&key.local())?;
        if table.is_empty() {
            self.older.remove(&key.scope());
        }
        self.older_len -= 1;
        Some(removed)
    }

    #[cold]
    #[inline(never)]
    fn older_insert(&mut self, key: K, value: V) -> Option<V> {
        let old = self.older_table(key.scope()).insert(key.local(), value);
        self.older_len += usize::from(old.is_none());
        old
    }

    #[cold]
    #[inline(never)]
    fn older_get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        if !self.contains_key(&key) {
            self.older_len += 1;
        }
        self.older_table(key.scope())
            .get_or_insert_default(key.local())
    }

    /// The table of `scope`, which takes a key of it next.
    fn older_table(&mut self, scope: K::Scope) -> &mut SegmentedMap<K::Local, V> {
        let hot = &self.hot;
        self.older.entry(scope).or_insert_with(|| hot.emptied())
    }

    /// Makes `scope` the active one: none was, or `scope` is of a later
    /// run. What the active table held is set aside whole: no entry moves,
    /// however many earlier runs left. No key of `scope` is set aside, since
    /// the first of them comes here.
    #[cold]
    #[inline(never)]
    fn activate(&mut self, scope: K::Scope) {
        if let Some(earlier) = self.hot_scope.replace(scope)
            && !self.hot.is_empty()
        {
            let emptied = self.hot.emptied();
            let hot = core::mem::replace(&mut self.hot, emptied);
            self.older_len += hot.len();
            self.older.insert(earlier, hot);
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.remove(&key.local())
        } else {
            self.older_remove(key)
        }
    }

    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if hot == scope => self.hot.get_or_insert_default(key.local()),
            Some(hot) if !K::later_run(scope, hot) => self.older_get_or_insert_default(key),
            _ => {
                self.activate(scope);
                self.hot.get_or_insert_default(key.local())
            }
        }
    }

    pub fn retain(&mut self, mut f: impl FnMut(K, &mut V) -> bool) {
        if let Some(scope) = self.hot_scope {
            self.hot
                .retain(|local, value| f(K::from_parts(scope, *local), value));
        }
        self.older.retain(|scope, table| {
            table.retain(|local, value| f(K::from_parts(*scope, *local), value));
            !table.is_empty()
        });
        self.older_len = self.older.values().map(SegmentedMap::len).sum();
    }

    pub fn iter(&self) -> impl Iterator<Item = (K, &V)> + '_ {
        let hot_scope = self.hot_scope;
        self.hot
            .iter()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, *local), value))
            })
            .chain(self.older.iter().flat_map(|(scope, table)| {
                table
                    .iter()
                    .map(|(local, value)| (K::from_parts(*scope, *local), value))
            }))
    }

    pub fn keys(&self) -> impl Iterator<Item = K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.hot
            .values()
            .chain(self.older.values().flat_map(SegmentedMap::values))
    }
}

const SEQ_RING_MIN: usize = 64;
const SEQ_RING_MAX: usize = 16_384;

/// Direct-indexed O(1) ring map for monotonically increasing sequence keys,
/// backed by a cold [`SegmentedMap`] overflow for rare wrap-around collisions.
///
/// Allocates zero bytes when empty (no idle RSS cost). On steady-state
/// monotonic keys whose live span fits the ring, `get`, `get_mut`,
/// `remove` and `insert` perform a single bitmask array index with zero
/// hashing, zero linear probing, and zero backward-shift deletion. Only
/// `insert` grows the ring (up to its maximum) when collisions spill;
/// [`Self::get_or_insert_default`] never does, so keys it inserts beyond
/// the ring's occupancy live in the overflow map.
pub struct SeqMap<K: SeqKey, V, L: Layout = Whole> {
    ring: L::Ring<(K, V)>,
    ring_len: usize,
    overflow: SegmentedMap<K, V, L>,
}

// Not derived: the derivation asks nothing of the tables of the layout.
impl<K: SeqKey, V, L: Layout> Clone for SeqMap<K, V, L>
where
    L::Ring<(K, V)>: Clone,
    SegmentedMap<K, V, L>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            ring: self.ring.clone(),
            ring_len: self.ring_len,
            overflow: self.overflow.clone(),
        }
    }
}

impl<K: SeqKey, V, L: Layout> fmt::Debug for SeqMap<K, V, L>
where
    L::Ring<(K, V)>: fmt::Debug,
    SegmentedMap<K, V, L>: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeqMap")
            .field("ring", &self.ring)
            .field("ring_len", &self.ring_len)
            .field("overflow", &self.overflow)
            .finish()
    }
}

impl<K: SeqKey, V> Default for SeqMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: SeqKey, V> SeqMap<K, V> {
    /// A map of a few thousand entries at most.
    #[must_use]
    pub fn new() -> Self {
        Self::with_limit(0)
    }

    /// A map its user keeps at `limit` entries at most, which the overflow
    /// may all have to hold (`SegmentedMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self::over(SegmentedMap::with_limit(limit))
    }
}

impl<K: SeqKey, V> SeqMap<K, V, InParts> {
    /// `with_limit`, for a map in small parts.
    #[must_use]
    pub fn in_parts(limit: usize) -> Self {
        Self::over(SegmentedMap::in_parts(limit))
    }

    /// A second map of the same entries (`SegmentedMap::share`), the blocks
    /// of the ring shared as the tables are.
    #[must_use]
    pub fn share(&mut self) -> Self
    where
        V: Clone,
    {
        Self {
            ring: Blocks(self.ring.0.iter_mut().map(Part::share).collect()),
            ring_len: self.ring_len,
            overflow: self.overflow.share(),
        }
    }
}

impl<K: SeqKey, V, L: Layout> SeqMap<K, V, L> {
    /// An empty map before an empty `overflow`.
    fn over(overflow: SegmentedMap<K, V, L>) -> Self {
        Self {
            ring: Ring::with_places(0),
            ring_len: 0,
            overflow,
        }
    }

    /// An empty map for as many entries as this one.
    fn emptied(&self) -> Self {
        Self::over(self.overflow.emptied())
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.ring_len + self.overflow.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ring_len == 0 && self.overflow.is_empty()
    }

    pub fn clear(&mut self) {
        if self.ring_len != 0 {
            for slot in self.ring.places_mut() {
                *slot = None;
            }
            self.ring_len = 0;
        }
        self.overflow.clear();
    }

    #[cold]
    #[inline(never)]
    fn grow_ring(&mut self, new_cap: usize) {
        let cap = new_cap
            .clamp(SEQ_RING_MIN, SEQ_RING_MAX)
            .next_power_of_two();
        let mask = cap - 1;
        let ring = core::mem::replace(&mut self.ring, Ring::with_places(cap));
        let emptied = self.overflow.emptied();
        let overflow = core::mem::replace(&mut self.overflow, emptied);
        self.ring_len = 0;
        for (k, v) in (ring.into_places().flatten()).chain(overflow.into_entries()) {
            let place = self.ring.place_mut((k.seq_u64() as usize) & mask);
            if place.is_none() {
                *place = Some((k, v));
                self.ring_len += 1;
            } else {
                self.overflow.insert(k, v);
            }
        }
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        let cap = self.ring.size();
        if cap == 0 {
            return false;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if let Some((k, _)) = self.ring.place(idx)
            && *k == *key
        {
            return true;
        }
        !self.overflow.is_empty() && self.overflow_contains(key)
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        let cap = self.ring.size();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if let Some((k, v)) = self.ring.place(idx)
            && *k == *key
        {
            return Some(v);
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow_get(key)
        }
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let cap = self.ring.size();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(self.ring.place(idx), Some((k, _)) if *k == *key) {
            return self.ring.place_mut(idx).as_mut().map(|(_, v)| v);
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow_get_mut(key)
        }
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.ring.size() == 0 {
            self.grow_ring(SEQ_RING_MIN);
        }
        let cap = self.ring.size();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        // Read first: a place that another key holds does not change.
        if matches!(self.ring.place(idx), Some((k, _)) if *k != key) {
            return self.insert_collision(key, value);
        }
        match self.ring.place_mut(idx) {
            Some((_, v)) => Some(core::mem::replace(v, value)),
            place => {
                *place = Some((key, value));
                self.ring_len += 1;
                if self.overflow.is_empty() {
                    None
                } else {
                    self.overflow_remove(&key)
                }
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn insert_collision(&mut self, key: K, value: V) -> Option<V> {
        if let Some(prev) = self.overflow.insert(key, value) {
            return Some(prev);
        }
        let cap = self.ring.size();
        if cap < SEQ_RING_MAX
            && (self.ring_len + self.overflow.len() >= cap / 2 || self.overflow.len() >= 4)
        {
            self.grow_ring(cap * 2);
        }
        None
    }

    /// The value of `key`, inserted as `V::default()` when absent. The
    /// ring is created at its minimum size when empty and never grown
    /// here: a key whose ring place holds another key goes to the overflow
    /// map, where it is hashed and probed. Values stay correct either way;
    /// growing on this path was measured to cost more cycles than it saved.
    #[inline]
    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        if self.ring.size() == 0 {
            self.grow_ring(SEQ_RING_MIN);
        }
        let cap = self.ring.size();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(self.ring.place(idx), Some((k, _)) if *k == key) {
            return match self.ring.place_mut(idx) {
                Some((_, v)) => v,
                None => unreachable_slot(),
            };
        }
        if self.ring.place(idx).is_none() && self.overflow.is_empty() {
            *self.ring.place_mut(idx) = Some((key, V::default()));
            self.ring_len += 1;
            return match self.ring.place_mut(idx) {
                Some((_, v)) => v,
                None => unreachable_slot(),
            };
        }
        self.get_or_insert_default_slow(key)
    }

    #[cold]
    #[inline(never)]
    fn get_or_insert_default_slow(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let cap = self.ring.size();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if self.ring.place(idx).is_none() {
            let val = self.overflow.remove(&key).unwrap_or_default();
            *self.ring.place_mut(idx) = Some((key, val));
            self.ring_len += 1;
            return match self.ring.place_mut(idx) {
                Some((_, v)) => v,
                None => unreachable_slot(),
            };
        }
        self.overflow.get_or_insert_default(key)
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let cap = self.ring.size();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(self.ring.place(idx), Some((k, _)) if *k == *key) {
            self.ring_len -= 1;
            return self.ring.place_mut(idx).take().map(|(_, v)| v);
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow_remove(key)
        }
    }

    // The overflow holds the rare keys whose ring place another key holds.
    #[cold]
    #[inline(never)]
    fn overflow_contains(&self, key: &K) -> bool {
        self.overflow.contains_key(key)
    }

    #[cold]
    #[inline(never)]
    fn overflow_get(&self, key: &K) -> Option<&V> {
        self.overflow.get(key)
    }

    #[cold]
    #[inline(never)]
    fn overflow_get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.overflow.get_mut(key)
    }

    #[cold]
    #[inline(never)]
    fn overflow_remove(&mut self, key: &K) -> Option<V> {
        self.overflow.remove(key)
    }

    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut V) -> bool) {
        if self.ring_len != 0 {
            for slot in self.ring.places_mut() {
                let drop_slot = match slot {
                    Some((k, v)) => !f(k, v),
                    None => false,
                };
                if drop_slot {
                    *slot = None;
                    self.ring_len -= 1;
                }
            }
        }
        if !self.overflow.is_empty() {
            self.overflow.retain(f);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.ring
            .places()
            .filter_map(|s| s.as_ref().map(|(k, v)| (k, v)))
            .chain(self.overflow.iter())
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.ring
            .places()
            .filter_map(|s| s.as_ref().map(|(_, v)| v))
            .chain(self.overflow.values())
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.ring
            .into_places()
            .flatten()
            .chain(self.overflow.into_entries())
    }
}

/// Prefix-stripped direct-indexed O(1) map for scoped monotonic identifiers.
///
/// Active-scope keys use a zero-hash [`SeqMap<K::Local, V>`] ring; those of
/// each other scope a [`SeqMap`] of their own, set aside whole when a later
/// run begins (see [`ScopedFlatMap`]).
pub struct ScopedSeqMap<K: ScopedKey, V, L: Layout = Whole>
where
    K::Local: SeqKey,
{
    hot_scope: Option<K::Scope>,
    hot: SeqMap<K::Local, V, L>,
    /// What other scopes left, none of them empty.
    older: BTreeMap<K::Scope, SeqMap<K::Local, V, L>>,
    /// The entries of `older`.
    older_len: usize,
}

impl<K: ScopedKey, V, L: Layout> Clone for ScopedSeqMap<K, V, L>
where
    K::Local: SeqKey,
    SeqMap<K::Local, V, L>: Clone,
{
    fn clone(&self) -> Self {
        Self {
            hot_scope: self.hot_scope,
            hot: self.hot.clone(),
            older: self.older.clone(),
            older_len: self.older_len,
        }
    }
}

impl<K: ScopedKey, V, L: Layout> fmt::Debug for ScopedSeqMap<K, V, L>
where
    K::Local: SeqKey,
    K::Scope: fmt::Debug,
    SeqMap<K::Local, V, L>: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedSeqMap")
            .field("hot_scope", &self.hot_scope)
            .field("hot", &self.hot)
            .field("older", &self.older)
            .field("older_len", &self.older_len)
            .finish()
    }
}

impl<K: ScopedKey, V> Default for ScopedSeqMap<K, V>
where
    K::Local: SeqKey,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K: ScopedKey, V> ScopedSeqMap<K, V>
where
    K::Local: SeqKey,
{
    /// A map of a few thousand entries at most.
    #[must_use]
    pub fn new() -> Self {
        Self::with_limit(0)
    }

    /// A map its user keeps at `limit` entries at most
    /// (`SeqMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self::with_hot(SeqMap::with_limit(limit))
    }

    /// `with_limit`, for a map whose keys are those of `scope` first.
    #[must_use]
    pub fn with_scope(scope: K::Scope, limit: usize) -> Self {
        Self {
            hot_scope: Some(scope),
            ..Self::with_limit(limit)
        }
    }
}

impl<K: ScopedKey, V> ScopedSeqMap<K, V, InParts>
where
    K::Local: SeqKey,
{
    /// `with_limit`, for a map in small parts.
    #[must_use]
    pub fn in_parts(limit: usize) -> Self {
        Self::with_hot(SeqMap::in_parts(limit))
    }

    /// A second map of the same entries (`SeqMap::share`).
    #[must_use]
    pub fn share(&mut self) -> Self
    where
        V: Clone,
    {
        let older = self.older.iter_mut();
        Self {
            hot_scope: self.hot_scope,
            hot: self.hot.share(),
            older: older.map(|(scope, map)| (*scope, map.share())).collect(),
            older_len: self.older_len,
        }
    }
}

impl<K: ScopedKey, V, L: Layout> ScopedSeqMap<K, V, L>
where
    K::Local: SeqKey,
{
    fn with_hot(hot: SeqMap<K::Local, V, L>) -> Self {
        Self {
            hot_scope: None,
            hot,
            older: BTreeMap::new(),
            older_len: 0,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.hot.len() + self.older_len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.older_len == 0
    }

    pub fn clear(&mut self) {
        self.hot.clear();
        self.older.clear();
        self.older_len = 0;
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        if self.hot_scope == Some(key.scope()) {
            self.hot.contains_key(&key.local())
        } else {
            self.older_get(key).is_some()
        }
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get(&key.local())
        } else {
            self.older_get(key)
        }
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get_mut(&key.local())
        } else {
            self.older_get_mut(key)
        }
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if hot == scope => self.hot.insert(key.local(), value),
            _ => self.insert_other_scope(key, value),
        }
    }

    /// A key of another scope goes to the table of its own; one of a later
    /// run makes its scope the hot one.
    #[cold]
    #[inline(never)]
    fn insert_other_scope(&mut self, key: K, value: V) -> Option<V> {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if !K::later_run(scope, hot) => self.older_insert(key, value),
            _ => {
                self.activate(scope);
                self.hot.insert(key.local(), value)
            }
        }
    }

    // The other scopes: earlier runs, and other owners. Rare on a hot path.
    #[cold]
    #[inline(never)]
    fn older_get(&self, key: &K) -> Option<&V> {
        self.older.get(&key.scope())?.get(&key.local())
    }

    #[cold]
    #[inline(never)]
    fn older_get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.older.get_mut(&key.scope())?.get_mut(&key.local())
    }

    #[cold]
    #[inline(never)]
    fn older_remove(&mut self, key: &K) -> Option<V> {
        let table = self.older.get_mut(&key.scope())?;
        let removed = table.remove(&key.local())?;
        if table.is_empty() {
            self.older.remove(&key.scope());
        }
        self.older_len -= 1;
        Some(removed)
    }

    #[cold]
    #[inline(never)]
    fn older_insert(&mut self, key: K, value: V) -> Option<V> {
        let old = self.older_table(key.scope()).insert(key.local(), value);
        self.older_len += usize::from(old.is_none());
        old
    }

    #[cold]
    #[inline(never)]
    fn older_get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        if !self.contains_key(&key) {
            self.older_len += 1;
        }
        self.older_table(key.scope())
            .get_or_insert_default(key.local())
    }

    /// The table of `scope`, which takes a key of it next.
    fn older_table(&mut self, scope: K::Scope) -> &mut SeqMap<K::Local, V, L> {
        let hot = &self.hot;
        self.older.entry(scope).or_insert_with(|| hot.emptied())
    }

    /// Makes `scope` the active one: none was, or `scope` is of a later
    /// run. What the active table held is set aside whole: no entry moves,
    /// however many earlier runs left. No key of `scope` is set aside, since
    /// the first of them comes here.
    #[cold]
    #[inline(never)]
    fn activate(&mut self, scope: K::Scope) {
        if let Some(earlier) = self.hot_scope.replace(scope)
            && !self.hot.is_empty()
        {
            let emptied = self.hot.emptied();
            let hot = core::mem::replace(&mut self.hot, emptied);
            self.older_len += hot.len();
            self.older.insert(earlier, hot);
        }
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.remove(&key.local())
        } else {
            self.older_remove(key)
        }
    }

    #[inline]
    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        match self.hot_scope {
            Some(hot) if hot == key.scope() => self.hot.get_or_insert_default(key.local()),
            _ => self.get_or_insert_default_other_scope(key),
        }
    }

    #[cold]
    #[inline(never)]
    fn get_or_insert_default_other_scope(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if !K::later_run(scope, hot) => self.older_get_or_insert_default(key),
            _ => {
                self.activate(scope);
                self.hot.get_or_insert_default(key.local())
            }
        }
    }

    pub fn retain(&mut self, mut f: impl FnMut(K, &mut V) -> bool) {
        if let Some(scope) = self.hot_scope {
            self.hot
                .retain(|local, value| f(K::from_parts(scope, *local), value));
        }
        self.older.retain(|scope, table| {
            table.retain(|local, value| f(K::from_parts(*scope, *local), value));
            !table.is_empty()
        });
        self.older_len = self.older.values().map(SeqMap::len).sum();
    }

    pub fn iter(&self) -> impl Iterator<Item = (K, &V)> + '_ {
        let hot_scope = self.hot_scope;
        self.hot
            .iter()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, *local), value))
            })
            .chain(self.older.iter().flat_map(|(scope, table)| {
                table
                    .iter()
                    .map(|(local, value)| (K::from_parts(*scope, *local), value))
            }))
    }

    pub fn keys(&self) -> impl Iterator<Item = K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.hot
            .values()
            .chain(self.older.values().flat_map(SeqMap::values))
    }

    /// The entries by value, in the order of `iter`.
    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        let hot_scope = self.hot_scope;
        self.hot
            .into_entries()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, local), value))
            })
            .chain(self.older.into_iter().flat_map(|(scope, table)| {
                table
                    .into_entries()
                    .map(move |(local, value)| (K::from_parts(scope, local), value))
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{LogicalOwnerId, RunEpoch, StoreIncarnation};
    use alloc::collections::BTreeSet;

    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
    struct CollidingKey(u64);

    impl FlatKey for CollidingKey {
        fn flat_hash(self) -> u64 {
            // Force all keys into only 4 buckets to torture-test linear probing
            // and backward-shift deletion.
            self.0 & 3
        }
    }

    #[test]
    fn collision_torture_and_backward_shift() {
        let mut flat = FlatMap::new();
        let mut oracle = BTreeMap::new();
        let mut rng: u64 = 0x1234_5678_9abc_def0;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng
        };

        for step in 0..25_000u64 {
            let key = CollidingKey(next() % 128);
            let op = next() % 10;
            if op < 5 {
                let val = step;
                assert_eq!(flat.insert(key, val), oracle.insert(key, val));
            } else if op < 9 {
                assert_eq!(flat.remove(&key), oracle.remove(&key));
            } else {
                assert_eq!(flat.get(&key), oracle.get(&key));
            }
            assert_eq!(flat.len(), oracle.len());
            if step % 250 == 0 {
                for k in 0..128 {
                    let ck = CollidingKey(k);
                    assert_eq!(flat.get(&ck), oracle.get(&ck));
                }
            }
        }
        flat.retain(|k, v| (k.0 + *v) % 3 == 0);
        oracle.retain(|k, v| (k.0 + *v) % 3 == 0);
        assert_eq!(flat.len(), oracle.len());
        for k in 0..128 {
            let ck = CollidingKey(k);
            assert_eq!(flat.get(&ck), oracle.get(&ck));
        }
    }

    #[test]
    fn differential_randomized_against_btree() {
        let mut flat: FlatMap<u64, u64> = FlatMap::new();
        let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng: u64 = 0xfedc_ba98_7654_3210;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };

        for step in 0..50_000u64 {
            let key = next() % 1024;
            match next() % 4 {
                0 | 1 => {
                    assert_eq!(flat.insert(key, step), oracle.insert(key, step));
                }
                2 => {
                    assert_eq!(flat.remove(&key), oracle.remove(&key));
                }
                _ => {
                    assert_eq!(flat.get(&key), oracle.get(&key));
                    assert_eq!(flat.contains_key(&key), oracle.contains_key(&key));
                }
            }
            assert_eq!(flat.len(), oracle.len());
        }
        for (k, v) in &oracle {
            assert_eq!(flat.get(k), Some(v));
        }
        let mut seen = BTreeMap::new();
        for (&k, &v) in flat.iter() {
            assert!(seen.insert(k, v).is_none());
        }
        assert_eq!(seen, oracle);
        flat.clear();
        assert!(flat.is_empty());
        assert_eq!(flat.get(&0), None);
    }

    /// A segmented map holds what an ordered one does, in one table to 256,
    /// or to 4,096 small ones.
    #[test]
    fn segmented_map_matches_btree_whatever_its_tables() {
        for (limit, tables) in [(8_192, 1), (16_384, 4), (100_000, 32), (1_000_000, 256)] {
            matches_btree(SegmentedMap::with_limit(limit), limit, tables);
        }
        for (limit, tables) in [(512, 1), (16_384, 64), (1_000_000, 4_096)] {
            matches_btree(SegmentedMap::in_parts(limit), limit, tables);
        }
    }

    fn matches_btree<L: Layout>(mut map: SegmentedMap<u64, u64, L>, limit: usize, tables: usize)
    where
        SegmentedMap<u64, u64, L>: Clone,
    {
        let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng: u64 = 0x5e9_3e47 ^ limit as u64;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng >> 20
        };
        assert_eq!((map.slots(), map.get(&1)), (0, None));
        assert_eq!(map.remove(&1), None);
        for step in 0..60_000u64 {
            // A counter's latest keys, and keys from anywhere.
            let key = match next() % 3 {
                0 => next() % 40_000,
                _ => 1 << 40 | step.saturating_sub(next() % 20_000),
            };
            match next() % 8 {
                0..=3 => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
                4 => {
                    let value = map.get_or_insert_with(key, || step);
                    assert_eq!(value, oracle.entry(key).or_insert(step));
                    *value += 1;
                    *oracle.get_mut(&key).unwrap() += 1;
                }
                5 => assert_eq!(map.remove(&key), oracle.remove(&key)),
                6 => assert_eq!(map.get_mut(&key), oracle.get_mut(&key)),
                _ => assert_eq!(map.get(&key), oracle.get(&key)),
            }
            assert_eq!(map.len(), oracle.len());
            if step % 20_000 == 19_999 {
                assert!(map == oracle);
                map.retain(|k, v| (k + *v) % 3 == 0);
                oracle.retain(|k, v| (k + *v) % 3 == 0);
                assert!(map == oracle);
            }
        }
        assert_eq!(map.tables.len(), tables);
        let mut entries: Vec<(u64, u64)> = map.clone().into_entries().collect();
        entries.sort_unstable();
        assert_eq!(entries, oracle.into_iter().collect::<Vec<_>>());
        map.clear();
        assert!(map.is_empty() && map.iter().next().is_none());
    }

    /// How many entries the insertion of `key` moves.
    fn moved_by<L: Layout>(map: &mut SegmentedMap<u64, u64, L>, key: u64) -> usize {
        let places = map.table(key).map_or(0, FlatMap::slots);
        map.insert(key, key);
        let table = map.table(key).unwrap();
        if table.slots() == places {
            0
        } else {
            table.len() - 1
        }
    }

    /// The most entries one insertion moves, and 1,000 successive ones, in a
    /// map filled to its limit with numbers at a distance.
    fn moved_to_fill<L: Layout>(
        mut map: SegmentedMap<u64, u64, L>,
        limit: usize,
        distance: u64,
    ) -> (usize, usize) {
        let mut last = [0; 1_000];
        let (mut longest, mut burst, mut longest_burst) = (0, 0, 0);
        for i in 0..limit {
            let moved = moved_by(&mut map, i as u64 * distance);
            burst += moved;
            burst -= core::mem::replace(&mut last[i % 1_000], moved);
            longest = longest.max(moved);
            longest_burst = longest_burst.max(burst);
        }
        assert_eq!(map.len(), limit);
        (longest, longest_burst)
    }

    /// Up to a million entries, no insertion moves more than 19/32 of 4,096
    /// of them, nor any 1,000 successive ones more than 24,576. In a map of
    /// one table, one insertion moves 17/32 of 8,192. In small parts, one
    /// moves 19/32 of 512 at most, and 1,000 successive ones 12,288.
    #[test]
    fn no_insertion_moves_a_large_map() {
        for (limit, distance) in [
            (8_192, 1),
            (16_384, 1),
            (65_536, 832_040),
            (100_000, 2_178_309),
            (1_000_000, 1),
            (1_000_000, 256),
        ] {
            let (longest, burst) = moved_to_fill(SegmentedMap::with_limit(limit), limit, distance);
            let most = if limit == 8_192 {
                8_192 * 17 / 32
            } else {
                4_096 * 19 / 32
            };
            assert!(longest <= most, "{limit}, {distance}: {longest}");
            assert!(burst <= 24_576, "{limit}, {distance}: {burst}");
            let (longest, burst) = moved_to_fill(SegmentedMap::in_parts(limit), limit, distance);
            assert!(longest <= 512 * 19 / 32, "{limit}, {distance}: {longest}");
            assert!(burst <= 12_288, "{limit}, {distance}: {burst}");
        }
    }

    /// A map that holds as many entries as it was made for has the places of
    /// a single table, whether its keys are a counter's or at a distance; in
    /// small parts, at most a third more.
    #[test]
    fn a_map_filled_to_its_limit_has_the_places_of_one_table() {
        for limit in [16_384, 65_536, 100_000, 262_144, 1_000_000] {
            let mut one = FlatMap::new();
            for key in 0..limit as u64 {
                one.insert(key, ());
            }
            for distance in [1, 368, 11_554] {
                let mut map = SegmentedMap::with_limit(limit);
                let mut parts = SegmentedMap::in_parts(limit);
                for i in 0..limit as u64 {
                    map.insert(i * distance, ());
                    parts.insert(i * distance, ());
                }
                assert_eq!((map.len(), parts.len()), (limit, limit));
                assert_eq!(map.slots(), one.slots(), "{limit}, {distance}");
                assert!(
                    parts.slots() * 3 <= one.slots() * 4,
                    "{limit}, {distance}: {}",
                    parts.slots()
                );
            }
        }
    }

    /// Keys at a fixed distance fill the tables evenly: here distances whose
    /// keys the high bits of the hash alone gather in a few tables, up to 14
    /// times the mean in one. In small parts, no table has more than a whole
    /// block has.
    #[test]
    fn keys_at_a_distance_fill_the_tables_evenly() {
        for distance in [1, 368, 5_777, 10_959, 11_554] {
            let mut map = SegmentedMap::with_limit(1_000_000);
            let mut parts = SegmentedMap::in_parts(1_000_000);
            for i in 1..=30_000u64 {
                map.insert(i * distance, ());
                parts.insert(i * distance, ());
            }
            assert!(
                fullest(&map) * 256 < 2 * 30_000,
                "{distance}: {}",
                fullest(&map)
            );
            assert!(fullest(&parts) <= 64, "{distance}: {}", fullest(&parts));
        }
    }

    fn fullest<K: FlatKey, V, L: Layout>(map: &SegmentedMap<K, V, L>) -> usize {
        map.tables().map(FlatMap::len).max().unwrap()
    }

    /// Small tables hold 64 consecutive numbers together, and fill evenly:
    /// with numbers in a row, from anywhere, or most of them gone; with some
    /// at the distances whose blocks a multiplication alone would gather;
    /// and with the deliveries of a message to a few or to many.
    #[test]
    fn small_tables_hold_blocks_and_fill_evenly() {
        const ENTRIES: u64 = 400_000;
        let evenly = |name: &str, most: u64, key: &dyn Fn(u64) -> (PublicationSeq, u32)| {
            let mut map = SegmentedMap::in_parts(1_000_000);
            for n in 0..ENTRIES {
                assert_eq!(map.insert(key(n), ()), None);
            }
            assert_eq!(map.tables.len(), 4_096);
            let fullest = fullest(&map) as u64;
            assert!(fullest <= most, "{name}: {fullest} in a table");
        };
        let one = |number| (PublicationSeq::new(number), 0);
        for first in [0, 900_000, 10_000_000] {
            evenly("in a row", 192, &|n| one(first + n));
        }
        for distance in [3, 64, 368, 5_777, 11_554, 832_040, 2_178_309] {
            evenly(&format!("one in {distance}"), 288, &|n| one(n * distance));
        }
        evenly("64 in 33,344", 576, &|n| one(n / 64 * 33_344 + n % 64));
        for targets in [2, 5, 50, 200, 10_000] {
            evenly(&format!("to {targets}"), 640, &|n| {
                (PublicationSeq::new(n / targets), (n % targets) as u32)
            });
        }
        let table = |n: u64| SegmentedMap::<_, (), InParts>::at(PublicationSeq::new(n), 4_096);
        assert!((0..640).all(|n| table(n) == table(n & !63)));
        assert_eq!((0..640).map(table).collect::<BTreeSet<_>>().len(), 10);
    }

    /// The entries `map` moved while `change` changed the entry of `key`.
    fn moved_while(
        map: &mut SegmentedMap<u64, u64, InParts>,
        key: u64,
        change: impl FnOnce(&mut SegmentedMap<u64, u64, InParts>),
    ) -> usize {
        let before = map.table(key).map(FlatMap::slots);
        change(map);
        let table = map.table(key).unwrap();
        if Some(table.slots()) == before {
            0
        } else {
            table.len()
        }
    }

    /// Entries that come and go over others that stay move three of them
    /// each at most, however many stay and come at a time: a table that has
    /// shrunk may have to grow again, but it does not do both at every turn.
    #[test]
    fn entries_that_come_and_go_do_not_resize_their_table_at_every_turn() {
        const PASSING: u64 = 6_400;
        for kept in 1..600 {
            for together in [1, 5, 16, 64] {
                let mut map = SegmentedMap::in_parts(0);
                for key in 0..kept {
                    map.insert(key, key);
                }
                let mut moved = 0;
                for turn in 0..PASSING / together {
                    let first = kept + turn * together;
                    for key in first..first + together {
                        moved += moved_while(&mut map, key, |map| {
                            map.insert(key, key);
                        });
                    }
                    for key in first..first + together {
                        moved += moved_while(&mut map, key, |map| {
                            map.remove(&key);
                        });
                    }
                }
                assert_eq!(map.len() as u64, kept);
                assert!(
                    moved as u64 <= 3 * PASSING,
                    "{kept} kept, {together} at a time: {moved}"
                );
            }
        }
    }

    /// Small tables do not keep the places they needed at the most, once
    /// traffic passed over the entries that stay, nor once they are emptied.
    #[test]
    fn small_tables_give_back_the_places_they_no_longer_need() {
        for kept in [100_000, 400_000u64] {
            let mut map = SegmentedMap::in_parts(1_000_000);
            for key in 0..kept + 600_000 {
                map.insert(key, ());
                if key >= kept + 1_000 {
                    map.remove(&(key - 1_000));
                }
            }
            assert_eq!(map.len() as u64, kept + 1_000);
            assert!(map.slots() <= 3 * map.len(), "{kept}: {}", map.slots());
            map.retain(|key, ()| key % 1_000 == 0 && *key < kept);
            assert_eq!(map.len() as u64, kept / 1_000);
            assert!(map.slots() <= 4_096 * 2 * MIN_CAPACITY, "{}", map.slots());
            for key in (0..kept).step_by(1_000) {
                assert_eq!(map.remove(&key), Some(()));
            }
            assert!(map.is_empty());
        }
    }

    std::thread_local! {
        /// The copies this test made of its entries.
        static COPIES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    }

    #[derive(Debug, Default, PartialEq)]
    struct Counted(u64);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            COPIES.set(COPIES.get() + 1);
            Self(self.0)
        }
    }

    /// Two maps that share their entries copy what they change, once, table
    /// by table: nothing when they are read or do not have the entry, and
    /// nothing any more once the other is gone.
    #[test]
    fn a_share_copies_only_the_parts_that_change() {
        const ENTRIES: u64 = 200_000;
        const PASSING: u64 = 6_400;
        let mut map: ScopedSeqMap<OperationId, Counted, InParts> =
            ScopedSeqMap::in_parts(1_000_000);
        for n in 0..ENTRIES {
            map.insert(operation(1, 0, n), Counted(n));
        }
        // At most so many entries for a table or a part of the ring.
        let part = fullest(&map.hot.overflow).max(64);
        COPIES.set(0);

        let view = map.share();
        assert_eq!((view.len(), COPIES.get()), (map.len(), 0));
        for n in (0..ENTRIES).step_by(7) {
            assert_eq!(map.get(&operation(1, 0, n)), Some(&Counted(n)));
        }
        for absent in [operation(1, 0, ENTRIES), operation(2, 0, 1)] {
            assert_eq!(map.remove(&absent), None);
            assert_eq!(map.get_mut(&absent), None);
        }
        assert_eq!(map.iter().count(), map.len());
        assert_eq!(COPIES.get(), 0);

        // The latest numbers share their tables, whether the ring has room
        // for them or not.
        for n in ENTRIES..ENTRIES + PASSING {
            map.insert(operation(1, 0, n), Counted(n));
            assert_eq!(map.remove(&operation(1, 0, n)), Some(Counted(n)));
        }
        let copies = COPIES.replace(0);
        let blocks = (PASSING / 64 + 1) as usize;
        assert!(copies <= blocks * 2 * part, "{copies} copies");

        // An old entry changes its own part only, and once.
        map.get_mut(&operation(1, 0, 77)).unwrap().0 = 1;
        assert!((1..=part).contains(&COPIES.replace(0)));
        map.remove(&operation(1, 0, 78));
        assert_eq!(COPIES.get(), 0);
        assert_eq!(view.get(&operation(1, 0, 77)), Some(&Counted(77)));
        assert_eq!(view.get(&operation(1, 0, 78)), Some(&Counted(78)));

        drop(view);
        for n in 0..ENTRIES {
            assert_eq!(map.remove(&operation(1, 0, n)).is_some(), n != 78);
        }
        assert_eq!((map.len(), COPIES.get()), (0, 0));
    }

    /// A shared map and each map it shared its entries with hold what an
    /// ordered one does, the first now, the others when they were shared:
    /// across runs and owners, in the ring and in the tables, whichever of
    /// them changes and whichever is dropped first.
    #[test]
    fn shared_maps_match_btree_whatever_changes_after() {
        type Map = ScopedSeqMap<OperationId, u64, InParts>;
        let equal = |map: &Map, oracle: &BTreeMap<OperationId, u64>| {
            assert_eq!(map.len(), oracle.len());
            assert_eq!(map.iter().count(), oracle.len());
            assert!(
                map.iter()
                    .all(|(key, value)| oracle.get(&key) == Some(value))
            );
        };
        let mut map = Map::in_parts(100_000);
        let mut oracle = BTreeMap::new();
        let mut views: Vec<(Map, BTreeMap<OperationId, u64>)> = Vec::new();
        let mut rng: u64 = 0x5a4e_d0b1_7e57_ab1e;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng >> 20
        };
        for step in 0..120_000u64 {
            let epoch = 1 + next() % (1 + step / 40_000);
            // The latest numbers, and some from anywhere.
            let sequence = match next() % 4 {
                0 => next() % 60_000,
                _ => step.saturating_sub(next() % 3_000),
            };
            let key = operation(epoch, next() % 2, sequence);
            match next() % 8 {
                0..=2 => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
                3 => {
                    *map.get_or_insert_default(key) += step;
                    *oracle.entry(key).or_default() += step;
                }
                4 => {
                    assert_eq!(map.get_mut(&key), oracle.get_mut(&key));
                    if let Some(value) = map.get_mut(&key) {
                        *value += 1;
                        *oracle.get_mut(&key).unwrap() += 1;
                    }
                }
                5 | 6 => assert_eq!(map.remove(&key), oracle.remove(&key)),
                _ => assert_eq!(map.get(&key), oracle.get(&key)),
            }
            match next() % 4_000 {
                0..=3 => views.push((map.share(), oracle.clone())),
                4 | 5 if !views.is_empty() => {
                    let (view, then) = views.swap_remove(next() as usize % views.len());
                    equal(&view, &then);
                }
                // The other map may change too.
                6 | 7 if !views.is_empty() => {
                    let at = next() as usize % views.len();
                    let (view, then) = &mut views[at];
                    view.retain(|key, value| (key.sequence().get() + *value) % 3 != 0);
                    then.retain(|key, value| (key.sequence().get() + *value) % 3 != 0);
                }
                8 => {
                    map.retain(|key, _| key.sequence().get() % 5 != 0);
                    oracle.retain(|key, _| key.sequence().get() % 5 != 0);
                }
                9 if step % 3 == 0 => {
                    map.clear();
                    oracle.clear();
                }
                _ => {}
            }
        }
        assert!(!views.is_empty());
        equal(&map, &oracle);
        for (view, then) in &views {
            equal(view, then);
        }
        let mut entries: Vec<_> = map.share().into_entries().collect();
        entries.sort_unstable();
        assert_eq!(
            entries,
            oracle.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>()
        );
        equal(&map, &oracle);
    }

    /// Where the values of `map` are, by key.
    fn places<'a>(
        map: impl Iterator<Item = (OperationId, &'a u64)>,
    ) -> BTreeMap<OperationId, *const u64> {
        map.map(|(key, value)| (key, core::ptr::from_ref(value)))
            .collect()
    }

    /// The first key of a run moves nothing of what earlier runs left. Their
    /// tables are dropped with their last entry, and those of the new run
    /// are as many.
    #[test]
    fn the_first_key_of_a_run_moves_no_entry() {
        let mut seq: ScopedSeqMap<OperationId, u64> = ScopedSeqMap::with_limit(100_000);
        let mut flat: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::with_limit(100_000);
        for run in 1..=3 {
            let (before, flat_before) = (places(seq.iter()), places(flat.iter()));
            for sequence in 0..20_000 {
                // Few share a place of the ring, then half of them do.
                let key = operation(run, 0, sequence * 64 % 999_983);
                seq.insert(key, sequence);
                flat.insert(key, sequence);
                if sequence == 0 {
                    let (after, flat_after) = (places(seq.iter()), places(flat.iter()));
                    assert_eq!(after.len(), before.len() + 1);
                    assert!(before.iter().all(|(key, at)| after[key] == *at));
                    assert!(flat_before.iter().all(|(key, at)| flat_after[key] == *at));
                }
            }
            assert!(!seq.hot.overflow.is_empty());
            assert_eq!(seq.hot.overflow.tables.len(), 32);
            assert_eq!(flat.hot.tables.len(), 32);
        }
        assert_eq!((seq.len(), flat.len()), (60_000, 60_000));
        assert_eq!((seq.older.len(), flat.older.len()), (2, 2));
        for key in seq
            .keys()
            .filter(|key| key.epoch().get() == 1)
            .collect::<Vec<_>>()
        {
            assert_eq!(seq.remove(&key), flat.remove(&key));
        }
        seq.retain(|key, _| key.epoch().get() == 3);
        flat.retain(|key, _| key.epoch().get() == 3);
        assert_eq!((seq.len(), flat.len()), (20_000, 20_000));
        assert!(seq.older.is_empty() && flat.older.is_empty());
    }

    #[test]
    fn scoped_flat_map_hot_and_cold_scopes() {
        let inc = StoreIncarnation::new(1);
        let owner = LogicalOwnerId::new(1);
        let hot_ep = RunEpoch::new(2);
        let cold_ep = RunEpoch::new(1);
        let mut map: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::new();
        let k_hot = OperationId::new(inc, hot_ep, owner, OperationSeq::new(42));
        let k_cold = OperationId::new(inc, cold_ep, owner, OperationSeq::new(42));

        assert_eq!(map.insert(k_hot, 100), None);
        assert_eq!(map.insert(k_cold, 200), None);
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(&k_hot), Some(&100));
        assert_eq!(map.get(&k_cold), Some(&200));

        assert_eq!(map.remove(&k_hot), Some(100));
        assert_eq!(map.get(&k_hot), None);
        assert_eq!(map.get(&k_cold), Some(&200));
        assert_eq!(map.len(), 1);
    }

    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
    struct LastSlotKey(u64);

    impl FlatKey for LastSlotKey {
        fn flat_hash(self) -> u64 {
            // Every key belongs in the last slot: the run of entries goes
            // round the end of the table.
            u64::MAX
        }
    }

    /// `retain` shows every entry to its predicate once, also when removing
    /// one moves entries from the start of the table to its end.
    #[test]
    fn retain_calls_its_predicate_once_for_each_entry() {
        let mut flat = FlatMap::new();
        for key in 0..8 {
            flat.insert(LastSlotKey(key), ());
        }
        let mut calls = BTreeMap::new();
        flat.retain(|key, ()| {
            *calls.entry(*key).or_insert(0u32) += 1;
            key.0 % 3 != 0
        });
        for key in 0..8 {
            assert_eq!(calls.get(&LastSlotKey(key)), Some(&1));
            assert_eq!(flat.contains_key(&LastSlotKey(key)), key % 3 != 0);
        }
        assert_eq!(flat.len(), 5);
    }

    fn operation(epoch: u64, owner: u64, sequence: u64) -> OperationId {
        OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(epoch),
            LogicalOwnerId::new(owner),
            OperationSeq::new(sequence),
        )
    }

    /// A table rebuilt after a restart first receives what earlier runs
    /// left. The keys the run then creates are the busy ones: they get the
    /// hot storage, whatever was inserted first.
    #[test]
    fn scoped_flat_map_gives_its_hot_storage_to_the_newest_run() {
        let mut map: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::new();
        let left = [
            (operation(1, 0, 7), 17),
            (operation(1, 0, 8), 18),
            (operation(2, 0, 7), 27),
        ];
        for (key, value) in left {
            assert_eq!(map.insert(key, value), None);
        }
        let first_of_the_run = operation(3, 0, 1);
        assert_eq!(map.insert(first_of_the_run, 31), None);
        assert_eq!(map.hot_scope, Some(first_of_the_run.scope()));

        // A key of an earlier run, or of another owner of this run, moves
        // nothing.
        let late = operation(2, 0, 9);
        let other_owner = operation(3, 5, 1);
        assert_eq!(map.insert(late, 29), None);
        *map.get_or_insert_default(other_owner) += 35;
        assert_eq!(map.hot_scope, Some(first_of_the_run.scope()));

        assert_eq!(map.len(), 6);
        for (key, value) in left {
            assert_eq!(map.get(&key), Some(&value));
        }
        assert_eq!(map.get(&first_of_the_run), Some(&31));
        assert_eq!(map.get(&late), Some(&29));
        assert_eq!(map.get(&other_owner), Some(&35));

        // The same through the other way in.
        let mut counted: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::new();
        *counted.get_or_insert_default(operation(1, 0, 7)) += 1;
        *counted.get_or_insert_default(first_of_the_run) += 1;
        assert_eq!(counted.hot_scope, Some(first_of_the_run.scope()));
        assert_eq!(counted.get(&operation(1, 0, 7)), Some(&1));
    }

    #[test]
    fn scoped_flat_map_matches_an_ordered_map_across_runs_and_owners() {
        let mut map: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::new();
        let mut oracle = BTreeMap::new();
        let mut rng: u64 = 0x0dd0_5eed_cafe_f00d;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng >> 33
        };
        for step in 0..20_000u64 {
            // Later steps draw from later runs, as a broker restarted
            // several times does, with stragglers of the earlier ones.
            let newest = 1 + step / 5_000;
            let epoch = 1 + next() % newest;
            let key = operation(epoch, next() % 2, next() % 48);
            match next() % 10 {
                0..=4 => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
                5 => *map.get_or_insert_default(key) += 1,
                6..=8 => assert_eq!(map.remove(&key), oracle.remove(&key)),
                _ => assert_eq!(map.get(&key), oracle.get(&key)),
            }
            if let Some(value) = map.get(&key)
                && oracle.get(&key) != Some(value)
            {
                // Only the counted insertion leaves the oracle behind.
                *oracle.entry(key).or_default() += 1;
                assert_eq!(oracle.get(&key), Some(value));
            }
            assert_eq!(map.len(), oracle.len());
        }
        let mut seen: Vec<(OperationId, u64)> = map.iter().map(|(k, v)| (k, *v)).collect();
        seen.sort();
        let expected: Vec<(OperationId, u64)> = oracle.into_iter().collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn seq_map_matches_btree_under_monotonic_and_colliding_keys() {
        let mut seq: SeqMap<u64, u64> = SeqMap::new();
        let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng: u64 = 0x55aa_1234_9988_7766;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng >> 20
        };
        // Steady-state monotonic window + periodic old stragglers colliding mod ring size.
        for step in 1..40_000u64 {
            let key = if step % 17 == 0 {
                (next() % 16) * 64 + (step % 64)
            } else {
                step.saturating_sub(next() % 96)
            };
            match next() % 5 {
                0 | 1 => assert_eq!(seq.insert(key, step), oracle.insert(key, step)),
                2 | 3 => assert_eq!(seq.remove(&key), oracle.remove(&key)),
                _ => {
                    assert_eq!(seq.get(&key), oracle.get(&key));
                    assert_eq!(seq.contains_key(&key), oracle.contains_key(&key));
                }
            }
            assert_eq!(seq.len(), oracle.len());
        }
        seq.retain(|k, v| (k + *v) % 3 != 0);
        oracle.retain(|k, v| (k + *v) % 3 != 0);
        assert_eq!(seq.len(), oracle.len());
        for (k, v) in &oracle {
            assert_eq!(seq.get(k), Some(v));
        }
        seq.clear();
        assert!(seq.is_empty());
    }

    /// Audit B10: default insertion, update and removal agree with a
    /// `BTreeMap`; the path never grows the ring, so 256 consecutive live
    /// keys inserted through it leave 192 in the overflow map.
    #[test]
    fn seq_map_default_insertion_matches_btree_and_keeps_its_ring() {
        let mut seq: SeqMap<u64, u64> = SeqMap::new();
        for key in 0..256u64 {
            *seq.get_or_insert_default(key) += key;
        }
        assert_eq!(seq.len(), 256);
        assert_eq!(seq.ring.len(), SEQ_RING_MIN);
        assert_eq!(seq.overflow.len(), 256 - SEQ_RING_MIN);
        for key in 0..256u64 {
            assert_eq!(seq.get(&key), Some(&key));
        }
        let mut seq: SeqMap<u64, u64> = SeqMap::new();
        let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng: u64 = 0x0b10_dead_beef_0b10;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng >> 20
        };
        for step in 1..40_000u64 {
            let key = if step % 13 == 0 {
                (next() % 16) * 64 + (step % 64)
            } else {
                step.saturating_sub(next() % 160)
            };
            match next() % 6 {
                0 | 1 => {
                    *seq.get_or_insert_default(key) += step;
                    *oracle.entry(key).or_default() += step;
                }
                2 => assert_eq!(seq.insert(key, step), oracle.insert(key, step)),
                3 | 4 => assert_eq!(seq.remove(&key), oracle.remove(&key)),
                _ => {
                    assert_eq!(seq.get(&key), oracle.get(&key));
                    assert_eq!(seq.contains_key(&key), oracle.contains_key(&key));
                }
            }
            assert_eq!(seq.len(), oracle.len());
        }
        for (k, v) in &oracle {
            assert_eq!(seq.get(k), Some(v));
        }
        let mut seen: Vec<(u64, u64)> = seq.iter().map(|(k, v)| (*k, *v)).collect();
        seen.sort_unstable();
        assert_eq!(seen, oracle.into_iter().collect::<Vec<_>>());
    }

    #[test]
    fn scoped_seq_map_matches_btree_across_epochs_and_owners() {
        let mut map: ScopedSeqMap<OperationId, u64> = ScopedSeqMap::new();
        let mut oracle = BTreeMap::new();
        let mut rng: u64 = 0x0dd0_5eed_1234_abcd;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng >> 33
        };
        for step in 0..20_000u64 {
            let newest = 1 + step / 5_000;
            let epoch = 1 + next() % newest;
            let key = operation(epoch, next() % 2, 1 + next() % 128);
            match next() % 10 {
                0..=4 => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
                5 => *map.get_or_insert_default(key) += 1,
                6..=8 => assert_eq!(map.remove(&key), oracle.remove(&key)),
                _ => assert_eq!(map.get(&key), oracle.get(&key)),
            }
            if let Some(value) = map.get(&key)
                && oracle.get(&key) != Some(value)
            {
                *oracle.entry(key).or_default() += 1;
                assert_eq!(oracle.get(&key), Some(value));
            }
            assert_eq!(map.len(), oracle.len());
        }
        let in_order: Vec<(OperationId, u64)> = map.iter().map(|(k, v)| (k, *v)).collect();
        let mut seen = in_order.clone();
        seen.sort();
        let expected: Vec<(OperationId, u64)> = oracle.into_iter().collect();
        assert_eq!(seen, expected);
        assert_eq!(map.into_entries().collect::<Vec<_>>(), in_order);
    }

    #[test]
    fn scoped_seq_map_delivery_id_handles_pairs_and_fanout() {
        let mut map: ScopedSeqMap<DeliveryId, u64> = ScopedSeqMap::new();
        let mut oracle = BTreeMap::new();
        let inc = StoreIncarnation::new(1);
        let ep = RunEpoch::new(1);
        let owner = LogicalOwnerId::new(0);
        // 1:1 pairs sliding window + 1:16 fanout mixed
        for p in 1..=2000u64 {
            let fanout = if p % 4 == 0 { 16 } else { 1 };
            for idx in 0..fanout {
                let id = DeliveryId {
                    publication: PublicationId::new(inc, ep, owner, PublicationSeq::new(p)),
                    index: idx,
                };
                let val = (p << 8) | u64::from(idx);
                assert_eq!(map.insert(id, val), oracle.insert(id, val));
                assert_eq!(map.get(&id), oracle.get(&id));
            }
            if p > 64 {
                let old_p = p - 64;
                let old_fanout = if old_p % 4 == 0 { 16 } else { 1 };
                for idx in 0..old_fanout {
                    let id = DeliveryId {
                        publication: PublicationId::new(inc, ep, owner, PublicationSeq::new(old_p)),
                        index: idx,
                    };
                    assert_eq!(map.remove(&id), oracle.remove(&id));
                }
            }
            assert_eq!(map.len(), oracle.len());
        }
        let mut seen: Vec<(DeliveryId, u64)> = map.iter().map(|(k, v)| (k, *v)).collect();
        seen.sort();
        let expected: Vec<(DeliveryId, u64)> = oracle.into_iter().collect();
        assert_eq!(seen, expected);
    }
}
