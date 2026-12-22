//! Deterministic open-addressed hash map (`FlatMap`), set (`FlatSet`), and
//! prefix-stripped active-scope map (`ScopedFlatMap`).
//!
//! Designed strictly for `#![no_std]` + `alloc` + `#![forbid(unsafe_code)]`
//! point-lookup tables inside the pure core, runtime, and in-memory store:
//! - Uses a deterministic Fibonacci multiply-shift mixer (zero randomness, zero
//!   `std`).
//! - Uses backward-shift deletion instead of tombstones so high-churn steady-
//!   state tables (in-flight slots, deliveries, frames, obligations) never
//!   degrade or allocate after warm-up.
//! - Divides a map that may pass 8,192 entries into segments, each a table
//!   that doubles alone: no insertion moves a whole large map.
//! - Its iteration order is that of the tables, not of the keys: a reader
//!   whose output depends on order sorts what it reads, and a table that
//!   needs range queries stays in `BTreeMap` / `ScopedMap`.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use crate::ids::{
    ConnectionGeneration, ConnectionKey, DeadlineToken, DeliveryId, EffectId, EffectSeq,
    InboundPacketId, OperationId, OperationSeq, OutboundPacketId, PayloadId, PayloadSeq,
    PublicationId, PublicationSeq, SessionId,
};
use crate::scoped_map::ScopedKey;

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
}

impl FlatKey for u64 {
    fn flat_hash(self) -> u64 {
        mix64(self)
    }
}

impl FlatKey for usize {
    fn flat_hash(self) -> u64 {
        mix64(self as u64)
    }
}

impl FlatKey for SessionId {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for ConnectionGeneration {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for DeadlineToken {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for OperationSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for PublicationSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for PayloadSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
    }
}

impl FlatKey for EffectSeq {
    fn flat_hash(self) -> u64 {
        mix64(self.get())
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

/// A place of a table.
type Place<K, V> = Option<(K, V)>;

/// The empty places a table grows into, or none when they were refused.
fn room<K, V>(places: usize) -> Option<Vec<Place<K, V>>> {
    let mut slots = Vec::new();
    slots.try_reserve_exact(places).ok()?;
    slots.resize_with(places, || None);
    Some(slots)
}

/// One open-addressed table: linear probing and backward-shift deletion
/// (zero tombstones, zero steady-state allocations). One place at least
/// stays empty, where every lookup ends.
#[derive(Clone, Debug)]
struct Table<K: FlatKey, V> {
    slots: Vec<Place<K, V>>,
    len: usize,
}

impl<K: FlatKey, V> Table<K, V> {
    const fn new() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
        }
    }

    fn clear(&mut self) {
        if self.len != 0 {
            for slot in &mut self.slots {
                *slot = None;
            }
            self.len = 0;
        }
    }

    /// Doubles the table, if `room` gives the places. Refused, the table
    /// goes on as it is while an entry more leaves a place empty, and each
    /// insertion asks again; only a full table cannot do without them.
    #[cold]
    #[inline(never)]
    fn grow(&mut self, room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>) {
        let new_cap = (self.slots.len() * 2).max(MIN_CAPACITY);
        let mut new_slots = match room(new_cap) {
            Some(slots) => slots,
            None if self.len + 1 < self.slots.len() => return,
            None => {
                let mut slots = Vec::with_capacity(new_cap);
                slots.resize_with(new_cap, || None);
                slots
            }
        };
        let mask = new_cap - 1;
        for (k, v) in self.slots.drain(..).flatten() {
            let mut idx = (k.flat_hash() as usize) & mask;
            while new_slots[idx].is_some() {
                idx = (idx + 1) & mask;
            }
            new_slots[idx] = Some((k, v));
        }
        self.slots = new_slots;
    }

    /// Whether the table doubles before it takes one more entry, `early`
    /// entries before it is half full.
    #[inline]
    fn needs_room(&self, early: usize) -> bool {
        (self.len + 1 + early) * 2 > self.slots.len()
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

    fn visited(&self, hash: u64, key: &K) -> usize {
        let Some(mask) = self.slots.len().checked_sub(1) else {
            return 0;
        };
        let home = (hash as usize) & mask;
        let mut visited = 1;
        while matches!(&self.slots[(home + visited - 1) & mask], Some((k, _)) if k != key) {
            visited += 1;
        }
        visited
    }

    #[inline]
    fn get(&self, hash: u64, key: K) -> Option<&V> {
        let idx = self.find_slot(hash, key)?;
        self.slots[idx].as_ref().map(|(_, v)| v)
    }

    #[inline]
    fn get_mut(&mut self, hash: u64, key: K) -> Option<&mut V> {
        let idx = self.find_slot(hash, key)?;
        self.slots[idx].as_mut().map(|(_, v)| v)
    }

    /// Inserts in a table that has room.
    #[inline]
    fn insert(&mut self, hash: u64, key: K, value: V) -> Option<V> {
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

    /// `insert`, the value made only for a new key.
    #[inline]
    fn get_or_insert_with(&mut self, hash: u64, key: K, f: impl FnOnce() -> V) -> &mut V {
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

    #[inline]
    fn remove(&mut self, hash: u64, key: K) -> Option<V> {
        let idx = self.find_slot(hash, key)?;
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

    fn retain(&mut self, f: &mut impl FnMut(&K, &mut V) -> bool) {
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
}

/// The entries one segment holds in a map at its limit, a few in a hundred
/// more or less: no insertion moves more of them.
const SEGMENT_ENTRIES: usize = 4_096;
/// 256 segments at most: enough for a million entries.
const MAX_SEGMENT_BITS: u32 = 8;

/// The tables of a map that may pass 8,192 entries. Each doubles alone.
#[derive(Clone, Debug)]
struct Segments<K: FlatKey, V> {
    /// `1 << bits` tables, made at the first insertion.
    tables: Vec<Table<K, V>>,
    /// Never 0.
    bits: u32,
}

impl<K: FlatKey, V> Segments<K, V> {
    /// The segment of a key by its hash. The hash alone spreads some keys
    /// at a fixed distance from one another over a few segments only, and
    /// its low bits already choose the place in the segment: one more
    /// multiplication separates the two.
    #[inline]
    fn at(bits: u32, hash: u64) -> usize {
        (hash.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (64 - bits)) as usize
    }

    #[inline]
    fn table(&self, hash: u64) -> Option<&Table<K, V>> {
        self.tables.get(Self::at(self.bits, hash))
    }

    /// The table that takes one more key, with room for it. It doubles some
    /// entries before it is half full: none in the first segment, up to an
    /// eighth of its places in the last one. Keys that fill the segments
    /// evenly, as those of a counter do, then double them one after the
    /// other.
    #[inline]
    fn table_with_room(
        &mut self,
        hash: u64,
        room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>,
    ) -> &mut Table<K, V> {
        if self.tables.is_empty() {
            self.tables = (0..1usize << self.bits).map(|_| Table::new()).collect();
        }
        let at = Self::at(self.bits, hash);
        let table = &mut self.tables[at];
        if table.needs_room((table.slots.len() * at) >> (self.bits + 3)) {
            table.grow(room);
        }
        table
    }

    #[inline(never)]
    fn get(&self, hash: u64, key: K) -> Option<&V> {
        self.table(hash)?.get(hash, key)
    }

    #[inline(never)]
    fn get_mut(&mut self, hash: u64, key: K) -> Option<&mut V> {
        let at = Self::at(self.bits, hash);
        self.tables.get_mut(at)?.get_mut(hash, key)
    }

    #[inline(never)]
    fn insert(
        &mut self,
        hash: u64,
        key: K,
        value: V,
        room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>,
    ) -> Option<V> {
        self.table_with_room(hash, room).insert(hash, key, value)
    }

    #[inline(never)]
    fn get_or_insert_with(
        &mut self,
        hash: u64,
        key: K,
        f: impl FnOnce() -> V,
        room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>,
    ) -> &mut V {
        self.table_with_room(hash, room)
            .get_or_insert_with(hash, key, f)
    }

    #[inline(never)]
    fn remove(&mut self, hash: u64, key: K) -> Option<V> {
        let at = Self::at(self.bits, hash);
        self.tables.get_mut(at)?.remove(hash, key)
    }
}

/// Deterministic open-addressed hash map (zero tombstones, zero
/// steady-state allocations).
///
/// A map made for more than 8,192 entries (`with_limit`) is divided into
/// segments, whose number is fixed then: an insertion moves the entries of
/// one segment at most, never those of the whole map.
///
#[derive(Clone, Debug)]
pub struct FlatMap<K: FlatKey, V> {
    /// The entries, while the map is in one table. The table of a divided
    /// map has no place, and only its `len` counts, that of the whole map:
    /// the tests an operation makes on it anyway, for a place or for room,
    /// lead to the segments, and a map in one table pays nothing for them.
    table: Table<K, V>,
    segments: Option<Box<Segments<K, V>>>,
}

impl<K: FlatKey, V> Default for FlatMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: FlatKey, V> FlatMap<K, V> {
    /// A map of a few thousand entries at most, in one table.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            table: Table::new(),
            segments: None,
        }
    }

    /// A map its user keeps at `limit` entries at most. It holds no place
    /// before its first entry.
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        if limit <= 2 * SEGMENT_ENTRIES {
            return Self::new();
        }
        let segments = limit.div_ceil(SEGMENT_ENTRIES).next_power_of_two();
        Self::of_segments(segments.trailing_zeros().min(MAX_SEGMENT_BITS))
    }

    fn of_segments(bits: u32) -> Self {
        Self {
            table: Table::new(),
            segments: Some(Box::new(Segments {
                tables: Vec::new(),
                bits,
            })),
        }
    }

    /// An empty map for as many entries as this one.
    fn emptied(&self) -> Self {
        self.segments
            .as_ref()
            .map_or_else(Self::new, |segments| Self::of_segments(segments.bits))
    }

    fn tables(&self) -> &[Table<K, V>] {
        match &self.segments {
            None => core::slice::from_ref(&self.table),
            Some(segments) => &segments.tables,
        }
    }

    fn tables_mut(&mut self) -> &mut [Table<K, V>] {
        match &mut self.segments {
            None => core::slice::from_mut(&mut self.table),
            Some(segments) => &mut segments.tables,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.table.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The places a walk (`iter`, `keys`, `values`) visits: the capacity
    /// the map grew to, whatever it holds now.
    #[must_use]
    pub fn slots(&self) -> usize {
        self.tables().iter().map(|table| table.slots.len()).sum()
    }

    pub fn clear(&mut self) {
        for table in self.tables_mut() {
            table.clear();
        }
        self.table.len = 0;
    }

    /// The places a lookup of `key` visits, the last one included: its own,
    /// or the empty one that shows it is absent. None in a table that never
    /// held anything.
    #[must_use]
    pub fn visited(&self, key: &K) -> usize {
        let hash = key.flat_hash();
        match &self.segments {
            None => self.table.visited(hash, key),
            Some(segments) => segments
                .table(hash)
                .map_or(0, |table| table.visited(hash, key)),
        }
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        let hash = key.flat_hash();
        if self.table.slots.is_empty() {
            return self.segments.as_ref()?.get(hash, *key);
        }
        self.table.get(hash, *key)
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let hash = key.flat_hash();
        if self.table.slots.is_empty() {
            return self.segments.as_mut()?.get_mut(hash, *key);
        }
        self.table.get_mut(hash, *key)
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.insert_in(key, value, room)
    }

    /// `insert`, the places of a table that grows given by `room`.
    #[inline]
    fn insert_in(
        &mut self,
        key: K,
        value: V,
        room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>,
    ) -> Option<V> {
        let hash = key.flat_hash();
        if self.table.needs_room(0) {
            if let Some(segments) = &mut self.segments {
                let old = segments.insert(hash, key, value, room);
                self.table.len += usize::from(old.is_none());
                return old;
            }
            self.table.grow(room);
        }
        self.table.insert(hash, key, value)
    }

    #[inline]
    pub fn get_or_insert_with(&mut self, key: K, f: impl FnOnce() -> V) -> &mut V {
        self.get_or_insert_in(key, f, room)
    }

    /// `get_or_insert_with`, the places of a table that grows given by
    /// `room`.
    #[inline]
    fn get_or_insert_in(
        &mut self,
        key: K,
        f: impl FnOnce() -> V,
        room: impl FnOnce(usize) -> Option<Vec<Place<K, V>>>,
    ) -> &mut V {
        let hash = key.flat_hash();
        if self.table.needs_room(0) {
            if let Some(segments) = &mut self.segments {
                let len = &mut self.table.len;
                let f = || {
                    *len += 1;
                    f()
                };
                return segments.get_or_insert_with(hash, key, f, room);
            }
            self.table.grow(room);
        }
        self.table.get_or_insert_with(hash, key, f)
    }

    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        self.get_or_insert_with(key, V::default)
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let hash = key.flat_hash();
        if self.table.slots.is_empty() {
            let removed = self.segments.as_mut()?.remove(hash, *key);
            self.table.len -= usize::from(removed.is_some());
            return removed;
        }
        self.table.remove(hash, *key)
    }

    /// Keeps the entries `f` accepts. `f` sees every entry once.
    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut V) -> bool) {
        for table in self.tables_mut() {
            table.retain(&mut f);
        }
        self.table.len = self.tables().iter().map(|table| table.len).sum();
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.tables()
            .iter()
            .flat_map(|table| &table.slots)
            .filter_map(|slot| slot.as_ref().map(|(k, v)| (k, v)))
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> + '_ {
        self.tables_mut()
            .iter_mut()
            .flat_map(|table| &mut table.slots)
            .filter_map(|slot| slot.as_mut().map(|(k, v)| (&*k, v)))
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.iter().map(|(_, v)| v)
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> + '_ {
        self.iter_mut().map(|(_, v)| v)
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        let segments = self.segments.map_or_else(Vec::new, |parts| parts.tables);
        core::iter::once(self.table)
            .chain(segments)
            .flat_map(|table| table.slots)
            .flatten()
    }
}

impl<K: FlatKey + Ord, V: PartialEq> PartialEq<BTreeMap<K, V>> for FlatMap<K, V> {
    fn eq(&self, other: &BTreeMap<K, V>) -> bool {
        self.len() == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: PartialEq> PartialEq for FlatMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<K: FlatKey, V: Eq> Eq for FlatMap<K, V> {}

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

    /// A set its user keeps at `limit` keys at most (`FlatMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            inner: FlatMap::with_limit(limit),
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
/// Active-scope keys live in a compact `FlatMap<K::Local, V>` (8-byte keys,
/// zero steady-state allocations, backward-shift deletion), while keys from
/// recovered prior epochs fall back to a cold `BTreeMap<K, V>`.
///
/// The active scope is that of the first key received, until a key of a
/// later run arrives: its scope then becomes the active one, and what the
/// compact map held moves to the fallback. A table rebuilt after a restart
/// receives what earlier runs left before the keys of its own run.
#[derive(Clone, Debug)]
pub struct ScopedFlatMap<K: ScopedKey, V>
where
    K::Local: FlatKey,
{
    hot_scope: Option<K::Scope>,
    hot: FlatMap<K::Local, V>,
    cold: BTreeMap<K, V>,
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
    #[must_use]
    pub const fn new() -> Self {
        Self {
            hot_scope: None,
            hot: FlatMap::new(),
            cold: BTreeMap::new(),
        }
    }

    /// A map its user keeps at `limit` entries at most
    /// (`FlatMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            hot_scope: None,
            hot: FlatMap::with_limit(limit),
            cold: BTreeMap::new(),
        }
    }

    #[must_use]
    pub const fn with_scope(scope: K::Scope) -> Self {
        Self {
            hot_scope: Some(scope),
            hot: FlatMap::new(),
            cold: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.hot.len() + self.cold.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.cold.is_empty()
    }

    pub fn clear(&mut self) {
        self.hot.clear();
        self.cold.clear();
    }

    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        if self.hot_scope == Some(key.scope()) {
            self.hot.contains_key(&key.local())
        } else {
            self.cold.contains_key(key)
        }
    }

    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get(&key.local())
        } else {
            self.cold.get(key)
        }
    }

    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get_mut(&key.local())
        } else {
            self.cold.get_mut(key)
        }
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if hot == scope => self.hot.insert(key.local(), value),
            Some(hot) if !K::later_run(scope, hot) => self.cold.insert(key, value),
            _ => {
                self.activate(scope);
                self.hot.insert(key.local(), value)
            }
        }
    }

    /// Makes `scope` the active one: none was, or `scope` is of a later
    /// run. No key of `scope` is in the fallback, since the first of them
    /// comes here.
    fn activate(&mut self, scope: K::Scope) {
        if let Some(earlier) = self.hot_scope.replace(scope) {
            let emptied = self.hot.emptied();
            for (local, value) in core::mem::replace(&mut self.hot, emptied).into_entries() {
                self.cold.insert(K::from_parts(earlier, local), value);
            }
        }
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.remove(&key.local())
        } else {
            self.cold.remove(key)
        }
    }

    pub fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if hot == scope => self.hot.get_or_insert_default(key.local()),
            Some(hot) if !K::later_run(scope, hot) => self.cold.entry(key).or_default(),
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
        self.cold.retain(|k, value| f(*k, value));
    }

    pub fn iter(&self) -> impl Iterator<Item = (K, &V)> + '_ {
        let hot_scope = self.hot_scope;
        self.hot
            .iter()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, *local), value))
            })
            .chain(self.cold.iter().map(|(k, v)| (*k, v)))
    }

    pub fn keys(&self) -> impl Iterator<Item = K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.hot.values().chain(self.cold.values())
    }
}

const SEQ_RING_MIN: usize = 64;
const SEQ_RING_MAX: usize = 16_384;

/// Direct-indexed O(1) ring map for monotonically increasing sequence keys,
/// backed by a cold [`FlatMap`] overflow for rare wrap-around collisions.
///
/// Allocates zero bytes when empty (no idle RSS cost). On steady-state
/// monotonic keys whose live span fits the ring, `get`, `get_mut`,
/// `remove` and `insert` perform a single bitmask array index with zero
/// hashing, zero linear probing, and zero backward-shift deletion. Only
/// `insert` grows the ring (up to its maximum) when collisions spill;
/// [`Self::get_or_insert_default`] never does, so keys it inserts beyond
/// the ring's occupancy live in the overflow map.
#[derive(Clone, Debug)]
pub struct SeqMap<K: SeqKey, V> {
    ring: Vec<Option<(K, V)>>,
    ring_len: usize,
    overflow: FlatMap<K, V>,
}

impl<K: SeqKey, V> Default for SeqMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: SeqKey, V> SeqMap<K, V> {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            ring: Vec::new(),
            ring_len: 0,
            overflow: FlatMap::new(),
        }
    }

    /// A map its user keeps at `limit` entries at most, which the overflow
    /// may all have to hold (`FlatMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            ring: Vec::new(),
            ring_len: 0,
            overflow: FlatMap::with_limit(limit),
        }
    }

    /// An empty map for as many entries as this one.
    fn emptied(&self) -> Self {
        Self {
            ring: Vec::new(),
            ring_len: 0,
            overflow: self.overflow.emptied(),
        }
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
            for slot in &mut self.ring {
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
        let mut new_ring: Vec<Option<(K, V)>> = Vec::with_capacity(cap);
        new_ring.resize_with(cap, || None);
        let mut new_overflow = self.overflow.emptied();
        let mut new_ring_len = 0usize;
        for (k, v) in self.ring.drain(..).flatten() {
            let idx = (k.seq_u64() as usize) & mask;
            if new_ring[idx].is_none() {
                new_ring[idx] = Some((k, v));
                new_ring_len += 1;
            } else {
                new_overflow.insert(k, v);
            }
        }
        for (k, v) in core::mem::take(&mut self.overflow).into_entries() {
            let idx = (k.seq_u64() as usize) & mask;
            if new_ring[idx].is_none() {
                new_ring[idx] = Some((k, v));
                new_ring_len += 1;
            } else {
                new_overflow.insert(k, v);
            }
        }
        self.ring = new_ring;
        self.ring_len = new_ring_len;
        self.overflow = new_overflow;
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        let cap = self.ring.len();
        if cap == 0 {
            return false;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if let Some((k, _)) = &self.ring[idx]
            && *k == *key
        {
            return true;
        }
        !self.overflow.is_empty() && self.overflow_contains(key)
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        let cap = self.ring.len();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if let Some((k, v)) = &self.ring[idx]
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
        let cap = self.ring.len();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(&self.ring[idx], Some((k, _)) if *k == *key) {
            return self.ring[idx].as_mut().map(|(_, v)| v);
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow_get_mut(key)
        }
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.ring.is_empty() {
            self.grow_ring(SEQ_RING_MIN);
        }
        let cap = self.ring.len();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        match &mut self.ring[idx] {
            None => {
                if !self.overflow.is_empty() {
                    let prev = self.overflow_remove(&key);
                    self.ring[idx] = Some((key, value));
                    self.ring_len += 1;
                    return prev;
                }
                self.ring[idx] = Some((key, value));
                self.ring_len += 1;
                None
            }
            Some((k, v)) if *k == key => Some(core::mem::replace(v, value)),
            Some(_) => self.insert_collision(key, value),
        }
    }

    #[cold]
    #[inline(never)]
    fn insert_collision(&mut self, key: K, value: V) -> Option<V> {
        if let Some(prev) = self.overflow.insert(key, value) {
            return Some(prev);
        }
        let cap = self.ring.len();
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
        if self.ring.is_empty() {
            self.grow_ring(SEQ_RING_MIN);
        }
        let cap = self.ring.len();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(&self.ring[idx], Some((k, _)) if *k == key) {
            return match &mut self.ring[idx] {
                Some((_, v)) => v,
                None => unreachable_slot(),
            };
        }
        if self.ring[idx].is_none() && self.overflow.is_empty() {
            self.ring[idx] = Some((key, V::default()));
            self.ring_len += 1;
            return match &mut self.ring[idx] {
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
        let cap = self.ring.len();
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if self.ring[idx].is_none() {
            let val = self.overflow.remove(&key).unwrap_or_default();
            self.ring[idx] = Some((key, val));
            self.ring_len += 1;
            return match &mut self.ring[idx] {
                Some((_, v)) => v,
                None => unreachable_slot(),
            };
        }
        self.overflow.get_or_insert_default(key)
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let cap = self.ring.len();
        if cap == 0 {
            return None;
        }
        let idx = (key.seq_u64() as usize) & (cap - 1);
        if matches!(&self.ring[idx], Some((k, _)) if *k == *key) {
            self.ring_len -= 1;
            return self.ring[idx].take().map(|(_, v)| v);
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
            for slot in &mut self.ring {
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
            .iter()
            .filter_map(|s| s.as_ref().map(|(k, v)| (k, v)))
            .chain(self.overflow.iter())
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.ring
            .iter()
            .filter_map(|s| s.as_ref().map(|(_, v)| v))
            .chain(self.overflow.values())
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.ring
            .into_iter()
            .flatten()
            .chain(self.overflow.into_entries())
    }
}

/// Prefix-stripped direct-indexed O(1) map for scoped monotonic identifiers.
///
/// Active-scope keys use a zero-hash [`SeqMap<K::Local, V>`] ring; keys from
/// recovered prior epochs fall back to a cold `BTreeMap<K, V>`.
#[derive(Clone, Debug)]
pub struct ScopedSeqMap<K: ScopedKey, V>
where
    K::Local: SeqKey,
{
    hot_scope: Option<K::Scope>,
    hot: SeqMap<K::Local, V>,
    cold: BTreeMap<K, V>,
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
    #[must_use]
    pub const fn new() -> Self {
        Self {
            hot_scope: None,
            hot: SeqMap::new(),
            cold: BTreeMap::new(),
        }
    }

    /// A map its user keeps at `limit` entries at most
    /// (`SeqMap::with_limit`).
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            hot_scope: None,
            hot: SeqMap::with_limit(limit),
            cold: BTreeMap::new(),
        }
    }

    /// `with_limit`, for a map whose keys are those of `scope` first.
    #[must_use]
    pub fn with_scope(scope: K::Scope, limit: usize) -> Self {
        Self {
            hot_scope: Some(scope),
            ..Self::with_limit(limit)
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.hot.len() + self.cold.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.cold.is_empty()
    }

    pub fn clear(&mut self) {
        self.hot.clear();
        self.cold.clear();
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        if self.hot_scope == Some(key.scope()) {
            self.hot.contains_key(&key.local())
        } else {
            self.cold_contains(key)
        }
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get(&key.local())
        } else {
            self.cold_get(key)
        }
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.get_mut(&key.local())
        } else {
            self.cold_get_mut(key)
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

    /// A key of an earlier run goes to the cold map; one of a later run
    /// makes its run the hot one.
    #[cold]
    #[inline(never)]
    fn insert_other_scope(&mut self, key: K, value: V) -> Option<V> {
        let scope = key.scope();
        match self.hot_scope {
            Some(hot) if !K::later_run(scope, hot) => self.cold.insert(key, value),
            _ => {
                self.activate(scope);
                self.hot.insert(key.local(), value)
            }
        }
    }

    // The cold map holds the keys of earlier runs, rare on a hot path.
    #[cold]
    #[inline(never)]
    fn cold_contains(&self, key: &K) -> bool {
        self.cold.contains_key(key)
    }

    #[cold]
    #[inline(never)]
    fn cold_get(&self, key: &K) -> Option<&V> {
        self.cold.get(key)
    }

    #[cold]
    #[inline(never)]
    fn cold_get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.cold.get_mut(key)
    }

    #[cold]
    #[inline(never)]
    fn cold_remove(&mut self, key: &K) -> Option<V> {
        self.cold.remove(key)
    }

    #[cold]
    #[inline(never)]
    fn activate(&mut self, scope: K::Scope) {
        if let Some(earlier) = self.hot_scope.replace(scope) {
            let emptied = self.hot.emptied();
            for (local, value) in core::mem::replace(&mut self.hot, emptied).into_entries() {
                self.cold.insert(K::from_parts(earlier, local), value);
            }
        }
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        if self.hot_scope == Some(key.scope()) {
            self.hot.remove(&key.local())
        } else {
            self.cold_remove(key)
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
            Some(hot) if !K::later_run(scope, hot) => self.cold.entry(key).or_default(),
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
        self.cold.retain(|k, value| f(*k, value));
    }

    pub fn iter(&self) -> impl Iterator<Item = (K, &V)> + '_ {
        let hot_scope = self.hot_scope;
        self.hot
            .iter()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, *local), value))
            })
            .chain(self.cold.iter().map(|(k, v)| (*k, v)))
    }

    pub fn keys(&self) -> impl Iterator<Item = K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.hot.values().chain(self.cold.values())
    }

    /// The entries by value, in the order of `iter`.
    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        let hot_scope = self.hot_scope;
        self.hot
            .into_entries()
            .filter_map(move |(local, value)| {
                hot_scope.map(|scope| (K::from_parts(scope, local), value))
            })
            .chain(self.cold)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{LogicalOwnerId, RunEpoch, StoreIncarnation};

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

    /// Operations at random on maps of 1, 4, 32 and 256 segments, in
    /// stretches where every doubling is refused and stretches where none
    /// is: every answer is that of an ordered map.
    #[test]
    fn segments_match_an_ordered_map_whatever_doubling_is_refused() {
        for (limit, segments) in [(8_192, 1), (16_384, 4), (100_000, 32), (1_000_000, 256)] {
            let mut map: FlatMap<u64, u64> = FlatMap::with_limit(limit);
            let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
            let mut rng: u64 = 0x5e9_3e47 ^ limit as u64;
            let mut next = || {
                rng = rng
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                rng >> 20
            };
            assert_eq!(map.slots(), 0);
            let (mut refused, mut fullest) = (0, 0);
            for step in 0..60_000u64 {
                // A counter's latest keys, and keys from anywhere.
                let key = match next() % 3 {
                    0 => next() % 40_000,
                    _ => 1 << 40 | step.saturating_sub(next() % 20_000),
                };
                let refuses = step / 3_000 % 2 == 1;
                let grant = |places| if refuses { None } else { room(places) };
                let mut asked = false;
                match next() % 8 {
                    0..=3 => {
                        let ask = |places| {
                            asked = true;
                            grant(places)
                        };
                        assert_eq!(map.insert_in(key, step, ask), oracle.insert(key, step));
                    }
                    4 => {
                        let ask = |places| {
                            asked = true;
                            grant(places)
                        };
                        let value = map.get_or_insert_in(key, || step, ask);
                        assert_eq!(value, oracle.entry(key).or_insert(step));
                        *value += 1;
                        *oracle.get_mut(&key).unwrap() += 1;
                    }
                    5 => assert_eq!(map.remove(&key), oracle.remove(&key)),
                    6 => assert_eq!(map.get_mut(&key), oracle.get_mut(&key)),
                    _ => assert_eq!(map.contains_key(&key), oracle.contains_key(&key)),
                }
                assert_eq!(map.len(), oracle.len());
                refused += usize::from(asked && refuses);
                if step % 1_000 == 0 {
                    for table in map.tables().iter().filter(|table| table.len > 0) {
                        fullest = fullest.max(100 * table.len / table.slots.len());
                    }
                    assert!(map == oracle);
                }
                if step % 20_000 == 19_999 {
                    map.retain(|k, v| (k + *v) % 3 == 0);
                    oracle.retain(|k, v| (k + *v) % 3 == 0);
                    assert!(map == oracle);
                }
            }
            assert_eq!(map.tables().len(), segments);
            // A refused table went on past its load limit.
            assert!(refused > 0 && fullest > 60, "{refused} {fullest}");
            let mut entries: Vec<(u64, u64)> = map.clone().into_entries().collect();
            entries.sort_unstable();
            assert_eq!(entries, oracle.into_iter().collect::<Vec<_>>());
            map.clear();
            assert!(map.is_empty() && map.iter().next().is_none());
        }
    }

    /// The entries the insertion of `key` moved: those its table held when
    /// it doubled.
    fn moved_by(map: &mut FlatMap<u64, u64>, key: u64) -> usize {
        let mut doubled = false;
        map.insert_in(key, key, |places| {
            doubled = true;
            room(places)
        });
        let table = match &map.segments {
            None => &map.table,
            Some(segments) => segments.table(key.flat_hash()).unwrap(),
        };
        if doubled { table.len - 1 } else { 0 }
    }

    /// Up to a million entries, no insertion moves more than 4,096 of them,
    /// nor any 1,000 successive ones more than 20,480: for the keys of a
    /// counter, and for keys at a distance that the high bits of the hash
    /// alone gather in a few segments.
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
            let mut map = FlatMap::with_limit(limit);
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
            assert!(longest <= SEGMENT_ENTRIES, "{longest}");
            assert!(longest_burst <= 5 * SEGMENT_ENTRIES, "{longest_burst}");
        }
    }

    /// A map keeps its number of segments when its ring grows and when the
    /// keys of a later run empty it.
    #[test]
    fn a_ring_or_a_run_that_changes_keeps_the_segments() {
        let segments = |map: &ScopedSeqMap<OperationId, u64>| {
            let segments = map.hot.overflow.segments.as_ref();
            segments.map_or(1, |segments| 1 << segments.bits)
        };
        let mut map: ScopedSeqMap<OperationId, u64> = ScopedSeqMap::with_limit(100_000);
        let mut flat: ScopedFlatMap<OperationId, u64> = ScopedFlatMap::with_limit(100_000);
        assert_eq!(segments(&map), 32);
        for sequence in 0..100 {
            map.insert(operation(1, 0, sequence * 64), sequence);
            flat.insert(operation(1, 0, sequence * 64), sequence);
        }
        assert!(map.hot.ring.len() > SEQ_RING_MIN);
        assert_eq!(segments(&map), 32);
        for sequence in 0..100 {
            map.insert(operation(2, 0, sequence), sequence);
            flat.insert(operation(2, 0, sequence), sequence);
        }
        assert_eq!((map.len(), flat.len()), (200, 200));
        assert_eq!(segments(&map), 32);
        assert_eq!(flat.hot.tables().len(), 32);
    }

    #[test]
    fn scoped_flat_map_hot_and_cold_scopes() {
        let inc = StoreIncarnation::new(1);
        let owner = LogicalOwnerId::new(1);
        let hot_ep = RunEpoch::new(2);
        let cold_ep = RunEpoch::new(1);
        let mut map: ScopedFlatMap<OperationId, u64> =
            ScopedFlatMap::with_scope((inc, hot_ep, owner));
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
