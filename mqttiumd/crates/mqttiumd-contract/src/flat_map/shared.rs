//! Maps whose rows a second map can read while the first goes on changing:
//! the state that a rotation of the log writes, shared in place of a copy.
//!
//! The rows are in small parts: tables of about 256 rows, and blocks of 64
//! places for those of the last messages. After `share`, a part is copied
//! when the map first changes it, or taken back where the other map is gone
//! by then. Rows that come and go together share their part ([`BlockKey`]),
//! so few are copied. Messages that come and go in their order, as many at
//! any time, allocate nothing beside those copies.
//!
//! When a large backlog empties, one removal in some hundred thousand takes
//! milliseconds: the allocator then gives memory back to the system, in one
//! piece.

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::mem;
use core::ops::Deref;

use super::{FlatKey, combine64, mix64};
use crate::ids::{PayloadSeq, PublicationSeq};
use crate::scoped_map::ScopedKey;

mod part;
mod places;
mod table;
use part::Part;
pub use places::SharedPlaces;
use table::Table;

const BLOCK_PLACES: usize = 64;

/// The parts of a map to visit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Walk {
    All,
    /// Those that may have a row that came or changed since the map was last
    /// settled (`settle`), with the other rows they have.
    Changed,
}

impl Walk {
    #[inline]
    fn visits<T: Default>(self, part: &Part<T>) -> bool {
        self == Self::All || part.changed()
    }
}

/// A key, the block it is in, and which of its 64 places it has there.
pub trait BlockKey: FlatKey {
    fn place(self) -> (u64, usize);
}

/// The block of 64 consecutive numbers that holds `number`, and its place
/// there. The blocks of a run of 2^20 numbers follow one another, and
/// `SharedMap::at` spreads them evenly; only the run is hashed. A plain
/// multiplication gathers numbers at some distances, one in 832,040 for
/// example, in a few tables; the hash of the block scatters numbers in a row.
#[inline]
fn place_of(number: u64) -> (u64, usize) {
    let block = (number >> 6).wrapping_add(mix64(number >> 20));
    (block, number as usize % BLOCK_PLACES)
}

impl BlockKey for u64 {
    #[inline]
    fn place(self) -> (u64, usize) {
        place_of(self)
    }
}

impl BlockKey for PublicationSeq {
    #[inline]
    fn place(self) -> (u64, usize) {
        place_of(self.get())
    }
}

impl BlockKey for PayloadSeq {
    #[inline]
    fn place(self) -> (u64, usize) {
        place_of(self.get())
    }
}

/// The copies of a message. A block has 2^k indexes, from 2^k on, of
/// 2^(6 - k) consecutive messages: 64 messages to one session are one block,
/// a message to 64 sessions is in seven. From index 64 on, 64 indexes of one
/// message are a block.
impl BlockKey for (PublicationSeq, u32) {
    #[inline]
    fn place(self) -> (u64, usize) {
        let (message, index) = (self.0.get(), u64::from(self.1));
        if index == 0 {
            return place_of(message);
        }
        if index >> 6 != 0 {
            let block = combine64(message, index >> 6);
            return (block, index as usize % BLOCK_PLACES);
        }
        let k = index.ilog2();
        let (block, place) = place_of(message << k | (index - (1 << k)));
        // The blocks of each k, apart from the others in the ring.
        let apart = u64::from(k + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (block.wrapping_add(apart), place)
    }
}

/// The rows for which a map has one table more.
const TABLE_ROWS: usize = 256;

/// A map in small tables, whose number follows the rows it holds: an
/// insertion adds one where there are `TABLE_ROWS` rows for each, a removal
/// takes one away where there are half of that. Either moves the rows of
/// one table only.
#[derive(Debug)]
pub struct SharedMap<K: BlockKey, V> {
    tables: Vec<Part<Table<K, V>>>,
    len: usize,
}

impl<K: BlockKey, V> Default for SharedMap<K, V> {
    fn default() -> Self {
        Self {
            tables: Vec::new(),
            len: 0,
        }
    }
}

/// What a map held when it was shared, to read.
///
/// ```compile_fail,E0596
/// # use mqttiumd_contract::flat_map::shared::SharedMap;
/// let mut map = SharedMap::<u64, u64>::new();
/// map.share().insert(1, 1);
/// ```
#[derive(Debug)]
pub struct View<M>(M);

impl<M> View<M> {
    /// The same rows in what `with` makes of them.
    pub fn map<N>(self, with: impl FnOnce(M) -> N) -> View<N> {
        View(with(self.0))
    }

    /// Those of both.
    pub fn zip<N>(self, other: View<N>) -> View<(M, N)> {
        View((self.0, other.0))
    }
}

impl<M> Deref for View<M> {
    type Target = M;

    fn deref(&self) -> &M {
        &self.0
    }
}

impl<K: BlockKey, V> SharedMap<K, V> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The table of a key among `tables`. The multiplication spreads
    /// successive blocks in its high bits; they are read from the highest
    /// down, so that a table more takes its rows from one other table, the
    /// one with its number less the highest bit (`parent`).
    #[inline]
    fn at(key: K, tables: usize) -> usize {
        let spread = key.place().0.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mask = tables.next_power_of_two() - 1;
        let at = spread.reverse_bits() as usize & mask;
        if at < tables { at } else { at & (mask >> 1) }
    }

    /// The table that holds the rows of table `at` while there is none.
    fn parent(at: usize) -> usize {
        at ^ (1 << at.ilog2())
    }

    /// The table of `key` and its place there, the same in a copy of the
    /// table. To look for a row copies nothing.
    #[inline]
    fn find(&self, key: &K) -> Option<(usize, usize)> {
        let at = Self::at(*key, self.tables.len());
        Some((at, self.tables.get(at)?.read().find(key.flat_hash(), key)?))
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        let (at, place) = self.find(key)?;
        Some(self.tables[at].read().row(place))
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let (at, place) = self.find(key)?;
        Some(self.tables[at].write().row_mut(place))
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.len >= TABLE_ROWS * self.tables.len() {
            self.add_table();
        }
        let at = Self::at(key, self.tables.len());
        let old = self.tables[at].write().insert(key, value);
        self.len += usize::from(old.is_none());
        old
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let (at, place) = self.find(key)?;
        let removed = self.tables[at].write().remove(place)?;
        self.len -= 1;
        if self.len < TABLE_ROWS / 2 * (self.tables.len() - 1) {
            self.take_table_away();
        }
        Some(removed)
    }

    #[cold]
    #[inline(never)]
    fn add_table(&mut self) {
        let added = self.tables.len();
        self.tables.push(Part::default());
        if added != 0 {
            let parent = Self::parent(added);
            let split = mem::take(&mut self.tables[parent]);
            // Each takes about half of the rows.
            let places = split.read().places() / 2;
            for at in [parent, added] {
                self.tables[at] = Part::Own(Table::with_places(places));
            }
            self.place(split);
        }
    }

    #[cold]
    #[inline(never)]
    fn take_table_away(&mut self) {
        if let Some(last) = self.tables.pop() {
            self.place(last);
        }
    }

    /// Puts the rows of a table where they belong now.
    fn place(&mut self, table: Part<Table<K, V>>) {
        for (key, value) in table.into_inner().into_rows() {
            let at = Self::at(key, self.tables.len());
            self.tables[at].write().insert(key, value);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.iter_of(Walk::All)
    }

    /// The rows of the parts that `walk` visits.
    pub fn iter_of(&self, walk: Walk) -> impl Iterator<Item = (&K, &V)> + '_ {
        let tables = self.tables.iter().filter(move |table| walk.visits(table));
        tables.flat_map(|table| table.read().iter())
    }

    /// What changed so far is known ([`Walk::Changed`]). To call once shared.
    pub fn settle(&mut self) {
        self.tables.iter_mut().for_each(Part::settle);
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        (self.tables.into_iter()).flat_map(|table| table.into_inner().into_rows())
    }

    /// The same rows, for a reader. None is copied: this map copies a table
    /// when it first changes it, unless the reader is gone by then. To read,
    /// or to look for a row that is not there, copies nothing.
    ///
    /// It visits every table, with one small allocation for each that is not
    /// shared yet: its time follows the number of rows. The start of a
    /// rotation of the log, which shares the whole store, takes 1.9 ms of
    /// processor with 400,000 stored messages on a small 64-bit ARM computer.
    #[must_use]
    pub fn share(&mut self) -> View<Self>
    where
        V: Clone,
    {
        let share = |table: &mut Part<Table<K, V>>| {
            if table.read().is_empty() {
                Part::default()
            } else {
                table.share()
            }
        };
        View(Self {
            tables: self.tables.iter_mut().map(share).collect(),
            len: self.len,
        })
    }
}

/// A block of the ring, with 64 places while it holds a row, none before.
#[derive(Clone, Debug)]
struct Block<K, V> {
    places: Box<[Option<(K, V)>]>,
    rows: usize,
}

impl<K, V> Default for Block<K, V> {
    fn default() -> Self {
        Self {
            places: Box::default(),
            rows: 0,
        }
    }
}

impl<K, V> Default for Part<Block<K, V>> {
    fn default() -> Self {
        Self::Own(Block::default())
    }
}

const RING_BLOCKS: usize = 256;

/// A [`SharedMap`] for numbers that mostly come and go in their order. A new
/// row takes the place of its number in the ring, next to those before it. A
/// row that holds that place goes to the tables behind: those that wait make
/// room for those that pass.
#[derive(Debug)]
pub struct SharedSeqMap<K: BlockKey, V> {
    /// `RING_BLOCKS` of them, made at the first insertion.
    ring: Box<[Part<Block<K, V>>]>,
    /// The rows in the ring.
    rows: usize,
    /// The places of the last block that lost its rows, for the next to have
    /// some.
    spare: Box<[Option<(K, V)>]>,
    behind: SharedMap<K, V>,
}

impl<K: BlockKey, V> Default for SharedSeqMap<K, V> {
    fn default() -> Self {
        Self {
            ring: Box::default(),
            rows: 0,
            spare: Box::default(),
            behind: SharedMap::new(),
        }
    }
}

impl<K: BlockKey, V> SharedSeqMap<K, V> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.rows + self.behind.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The place of `key` in the ring, and the row that holds it.
    #[inline]
    fn at(&self, key: &K) -> (usize, usize, Option<&(K, V)>) {
        let (block, place) = key.place();
        let block = block as usize % RING_BLOCKS;
        let places = self.ring.get(block).map(|block| &block.read().places);
        let held = places.and_then(|places| places.get(place)?.as_ref());
        (block, place, held)
    }

    #[inline]
    #[must_use]
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    #[inline]
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&V> {
        match self.at(key).2 {
            Some((held, value)) if held == key => Some(value),
            _ if self.behind.is_empty() => None,
            _ => self.behind.get(key),
        }
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        match self.at(key) {
            (block, place, Some((held, _))) if held == key => {
                let row = self.ring[block].write().places[place].as_mut();
                row.map(|(_, value)| value)
            }
            _ if self.behind.is_empty() => None,
            _ => self.behind.get_mut(key),
        }
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.ring.is_empty() {
            self.ring = (0..RING_BLOCKS).map(|_| Part::default()).collect();
        }
        let (block, place) = key.place();
        let block = self.ring[block as usize % RING_BLOCKS].write();
        if block.places.is_empty() {
            block.places = mem::take(&mut self.spare);
            if block.places.is_empty() {
                block.places = (0..BLOCK_PLACES).map(|_| None).collect();
            }
        }
        match block.places[place].replace((key, value)) {
            Some((held, value)) if held == key => return Some(value),
            Some((held, value)) => {
                self.behind.insert(held, value);
            }
            None => {
                block.rows += 1;
                self.rows += 1;
            }
        }
        if self.behind.is_empty() {
            None
        } else {
            self.behind.remove(&key)
        }
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        match self.at(key) {
            (block, place, Some((held, _))) if held == key => {
                let block = self.ring[block].write();
                let removed = block.places[place].take();
                block.rows -= 1;
                if block.rows == 0 {
                    self.spare = mem::take(&mut block.places);
                }
                self.rows -= 1;
                removed.map(|(_, value)| value)
            }
            _ if self.behind.is_empty() => None,
            _ => self.behind.remove(key),
        }
    }

    /// Does without the ring once it has a block of rows at most: no more
    /// rows are to come, and a share then costs those that are left.
    fn close_ring(&mut self) {
        if self.rows > BLOCK_PLACES {
            return;
        }
        self.spare = Box::default();
        self.rows = 0;
        for block in mem::take(&mut self.ring) {
            for (key, value) in block.into_inner().places.into_iter().flatten() {
                self.behind.insert(key, value);
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        self.iter_of(Walk::All)
    }

    /// The rows of the parts that `walk` visits.
    pub fn iter_of(&self, walk: Walk) -> impl Iterator<Item = (&K, &V)> + '_ {
        let ring = self.ring.iter().filter(move |block| walk.visits(block));
        (ring.flat_map(|block| block.read().places.iter().flatten()))
            .map(|(key, value)| (key, value))
            .chain(self.behind.iter_of(walk))
    }

    /// What changed so far is known ([`Walk::Changed`]). To call once shared.
    pub fn settle(&mut self) {
        self.ring.iter_mut().for_each(Part::settle);
        self.behind.settle();
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        (self.ring.into_iter())
            .flat_map(|block| block.into_inner().places.into_iter().flatten())
            .chain(self.behind.into_entries())
    }

    /// The same rows, for a reader ([`SharedMap::share`]).
    #[must_use]
    pub fn share(&mut self) -> View<Self>
    where
        V: Clone,
    {
        let share = |block: &mut Part<Block<K, V>>| match block.read().rows {
            0 => Part::default(),
            _ => block.share(),
        };
        View(Self {
            ring: self.ring.iter_mut().map(share).collect(),
            rows: self.rows,
            spare: Box::default(),
            behind: self.behind.share().0,
        })
    }
}

type ScopeRows<K, V> = (
    <K as ScopedKey>::Scope,
    SharedSeqMap<<K as ScopedKey>::Local, V>,
);

/// A [`SharedSeqMap`] for the rows of each scope, a run of the broker and an
/// owner, whose keys it holds without their scope.
#[derive(Debug)]
pub struct ScopedSharedMap<K: ScopedKey, V>
where
    K::Local: BlockKey,
{
    /// In the order of the scopes. The last one is looked at first, and stays
    /// when it is empty: the messages of the present run come and go in it,
    /// and only it begins a ring.
    scopes: Vec<ScopeRows<K, V>>,
    len: usize,
}

impl<K: ScopedKey, V> Default for ScopedSharedMap<K, V>
where
    K::Local: BlockKey,
{
    fn default() -> Self {
        Self {
            scopes: Vec::new(),
            len: 0,
        }
    }
}

impl<K: ScopedKey, V> ScopedSharedMap<K, V>
where
    K::Local: BlockKey,
{
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Where the rows of `scope` are, or where they would be.
    #[inline]
    fn at(&self, scope: K::Scope) -> Result<usize, usize> {
        match self.scopes.last() {
            Some((last, _)) if *last == scope => Ok(self.scopes.len() - 1),
            _ => self.scopes.binary_search_by(|(held, _)| held.cmp(&scope)),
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
        let at = self.at(key.scope()).ok()?;
        self.scopes[at].1.get(&key.local())
    }

    #[inline]
    #[must_use]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let at = self.at(key.scope()).ok()?;
        self.scopes[at].1.get_mut(&key.local())
    }

    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let at = match self.at(key.scope()) {
            Ok(at) => at,
            Err(at) => self.add_scope(at, key.scope()),
        };
        let last = at + 1 == self.scopes.len();
        let rows = &mut self.scopes[at].1;
        let old = if last || !rows.ring.is_empty() {
            rows.insert(key.local(), value)
        } else {
            rows.behind.insert(key.local(), value)
        };
        self.len += usize::from(old.is_none());
        old
    }

    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let at = self.at(key.scope()).ok()?;
        let rows = &mut self.scopes[at].1;
        let removed = rows.remove(&key.local())?;
        self.len -= 1;
        if at + 1 < self.scopes.len() {
            self.leave(at);
        }
        Some(removed)
    }

    /// `scope` begins at `at`.
    #[cold]
    #[inline(never)]
    fn add_scope(&mut self, at: usize, scope: K::Scope) -> usize {
        let after = self.scopes.len();
        self.scopes.insert(at, (scope, SharedSeqMap::new()));
        if at == after && at > 0 {
            self.leave(at - 1);
        }
        self.at(scope).unwrap_or(at)
    }

    /// The scope at `at` is not the last, and holds fewer rows than before.
    #[cold]
    #[inline(never)]
    fn leave(&mut self, at: usize) {
        let rows = &mut self.scopes[at].1;
        if rows.is_empty() {
            self.scopes.remove(at);
        } else if !rows.ring.is_empty() {
            rows.close_ring();
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (K, &V)> + '_ {
        self.iter_of(Walk::All)
    }

    /// The rows of the parts that `walk` visits.
    pub fn iter_of(&self, walk: Walk) -> impl Iterator<Item = (K, &V)> + '_ {
        self.scopes.iter().flat_map(move |(scope, rows)| {
            rows.iter_of(walk)
                .map(|(local, value)| (K::from_parts(*scope, *local), value))
        })
    }

    /// What changed so far is known ([`Walk::Changed`]). To call once shared.
    pub fn settle(&mut self) {
        self.scopes.iter_mut().for_each(|(_, rows)| rows.settle());
    }

    pub fn into_entries(self) -> impl Iterator<Item = (K, V)> {
        self.scopes.into_iter().flat_map(|(scope, rows)| {
            rows.into_entries()
                .map(move |(local, value)| (K::from_parts(scope, local), value))
        })
    }

    /// The same rows, for a reader ([`SharedMap::share`]).
    #[must_use]
    pub fn share(&mut self) -> View<Self>
    where
        V: Clone,
    {
        let scopes = self.scopes.iter_mut();
        View(Self {
            scopes: scopes
                .map(|(scope, rows)| (*scope, rows.share().0))
                .collect(),
            len: self.len,
        })
    }
}

#[cfg(test)]
mod tests;
