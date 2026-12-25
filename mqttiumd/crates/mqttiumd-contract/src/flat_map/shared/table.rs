//! A table of a map: its rows side by side, and an index to find them.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem;

use super::{FlatKey, Part};
use crate::flat_map::MIN_CAPACITY;

/// The rows of a block. All the blocks of a table but the last are full.
const BLOCK_ROWS: usize = 32;

/// The bits of a mark that number its row. The eight others are of its hash.
const ROW_BITS: u32 = 24;

/// The rows of a table, side by side and in no order, and an index of them
/// by their hashes. The index has two to four places of four bytes for a
/// row; a table whose rows are themselves at these places, as those of a
/// [`FlatMap`](crate::flat_map::FlatMap), takes the room of two to four rows
/// for each.
#[derive(Clone, Debug)]
pub struct Table<K, V> {
    /// A power of two of places, half of them used at most: 0 for none, or
    /// the mark of a row.
    index: Box<[u32]>,
    blocks: Vec<Vec<(K, V)>>,
    len: usize,
    /// The rows removed since the index last shrank.
    removed: usize,
}

impl<K, V> Default for Table<K, V> {
    fn default() -> Self {
        Self {
            index: Box::default(),
            blocks: Vec::new(),
            len: 0,
            removed: 0,
        }
    }
}

impl<K: FlatKey, V> Default for Part<Table<K, V>> {
    fn default() -> Self {
        Self::Own(Table::default())
    }
}

/// The mark of the row numbered `row`, whose key has `hash`. The rows of a
/// map are spread over tables of 256 on average: the fullest has a few times
/// that, never 2^24.
#[inline]
fn mark(hash: u64, row: usize) -> u32 {
    assert!(row < (1 << ROW_BITS) - 1, "2^24 rows in a table");
    bits(hash) | (row as u32 + 1)
}

/// The bits of a hash that its mark has.
#[inline]
const fn bits(hash: u64) -> u32 {
    ((hash >> 56) as u32) << ROW_BITS
}

/// The number of the row that a mark is of.
#[inline]
const fn row_of(mark: u32) -> usize {
    (mark & ((1 << ROW_BITS) - 1)) as usize - 1
}

impl<K: FlatKey, V> Table<K, V> {
    /// An empty table whose index has `places`.
    pub fn with_places(places: usize) -> Self {
        let mut table = Self::default();
        table.resize(places);
        table
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The places of the index.
    pub fn places(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn key(&self, row: usize) -> K {
        self.blocks[row / BLOCK_ROWS][row % BLOCK_ROWS].0
    }

    /// The place of `key`, which has `hash`, in the index.
    #[inline]
    pub fn find(&self, hash: u64, key: &K) -> Option<usize> {
        let last = self.index.len().checked_sub(1)?;
        let mut at = hash as usize & last;
        loop {
            let mark = self.index[at];
            if mark == 0 {
                return None;
            }
            let alike = mark >> ROW_BITS == bits(hash) >> ROW_BITS;
            if alike && self.key(row_of(mark)) == *key {
                return Some(at);
            }
            at = (at + 1) & last;
        }
    }

    /// The row whose mark is at `place`.
    #[inline]
    pub fn row(&self, place: usize) -> &V {
        let row = row_of(self.index[place]);
        &self.blocks[row / BLOCK_ROWS][row % BLOCK_ROWS].1
    }

    #[inline]
    pub fn row_mut(&mut self, place: usize) -> &mut V {
        let row = row_of(self.index[place]);
        &mut self.blocks[row / BLOCK_ROWS][row % BLOCK_ROWS].1
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let hash = key.flat_hash();
        if let Some(place) = self.find(hash, &key) {
            return Some(mem::replace(self.row_mut(place), value));
        }
        if (self.len + 1) * 2 > self.index.len() {
            self.resize(self.index.len() * 2);
        }
        self.put(hash, self.len);
        self.push((key, value));
        None
    }

    /// Marks a row in the first free place from that of its hash on.
    #[inline]
    fn put(&mut self, hash: u64, row: usize) {
        let last = self.index.len() - 1;
        let mut at = hash as usize & last;
        while self.index[at] != 0 {
            at = (at + 1) & last;
        }
        self.index[at] = mark(hash, row);
    }

    #[inline]
    fn push(&mut self, row: (K, V)) {
        let at = self.len / BLOCK_ROWS;
        if at == self.blocks.len() {
            self.blocks.push(Vec::new());
        }
        let block = &mut self.blocks[at];
        if block.len() == block.capacity() {
            // The first block doubles: a map may keep a few rows only.
            let more = if at == 0 {
                block.len().max(4)
            } else {
                BLOCK_ROWS
            };
            block.reserve_exact(more.min(BLOCK_ROWS - block.len()));
        }
        block.push(row);
        self.len += 1;
    }

    /// Takes the row whose mark is at `place`. The last row takes its number.
    pub fn remove(&mut self, place: usize) -> Option<V> {
        let row = row_of(self.index[place]);
        let last = self.len - 1;
        self.unmark(place);
        let mut taken = self.blocks[last / BLOCK_ROWS].pop()?;
        if row != last {
            let hash = taken.0.flat_hash();
            let places = self.index.len();
            let index = &mut self.index;
            let mut at = hash as usize & (places - 1);
            while index[at] != mark(hash, last) {
                at = (at + 1) & (places - 1);
            }
            index[at] = mark(hash, row);
            let hole = &mut self.blocks[row / BLOCK_ROWS][row % BLOCK_ROWS];
            mem::swap(hole, &mut taken);
        }
        self.len = last;
        // An empty block goes once half of the one before it is free: rows
        // that come and go do not take and give back one at every turn.
        if last + BLOCK_ROWS + BLOCK_ROWS / 2 <= self.blocks.len() * BLOCK_ROWS {
            self.blocks.pop();
        }
        // The index shrinks once at most a quarter of its places is used and
        // as many rows were removed, since it last shrank, as are left. A
        // removal then marks one row again on average at most.
        if self.index.len() > MIN_CAPACITY {
            self.removed += 1;
            if last * 4 <= self.index.len() && last <= self.removed {
                self.shrink();
            }
        }
        Some(taken.1)
    }

    /// Frees a place of the index. The marks after it that a lookup would no
    /// longer reach come nearer.
    fn unmark(&mut self, mut free: usize) {
        let last = self.index.len() - 1;
        let mut at = free;
        loop {
            at = (at + 1) & last;
            let mark = self.index[at];
            if mark == 0 {
                break;
            }
            let home = self.key(row_of(mark)).flat_hash() as usize;
            if at.wrapping_sub(home) & last >= at.wrapping_sub(free) & last {
                self.index[free] = mark;
                free = at;
            }
        }
        self.index[free] = 0;
    }

    /// Halves the places until more than a quarter is used.
    #[cold]
    #[inline(never)]
    fn shrink(&mut self) {
        let mut places = self.index.len();
        while places > MIN_CAPACITY && self.len * 4 <= places {
            places /= 2;
        }
        self.resize(places);
        self.removed = 0;
    }

    /// Gives the index `places`, a power of two, or as few as it may have.
    #[cold]
    #[inline(never)]
    fn resize(&mut self, places: usize) {
        self.index = alloc::vec![0; places.max(MIN_CAPACITY)].into_boxed_slice();
        for row in 0..self.len {
            self.put(self.key(row).flat_hash(), row);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        let rows = self.blocks.iter().flatten();
        rows.map(|(key, value)| (key, value))
    }

    pub fn into_rows(self) -> impl Iterator<Item = (K, V)> {
        self.blocks.into_iter().flatten()
    }
}

#[cfg(test)]
impl<K: FlatKey, V> Table<K, V> {
    pub fn len(&self) -> usize {
        self.len
    }

    /// Each row has one mark, which leads to it, and the blocks have room for
    /// one and a half more at most.
    pub fn check(&self) {
        let marks = self.index.iter().filter(|mark| **mark != 0).count();
        assert_eq!((marks, self.iter().count()), (self.len, self.len));
        for (row, (key, _)) in self.iter().enumerate() {
            let place = self.find(key.flat_hash(), key).expect("a row is found");
            assert_eq!(row_of(self.index[place]), row);
        }
        assert!(self.len * 2 <= self.places());
        assert!(self.room() <= self.len + BLOCK_ROWS + BLOCK_ROWS / 2);
    }

    /// The rows its blocks have room for.
    pub fn room(&self) -> usize {
        self.blocks.iter().map(Vec::capacity).sum()
    }
}
