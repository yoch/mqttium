//! What changed in a table held in memory since its rows were last written to
//! the file, so that only that is written next.
//!
//! The rows in the file have keys up to a mark, the greatest key there was
//! when they were written. A row past the mark is not in the file: nothing is
//! noted when it comes, changes or goes. That is the whole life of a message
//! delivered at once, for the numbers of messages only grow. A row at the mark
//! or before it is noted by its key.

use std::collections::BTreeSet;
use std::ops::Bound;

/// A set of keys. The proof brings its own: a solver cannot follow a tree.
pub trait Keys<K>: Default {
    fn insert(&mut self, key: &K);
    fn holds(&self, key: &K) -> bool;
    fn count(&self) -> usize;
}

impl<K: Ord + Clone> Keys<K> for BTreeSet<K> {
    fn insert(&mut self, key: &K) {
        if !self.contains(key) {
            self.insert(key.clone());
        }
    }

    fn holds(&self, key: &K) -> bool {
        self.contains(key)
    }

    fn count(&self) -> usize {
        self.len()
    }
}

/// The changes of a table since the last [`Changes::take`].
#[derive(Clone, Debug)]
pub struct Changes<K, N = BTreeSet<K>> {
    /// The greatest key the file may hold.
    mark: Option<K>,
    /// The greatest key touched.
    greatest: Option<K>,
    /// The keys touched that the file may hold.
    noted: N,
}

/// None: the file holds no row of the table.
impl<K, N: Default> Default for Changes<K, N> {
    fn default() -> Self {
        Self {
            mark: None,
            greatest: None,
            noted: N::default(),
        }
    }
}

impl<K: Ord + Clone, N: Keys<K>> Changes<K, N> {
    /// The row `key` is created, changed or removed.
    #[inline]
    pub fn touch(&mut self, key: &K) {
        if self.mark.as_ref() >= Some(key) {
            self.noted.insert(key);
        } else if self.greatest.as_ref() < Some(key) {
            self.greatest = Some(key.clone());
        }
    }

    /// How many keys are noted: the memory that the changes take.
    #[must_use]
    pub fn noted(&self) -> usize {
        self.noted.count()
    }

    /// The changes so far, to be written from the table as it is now. Those
    /// that follow start from what the file holds then.
    #[must_use]
    pub fn take(&mut self) -> Taken<K, N> {
        Taken {
            mark: std::mem::replace(&mut self.mark, self.greatest.clone()),
            noted: std::mem::take(&mut self.noted),
        }
    }
}

/// The changes between two writes. The file has the rows of the table once
/// the rows of [`Taken::noted`] are deleted from it, then those of the table
/// that [`Taken::wants`] names are inserted.
#[derive(Clone, Debug)]
pub struct Taken<K, N = BTreeSet<K>> {
    mark: Option<K>,
    noted: N,
}

impl<K: Ord, N: Keys<K>> Taken<K, N> {
    /// Whether the file never had a row `key`.
    #[must_use]
    pub fn is_past(&self, key: &K) -> bool {
        self.mark.as_ref() < Some(key)
    }

    /// Where the rows start that the file never had.
    pub fn past(&self) -> Bound<&K> {
        self.mark.as_ref().map_or(Bound::Unbounded, Bound::Excluded)
    }

    /// Whether the file lacks the row `key` of the table, or has an older one.
    #[must_use]
    pub fn wants(&self, key: &K) -> bool {
        self.is_past(key) || self.noted.holds(key)
    }

    /// The rows that the file may hold and that are no longer the same.
    #[must_use]
    pub fn noted(&self) -> &N {
        &self.noted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    type Table = BTreeMap<u32, u32>;

    fn write(file: &mut Table, taken: &Taken<u32>, table: &Table) {
        for key in taken.noted() {
            file.remove(key);
        }
        for (key, row) in table.iter().filter(|(key, _)| taken.wants(key)) {
            let before = file.insert(*key, *row);
            assert_eq!(before, None, "a row is inserted where there is none");
        }
    }

    /// Whatever comes, changes and goes, also while a write waits, the file
    /// ends up with the rows of the table.
    #[test]
    fn the_file_follows_the_table() {
        let mut seed = 0x9e37_79b9_u32;
        let mut random = |below: u32| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed % below
        };
        for keys in [4, 40, 400] {
            let (mut table, mut file) = (Table::new(), Table::new());
            let mut changes: Changes<u32> = Changes::default();
            let mut waiting = Vec::new();
            for step in 0..20_000 {
                let key = match random(8) {
                    0 => step + keys,
                    1 => table.last_key_value().map_or(0, |(key, _)| *key),
                    _ => random(keys),
                };
                if random(2) == 0 {
                    table.insert(key, step);
                } else {
                    table.remove(&key);
                }
                changes.touch(&key);
                if random(50) == 0 {
                    waiting.push((changes.take(), table.clone()));
                }
                if random(120) == 0 {
                    for (taken, table) in waiting.drain(..) {
                        write(&mut file, &taken, &table);
                        assert_eq!(file, table);
                    }
                }
            }
        }
    }

    #[test]
    fn a_message_that_comes_and_goes_leaves_nothing() {
        let mut changes: Changes<u32> = Changes::default();
        changes.touch(&7);
        let _ = changes.take();
        for key in 8..1_000 {
            changes.touch(&key);
            changes.touch(&key);
        }
        assert_eq!(changes.noted(), 0);
        changes.touch(&7);
        assert_eq!(changes.noted(), 1);
    }
}
