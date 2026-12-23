//! An ordered map whose clone shares its rows.
//!
//! For the tables of the image that no ordinary message changes: a clone
//! costs one count for each chunk, and a change copies the chunk it falls in,
//! once, while a clone still holds it.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

/// The most rows of a chunk.
const CHUNK: usize = 128;

/// Rows in the order of their keys.
#[derive(Clone, Debug)]
pub(crate) struct OrderedMap<K, V> {
    /// None is empty.
    chunks: Vec<Arc<Vec<(K, V)>>>,
    len: usize,
}

impl<K, V> Default for OrderedMap<K, V> {
    fn default() -> Self {
        Self {
            chunks: Vec::new(),
            len: 0,
        }
    }
}

impl<K: Ord, V> OrderedMap<K, V> {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The chunk of `key` and its place there, or those it would take.
    fn find<Q: Ord + ?Sized>(&self, key: &Q) -> Result<(usize, usize), (usize, usize)>
    where
        K: Borrow<Q>,
    {
        let starting_before = self.chunks.partition_point(|chunk| {
            let first: &Q = chunk[0].0.borrow();
            first <= key
        });
        let chunk = starting_before.saturating_sub(1);
        let Some(rows) = self.chunks.get(chunk) else {
            return Err((0, 0));
        };
        let compare = |(held, _): &(K, V)| {
            let held: &Q = held.borrow();
            held.cmp(key)
        };
        match rows.binary_search_by(compare) {
            Ok(at) => Ok((chunk, at)),
            Err(at) => Err((chunk, at)),
        }
    }

    pub(crate) fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.find(key).is_ok()
    }

    pub(crate) fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        let (chunk, at) = self.find(key).ok()?;
        Some(&self.chunks[chunk][at].1)
    }

    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> + '_ {
        let rows = self.chunks.iter().flat_map(|chunk| chunk.iter());
        rows.map(|(key, value)| (key, value))
    }

    pub(crate) fn keys(&self) -> impl DoubleEndedIterator<Item = &K> + '_ {
        self.iter().map(|(key, _)| key)
    }

    pub(crate) fn values(&self) -> impl DoubleEndedIterator<Item = &V> + '_ {
        self.iter().map(|(_, value)| value)
    }

    /// The rows from `from` on, in order.
    pub(crate) fn from<'a, Q: Ord + ?Sized>(
        &'a self,
        from: Bound<&Q>,
    ) -> impl Iterator<Item = (&'a K, &'a V)> + use<'a, K, V, Q>
    where
        K: Borrow<Q>,
    {
        let (chunk, at) = match from {
            Bound::Unbounded => (0, 0),
            Bound::Included(key) => self.find(key).unwrap_or_else(|place| place),
            Bound::Excluded(key) => match self.find(key) {
                Ok((chunk, at)) => (chunk, at + 1),
                Err(place) => place,
            },
        };
        let rows = self.chunks[chunk..].iter().flat_map(|chunk| chunk.iter());
        rows.skip(at).map(|(key, value)| (key, value))
    }
}

impl<K: Ord + Copy, V> OrderedMap<K, V> {
    /// The rows from `first` to `last`, both included.
    pub(crate) fn between(&self, first: K, last: K) -> impl Iterator<Item = (K, &V)> + '_ {
        let rows = self.from(Bound::Included(&first));
        rows.map(|(key, value)| (*key, value))
            .take_while(move |(key, _)| *key <= last)
    }
}

impl<K: Ord + Clone, V: Clone> OrderedMap<K, V> {
    pub(crate) fn to_btree(&self) -> BTreeMap<K, V> {
        let rows = self.iter();
        rows.map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    pub(crate) fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        if !self.contains_key(&key) {
            self.insert(key.clone(), V::default());
        }
        self.get_mut(&key).expect("inserted above")
    }

    pub(crate) fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        let (chunk, at) = self.find(key).ok()?;
        Some(&mut Arc::make_mut(&mut self.chunks[chunk])[at].1)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        let (chunk, at) = match self.find(&key) {
            Ok((chunk, at)) => {
                let row = &mut Arc::make_mut(&mut self.chunks[chunk])[at];
                return Some(std::mem::replace(&mut row.1, value));
            }
            Err(place) => place,
        };
        self.len += 1;
        // Rows that arrive in their order fill their chunks.
        if self.chunks.is_empty() || (at == CHUNK && chunk + 1 == self.chunks.len()) {
            self.chunks.push(Arc::new(vec![(key, value)]));
            return None;
        }
        let rows = Arc::make_mut(&mut self.chunks[chunk]);
        if rows.len() < CHUNK {
            rows.insert(at, (key, value));
            return None;
        }
        let mut second = rows.split_off(CHUNK / 2);
        match at.checked_sub(CHUNK / 2) {
            Some(at) => second.insert(at, (key, value)),
            None => rows.insert(at, (key, value)),
        }
        self.chunks.insert(chunk + 1, Arc::new(second));
        None
    }

    pub(crate) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        let (chunk, at) = self.find(key).ok()?;
        let rows = Arc::make_mut(&mut self.chunks[chunk]);
        let (_, removed) = rows.remove(at);
        self.len -= 1;
        let left = rows.len();
        if left == 0 {
            self.chunks.remove(chunk);
        } else if left < CHUNK / 4 {
            // It joins a neighbour that holds little too: of two chunks side
            // by side, one has a quarter of its rows at least.
            let joins = |other: usize| {
                let other = self.chunks.get(other);
                other.is_some_and(|other| other.len() + left <= CHUNK / 2)
            };
            let before = chunk.checked_sub(1).filter(|before| joins(*before));
            if let Some(first) = before.or_else(|| joins(chunk + 1).then_some(chunk)) {
                let second = Arc::unwrap_or_clone(self.chunks.remove(first + 1));
                Arc::make_mut(&mut self.chunks[first]).extend(second);
            }
        }
        Some(removed)
    }
}

impl<K: Ord + Clone, V: Clone> FromIterator<(K, V)> for OrderedMap<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(rows: T) -> Self {
        let mut map = Self::default();
        for (key, value) in rows {
            map.insert(key, value);
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    thread_local! {
        static COPIES: Cell<usize> = const { Cell::new(0) };
    }

    #[derive(Debug, PartialEq)]
    struct Counted(u64);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            COPIES.set(COPIES.get() + 1);
            Self(self.0)
        }
    }

    fn check<V>(map: &OrderedMap<Vec<u8>, V>) {
        assert_eq!(
            map.chunks.iter().map(|chunk| chunk.len()).sum::<usize>(),
            map.len
        );
        assert!((map.chunks.iter()).all(|chunk| (1..=CHUNK).contains(&chunk.len())));
        let pairs = map.chunks.windows(2);
        assert!(
            pairs
                .into_iter()
                .all(|pair| pair[0].len().max(pair[1].len()) >= CHUNK / 4)
        );
    }

    /// The map and its clones hold what an ordered map does, in its order,
    /// whichever changes: the first now, the others when they were made.
    #[test]
    fn a_map_and_its_clones_match_btree() {
        let mut map = OrderedMap::default();
        let mut oracle = BTreeMap::new();
        let mut clones: Vec<(OrderedMap<_, _>, BTreeMap<_, _>)> = Vec::new();
        let mut state = 0x0dd5_u64;
        let mut next = move |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        for step in 0..60_000u64 {
            let key = format!("topic/{}", next(3_000)).into_bytes();
            let grows = step % 20_000 < 10_000;
            match next(8) {
                0..=2 if grows => {
                    assert_eq!(map.insert(key.clone(), step), oracle.insert(key, step))
                }
                0 => assert_eq!(map.insert(key.clone(), step), oracle.insert(key, step)),
                1..=4 => assert_eq!(map.remove(key.as_slice()), oracle.remove(&key)),
                5 => {
                    assert_eq!(map.get_mut(key.as_slice()), oracle.get_mut(&key));
                    if let Some(value) = map.get_mut(key.as_slice()) {
                        *value += 1;
                        *oracle.get_mut(&key).unwrap() += 1;
                    }
                }
                6 => {
                    assert_eq!(map.get(key.as_slice()), oracle.get(&key));
                    assert_eq!(map.contains_key(key.as_slice()), oracle.contains_key(&key));
                }
                _ => {
                    for from in [
                        Bound::Included(&key),
                        Bound::Excluded(&key),
                        Bound::Unbounded,
                    ] {
                        let rows = oracle.range::<Vec<u8>, _>((from, Bound::Unbounded));
                        assert!(map.from(from).take(200).eq(rows.take(200)));
                    }
                }
            }
            assert_eq!(
                (map.len(), map.is_empty()),
                (oracle.len(), oracle.is_empty())
            );
            if next(2_000) == 0 {
                check(&map);
                clones.push((map.clone(), oracle.clone()));
            }
        }
        assert!(clones.len() > 10);
        for (clone, then) in clones {
            assert!(clone.iter().eq(then.iter()));
            assert!(clone.keys().rev().eq(then.keys().rev()));
        }
        assert!(map.values().eq(oracle.values()));
        assert!(
            oracle
                .into_iter()
                .collect::<OrderedMap<_, _>>()
                .iter()
                .eq(map.iter())
        );
    }

    /// Rows that arrive in order fill their chunks; a clone copies none, a
    /// change those of one chunk, once, and none when no clone is left.
    #[test]
    fn a_change_copies_one_chunk_while_a_clone_holds_it() {
        const ROWS: u64 = 10_000;
        let mut map: OrderedMap<_, _> = (0..ROWS).map(|n| (n, Counted(n))).collect();
        assert_eq!(map.chunks.len(), (ROWS as usize).div_ceil(CHUNK));
        COPIES.set(0);
        let clone = map.clone();
        assert!(map.remove(&ROWS).is_none() && map.get_mut(&ROWS).is_none());
        assert_eq!(COPIES.get(), 0);
        map.get_mut(&700).unwrap().0 = 0;
        assert_eq!(COPIES.get(), CHUNK);
        map.remove(&701);
        map.insert(701, Counted(1));
        assert_eq!(COPIES.get(), CHUNK);
        assert_eq!(
            (clone.get(&700), clone.len()),
            (Some(&Counted(700)), ROWS as usize)
        );
        drop(clone);
        // One row of each chunk is kept, from the last to the first.
        for n in (0..ROWS).rev().filter(|n| n % CHUNK as u64 != 0) {
            map.remove(&n);
        }
        assert!(map.chunks.len() <= map.len().div_ceil(CHUNK / 8));
        assert!(
            map.keys()
                .eq((0..ROWS).step_by(CHUNK).collect::<Vec<_>>().iter())
        );
        for n in 0..ROWS {
            map.remove(&n);
        }
        assert_eq!((COPIES.get(), map.chunks.len()), (CHUNK, 0));
    }
}
