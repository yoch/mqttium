use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::{format, vec::Vec};

use super::*;
use crate::flat_map::MIN_CAPACITY;
use crate::ids::{DeliveryId, LogicalOwnerId, PublicationId, RunEpoch, StoreIncarnation};

type Deliveries<V> = ScopedSharedMap<DeliveryId, V>;

fn delivery(epoch: u64, owner: u64, number: u64, index: u32) -> DeliveryId {
    DeliveryId {
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(epoch),
            LogicalOwnerId::new(owner),
            PublicationSeq::new(number),
        ),
        index,
    }
}

fn random(seed: u64) -> impl FnMut() -> u64 {
    let mut state = seed;
    move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 20
    }
}

impl<K: BlockKey, V> SharedMap<K, V> {
    fn sizes(&self) -> impl Iterator<Item = usize> + '_ {
        self.tables.iter().map(|table| table.read().len())
    }

    fn places(&self) -> usize {
        self.tables.iter().map(|table| table.read().places()).sum()
    }

    /// The rows that the map has room for.
    fn room(&self) -> usize {
        self.tables.iter().map(|table| table.read().room()).sum()
    }

    /// The next insertion, or the next removal, adds a table or takes one
    /// away.
    fn step_is_next(&self) -> bool {
        let tables = self.tables.len();
        self.len == TABLE_ROWS * tables || self.len == TABLE_ROWS / 2 * tables.saturating_sub(1)
    }

    /// Every row is in its table, and there are as many tables as the rows
    /// ask for.
    fn check(&self) {
        let tables = self.tables.len();
        for (at, table) in self.tables.iter().enumerate() {
            let table = table.read();
            table.check();
            assert!(table.iter().all(|(key, _)| Self::at(*key, tables) == at));
        }
        assert_eq!(self.sizes().sum::<usize>(), self.len);
        assert!(self.len <= TABLE_ROWS * tables);
        assert!(self.len >= TABLE_ROWS / 2 * tables.saturating_sub(1));
    }
}

impl<K: BlockKey, V> SharedSeqMap<K, V> {
    fn check(&self) {
        let mut rows = 0;
        for (at, block) in self.ring.iter().enumerate() {
            let block = block.read();
            for (place, row) in block.places.iter().enumerate() {
                let Some((key, _)) = row else { continue };
                assert_eq!(
                    (key.place().0 as usize % RING_BLOCKS, key.place().1),
                    (at, place)
                );
                assert!(!self.behind.contains_key(key));
            }
            assert_eq!(block.places.iter().flatten().count(), block.rows);
            assert_eq!(block.places.is_empty(), block.rows == 0);
            rows += block.rows;
        }
        assert!(self.spare.iter().all(Option::is_none));
        assert_eq!(self.rows, rows);
        self.behind.check();
    }

    /// The parts it shares with another map.
    fn shared_parts(&self) -> usize {
        let tables = self.behind.tables.iter().filter(|table| table.is_shared());
        tables.count() + self.ring.iter().filter(|block| block.is_shared()).count()
    }
}

std::thread_local! {
    /// The copies this test made of its rows.
    static COPIES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    /// The keys this test hashed: every row that moves in a table is.
    static HASHES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// A key that counts its hashes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Key(u64);

impl FlatKey for Key {
    fn flat_hash(self) -> u64 {
        HASHES.set(HASHES.get() + 1);
        self.0.flat_hash()
    }
}

impl BlockKey for Key {
    fn place(self) -> (u64, usize) {
        self.0.place()
    }
}

#[derive(Debug, Default, PartialEq)]
struct Counted(u64);

impl Clone for Counted {
    fn clone(&self) -> Self {
        COPIES.set(COPIES.get() + 1);
        Self(self.0)
    }
}

/// The rows copied while `change` runs.
fn copied(change: impl FnOnce()) -> usize {
    COPIES.set(0);
    change();
    COPIES.replace(0)
}

/// The keys hashed while `change` runs.
fn hashed(change: impl FnOnce()) -> usize {
    HASHES.set(0);
    change();
    HASHES.replace(0)
}

/// The map and each view hold what an ordered map does, the first now, the
/// others when they were shared: across runs and owners, while the rows grow
/// and go, and whichever is dropped first.
#[test]
fn a_map_and_its_views_match_btree() {
    let mut map: Deliveries<u64> = ScopedSharedMap::new();
    let mut oracle = BTreeMap::new();
    let mut views = Vec::new();
    let mut next = random(0x5a4e_d0b1_7e57_ab1e);
    assert!(map.is_empty() && map.iter().next().is_none());
    assert_eq!(map.share().iter().count(), 0);
    assert_eq!(map.remove(&delivery(1, 0, 1, 0)), None);
    for step in 0..240_000u64 {
        // Rows come for a third of the time, then go.
        let grows = step % 60_000 < 20_000;
        let number = match next() % 4 {
            0 => next() % 60_000,
            _ => step.saturating_sub(next() % 3_000),
        };
        let index = [0, 0, 0, 1, 7, 64, 200][next() as usize % 7];
        let key = delivery(1 + next() % (1 + step / 80_000), next() % 2, number, index);
        match next() % 8 {
            0..=3 if grows => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
            0 => assert_eq!(map.insert(key, step), oracle.insert(key, step)),
            1..=3 => {
                if let Some(&key) = oracle.range(key..).next().map(|(key, _)| key) {
                    assert_eq!(map.remove(&key), oracle.remove(&key));
                }
            }
            4 | 5 => {
                assert_eq!(map.get_mut(&key), oracle.get_mut(&key));
                if let Some(value) = map.get_mut(&key) {
                    *value += 1;
                    *oracle.get_mut(&key).unwrap() += 1;
                }
            }
            6 => assert_eq!(map.remove(&key), oracle.remove(&key)),
            _ => assert_eq!(map.get(&key), oracle.get(&key)),
        }
        assert_eq!(
            (map.len(), map.is_empty()),
            (oracle.len(), oracle.is_empty())
        );
        match next() % 8_000 {
            0..=3 => views.push((map.share(), oracle.clone())),
            4 | 5 if !views.is_empty() => {
                views.swap_remove(next() as usize % views.len());
            }
            6 => {
                let last = map.scopes.last().map(|(scope, _)| *scope);
                for (scope, rows) in &map.scopes {
                    rows.check();
                    assert!(!rows.is_empty() || Some(*scope) == last);
                }
            }
            _ => {}
        }
    }
    assert!(!views.is_empty());
    views.push((map.share(), oracle.clone()));
    for (view, then) in &views {
        assert_eq!(view.len(), then.len());
        assert_eq!(
            &view
                .iter()
                .map(|(k, v)| (k, *v))
                .collect::<BTreeMap<_, _>>(),
            then
        );
        assert!(then.iter().all(|(key, value)| view.get(key) == Some(value)));
    }
    let left: BTreeMap<_, _> = map.into_entries().collect();
    assert_eq!(left, oracle);
}

/// 64 consecutive numbers are in one table, and the tables fill evenly: with
/// numbers in a row, one kept in so many, or a whole block of them; and with
/// the copies of a message to a few or to many. `most` is in blocks of 64 for
/// a table, in 1,563 tables of 256 rows on average.
#[test]
fn the_tables_fill_evenly() {
    const ROWS: u64 = 400_000;
    let evenly = |name: &str, most: usize, key: &dyn Fn(u64) -> (PublicationSeq, u32)| {
        let mut map = SharedMap::new();
        for n in 0..ROWS {
            assert_eq!(map.insert(key(n), ()), None);
        }
        map.check();
        let fullest = map.sizes().max().unwrap();
        assert!(fullest <= most * 64, "{name}: {fullest} in a table");
    };
    let one = |number| (PublicationSeq::new(number), 0);
    for first in [0, 900_000, 10_000_000] {
        evenly("in a row", 12, &|n| one(first + n));
    }
    for distance in [3, 64, 368, 5_777, 11_554, 832_040, 2_178_309] {
        evenly(&format!("one in {distance}"), 12, &|n| one(n * distance));
    }
    for distance in [205, 521] {
        evenly(&format!("a block in {distance}"), 24, &|n| {
            one(n / 64 * 64 * distance + n % 64)
        });
    }
    for targets in [2, 5, 50, 200, 10_000] {
        evenly(&format!("to {targets}"), 24, &|n| {
            (PublicationSeq::new(n / targets), (n % targets) as u32)
        });
    }
}

/// The blocks a message, or 64 of them, puts its copies in: one for a session
/// that takes 64 messages, seven for the first 64 sessions of a message, then
/// one for 64.
#[test]
fn the_copies_of_a_message_are_in_few_blocks() {
    let blocks = |messages: core::ops::Range<u64>, targets: u32| {
        messages
            .flat_map(|n| (0..targets).map(move |index| (PublicationSeq::new(n), index).place().0))
            .collect::<BTreeSet<_>>()
            .len()
    };
    assert_eq!(blocks(6_400..6_464, 1), 1);
    assert_eq!(blocks(6_400..6_464, 2), 2);
    assert_eq!(blocks(6_400..6_401, 64), 7);
    assert_eq!(blocks(6_400..6_401, 1_024), 22);
    // Blocks are full where 64 messages go to as many sessions.
    assert_eq!(blocks(6_400..6_464, 64), 64);
}

/// Two keys of a block have two places, whatever their messages and their
/// indexes: a block is 64 rows at most.
#[test]
fn the_rows_of_a_block_have_their_own_places() {
    let mut held = BTreeMap::new();
    for message in 6_400..6_600 {
        for index in 0..300 {
            let place = (PublicationSeq::new(message), index).place();
            assert_eq!(held.insert(place, (message, index)), None);
        }
    }
}

/// No insertion and no removal moves more than the rows of a few tables,
/// however many rows there are, and one that comes right after a share copies
/// two tables at most.
#[test]
fn no_change_moves_or_copies_a_large_map() {
    const ROWS: u64 = 100_000;
    for distance in [1, 368, 832_040] {
        let mut map = SharedMap::new();
        let mut view = map.share();
        let mut most = (0, 0);
        let mut change = |map: &mut SharedMap<Key, Counted>, n: u64, insert: bool| {
            if map.step_is_next() || n.is_multiple_of(1_000) {
                view = map.share();
            }
            let mut copies = 0;
            let hashes = hashed(|| {
                copies = copied(|| {
                    let key = Key(n * distance);
                    let old = match insert {
                        true => map.insert(key, Counted(n)),
                        false => map.remove(&key),
                    };
                    assert_eq!(old.is_some(), !insert);
                });
            });
            most = (most.0.max(hashes), most.1.max(copies));
        };
        for n in 0..ROWS {
            change(&mut map, n, true);
        }
        for n in 0..ROWS {
            change(&mut map, n, false);
        }
        assert!(map.is_empty());
        assert!(most.0 <= 1_280 && most.1 <= 1_152, "{distance}: {most:?}");
    }
}

/// Rows that come and go over others that stay move three of them each at
/// most, however many stay and come at a time: a table that has shrunk may
/// have to grow again, but it does not do both at every turn.
#[test]
fn rows_that_come_and_go_do_not_resize_their_table_at_every_turn() {
    const PASSING: u64 = 6_400;
    for kept in 1..600 {
        for together in [1, 5, 16, 64] {
            let mut map = SharedMap::new();
            for key in 0..kept {
                map.insert(Key(key), ());
            }
            let hashes = hashed(|| {
                for turn in 0..PASSING / together {
                    let first = kept + turn * together;
                    for key in first..first + together {
                        map.insert(Key(key), ());
                    }
                    for key in first..first + together {
                        map.remove(&Key(key));
                    }
                }
            });
            assert_eq!(map.len() as u64, kept);
            // One to insert a row, one to find it again, and one at most for
            // the rows next to it.
            let moved = hashes as u64 - 2 * PASSING;
            assert!(
                moved <= 4 * PASSING,
                "{kept} kept, {together} at a time: {moved}"
            );
        }
    }
}

/// A map that goes back and forth over the size where it adds a table, or
/// over the one where it takes one away, does so once.
#[test]
fn a_map_does_not_add_and_take_away_a_table_at_every_turn() {
    fn fill(map: &mut SharedMap<u64, ()>, rows: usize) {
        while map.len() < rows {
            map.insert(map.len() as u64, ());
        }
        while map.len() > rows {
            map.remove(&(map.len() as u64 - 1));
        }
    }
    let mut map = SharedMap::new();
    for size in [40 * TABLE_ROWS, 39 * TABLE_ROWS / 2] {
        fill(&mut map, size);
        let mut steps = 0;
        for turn in 0..1_000 {
            for rows in [size + 1 + turn % 60, size, size - 1 - turn % 60, size] {
                let tables = map.tables.len();
                fill(&mut map, rows);
                steps += usize::from(map.tables.len() != tables);
            }
        }
        assert!(steps <= 1, "{steps} steps around {size}");
    }
    map.check();
}

/// The map does not keep the places it needed at the most: neither once
/// traffic passed over the rows that stay, nor once they are gone.
#[test]
fn a_map_gives_back_the_places_it_no_longer_needs() {
    for kept in [100_000, 400_000u64] {
        let mut map = SharedMap::new();
        for key in 0..kept + 600_000 {
            map.insert(key, ());
            if key >= kept + 1_000 {
                map.remove(&(key - 1_000));
            }
        }
        assert_eq!(map.len() as u64, kept + 1_000);
        assert!(map.places() <= 3 * map.len(), "{kept}: {}", map.places());
        let (room, rows) = (map.room(), map.len());
        assert!(room * 10 <= rows * 12, "{kept}: room for {room}");
        for key in 0..kept + 600_000 {
            map.remove(&key);
        }
        assert_eq!((map.len(), map.places()), (0, MIN_CAPACITY));
    }
}

/// Whatever the number of rows, the map has room for a sixth more at most: it
/// grows by blocks and never doubles.
#[test]
fn a_map_has_little_room_beyond_its_rows() {
    let mut map = SharedMap::new();
    for key in 0..300_000u64 {
        map.insert(key, ());
        if key >= 4_096 && key % 512 == 0 {
            let (room, rows) = (map.room(), map.len());
            assert!(room * 6 <= rows * 7, "{rows} rows, room for {room}");
        }
    }
    map.check();
}

/// The ring has places for the blocks that hold a row, and for one more.
#[test]
fn the_ring_has_places_for_the_rows_it_holds() {
    let mut map = SharedSeqMap::new();
    for number in 0..100_000u64 {
        map.insert(number, ());
        if number >= 1_000 {
            map.remove(&(number - 1_000));
        }
        let blocks = map
            .ring
            .iter()
            .filter(|block| !block.read().places.is_empty());
        assert!(number % 97 != 0 || blocks.count() <= 17);
    }
    assert!(map.behind.is_empty());
    map.check();
}

/// What a share costs follows the rows, not the runs that left them.
#[test]
fn a_share_costs_the_rows_and_not_the_runs() {
    const RUNS: u64 = 50;
    let mut map: Deliveries<u64> = ScopedSharedMap::new();
    for run in 1..=RUNS {
        // A run that had many rows and left three.
        for n in 0..30_000 {
            map.insert(delivery(run, 0, n, 0), n);
        }
        for n in 3..30_000 {
            map.remove(&delivery(run, 0, n, 0));
        }
    }
    map.insert(delivery(RUNS + 1, 0, 0, 0), 0);
    let view = map.share();
    assert_eq!(view.len() as u64, 3 * RUNS + 1);
    let shared = map.scopes.iter().map(|(_, rows)| rows.shared_parts());
    assert!(shared.sum::<usize>() as u64 <= RUNS + 1);
    let rings = view.scopes.iter().filter(|(_, rows)| !rows.ring.is_empty());
    assert_eq!(rings.count(), 1);
    let tables = view.scopes.iter().map(|(_, rows)| rows.behind.tables.len());
    assert_eq!(tables.sum::<usize>() as u64, RUNS);
}

/// Two maps that share their rows copy what they change, once, part by part:
/// nothing when they are read or do not have the row, and nothing any more
/// once the other is gone.
#[test]
fn a_share_copies_only_the_parts_that_change() {
    const ROWS: u64 = 200_000;
    let mut map: Deliveries<Counted> = ScopedSharedMap::new();
    for n in 0..ROWS {
        map.insert(delivery(1, 0, n, 0), Counted(n));
    }
    let table = map.scopes[0].1.behind.sizes().max().unwrap();

    COPIES.set(0);
    let view = map.share();
    for n in (0..ROWS).step_by(7) {
        assert_eq!(map.get(&delivery(1, 0, n, 0)), Some(&Counted(n)));
    }
    for absent in [delivery(1, 0, ROWS, 0), delivery(2, 0, 1, 0)] {
        assert_eq!(map.remove(&absent), None);
        assert_eq!(map.get_mut(&absent), None);
    }
    assert_eq!(map.iter().count(), view.len());
    assert_eq!(COPIES.get(), 0);

    // A row of the tables, a late one of the ring, and each once.
    for (n, part) in [(77, table), (ROWS - 77, BLOCK_PLACES)] {
        let at = delivery(1, 0, n, 0);
        let first = copied(|| map.get_mut(&at).unwrap().0 = 1);
        assert!((1..=part).contains(&first), "{first} rows copied");
        assert_eq!(copied(|| assert!(map.remove(&at).is_some())), 0);
        assert_eq!(view.get(&at), Some(&Counted(n)));
    }

    drop(view);
    let gone = copied(|| {
        for n in 0..ROWS {
            map.remove(&delivery(1, 0, n, 0));
        }
    });
    assert_eq!((map.len(), gone), (0, 0));
}

/// While a share is held, a message to 64 sessions copies seven blocks of the
/// ring, one to 1,024 copies 22. Where other rows wait there, it copies the
/// tables they go to as well, as many, and those that they split.
#[test]
fn one_message_to_many_copies_few_parts_of_a_share() {
    const KEPT: u64 = 200_000;
    for (targets, parts) in [(1, 1), (64, 7), (1_024, 22)] {
        let mut map: Deliveries<Counted> = ScopedSharedMap::new();
        for n in 0..KEPT {
            map.insert(delivery(1, 0, n, 0), Counted(n));
        }
        let table = map.scopes[0].1.behind.sizes().max().unwrap();
        let message = |map: &mut Deliveries<Counted>, number| {
            let view = map.share();
            let copies = copied(|| {
                for index in 0..targets {
                    map.insert(delivery(1, 0, number, index), Counted(0));
                }
            });
            assert_eq!(view.len(), map.len() - targets as usize);
            copies
        };
        let first = message(&mut map, KEPT);
        let split = 2 * (targets as usize / TABLE_ROWS + 1);
        let most = parts * (BLOCK_PLACES + table) + split * table;
        assert!(first <= most, "to {targets}: {first} rows copied");
        // The next one finds no other row in its places.
        for index in 0..targets {
            map.remove(&delivery(1, 0, KEPT, index));
        }
        let next = message(&mut map, KEPT);
        assert!(next <= parts * BLOCK_PLACES, "to {targets}: {next}");
    }
}

/// While a share is held, 1,000 messages of a traffic with 1,000 in flight
/// copy each row in flight once, however many rows wait behind them.
#[test]
fn traffic_copies_few_rows_of_a_share() {
    for kept in [0, 20_000, 200_000] {
        let mut map: Deliveries<Counted> = ScopedSharedMap::new();
        let pass = |map: &mut Deliveries<Counted>, n| {
            assert!(map.remove(&delivery(1, 0, n, 0)).is_some());
            map.insert(delivery(1, 0, n + 1_000, 0), Counted(n));
        };
        for n in 0..kept + 1_000 {
            map.insert(delivery(1, 0, n, 0), Counted(n));
        }
        for n in kept..kept + 20_000 {
            pass(&mut map, n);
        }
        let _view = map.share();
        let copies = copied(|| {
            for n in kept + 20_000..kept + 21_000 {
                pass(&mut map, n);
            }
        });
        assert!(copies <= 1_000 + BLOCK_PLACES, "over {kept}: {copies}");
    }
}

/// Places against a plain list, and each view against the list at the time
/// of its share, whatever is put, taken, added or trimmed since.
#[test]
fn places_and_their_views_match_a_plain_list() {
    let mut random = random(0x91ac);
    let mut places = SharedPlaces::new();
    let mut list: VecDeque<Option<u64>> = VecDeque::new();
    let mut views = Vec::new();
    for step in 0..60_000_u64 {
        let place = random() as usize % (list.len() + 1);
        match random() % 8 {
            0..=2 if list.len() < 700 => {
                let row = (!random().is_multiple_of(4)).then_some(step);
                places.push(row);
                list.push_back(row);
            }
            3 if place < list.len() => {
                assert_eq!(places.put(place, step), list[place].replace(step));
            }
            4 => assert_eq!(
                places.take(place),
                list.get_mut(place).and_then(Option::take)
            ),
            5 => {
                places.clear(place);
                list.get_mut(place).map(Option::take);
            }
            6 => {
                if let Some(row) = places.get_mut(place) {
                    *row += 1;
                }
                if let Some(Some(row)) = list.get_mut(place) {
                    *row += 1;
                }
            }
            _ => {
                let empty = list.iter().take_while(|row| row.is_none()).count();
                assert_eq!(places.trim(), empty);
                list.drain(..empty);
            }
        }
        assert_eq!(
            (places.len(), places.is_empty()),
            (list.len(), list.is_empty())
        );
        assert_eq!(places.get(place), list.get(place).and_then(Option::as_ref));
        if random().is_multiple_of(3_000) {
            views.push((places.share(), list.clone()));
        }
        if random().is_multiple_of(6_000) {
            views.pop();
        }
    }
    assert!(views.len() > 5);
    views.push((places.share(), list));
    for (view, then) in views {
        let rows = then.iter().enumerate();
        assert!(
            view.iter()
                .eq(rows.filter_map(|(at, row)| Some((at, row.as_ref()?))))
        );
    }
}

/// Rows that come at the end and go at the front, as the receipts do, take
/// the places others left; with a view, each part of 64 is copied once.
#[test]
fn places_in_a_row_are_copied_once_and_used_again() {
    let mut places = SharedPlaces::new();
    (0..200).for_each(|n| places.push(Some(Counted(n))));
    let view = places.share();
    assert_eq!(copied(|| places.push(Some(Counted(200)))), 200 % 64);
    let mut pass = || {
        for n in 0..1_000 {
            places.clear(0);
            assert_eq!(places.trim(), 1);
            places.push(Some(Counted(n)));
        }
    };
    assert_eq!(copied(&mut pass), 64 * 3);
    assert_eq!(copied(&mut pass), 0);
    assert!(places.parts.len() <= 5);
    assert_eq!(view.iter().count(), 200);
}

/// A walk of what changed visits every row that came or changed since the last
/// settling, whatever moved between the parts, and few others.
#[test]
fn a_walk_of_what_changed_misses_no_row() {
    let mut random = random(7);
    let mut map = Deliveries::<u64>::new();
    let mut places = SharedPlaces::<u64>::new();
    let mut touched = BTreeSet::new();
    let mut placed = BTreeSet::new();
    // The number of the first place, which moves as those before it go.
    let mut first = 0;
    let mut next = 1;
    for turn in 0..60_000u64 {
        // The rows that stay grow in number, then all go.
        let grows = turn < 40_000;
        if random() % 4 < if grows { 3 } else { 1 } {
            let epoch = 1 + turn / 20_000;
            let id = delivery(epoch, 1, next, (random() % 3) as u32);
            next += 1;
            map.insert(id, turn);
            touched.insert(id);
        } else {
            let from = delivery(random() % 4, 1, random() % next, 0);
            let some = map.iter().nth(random() as usize % 64).map(|(id, _)| id);
            for id in [Some(from), some].into_iter().flatten() {
                if random().is_multiple_of(2) {
                    map.remove(&id);
                } else if let Some(row) = map.get_mut(&id) {
                    *row = turn;
                    touched.insert(id);
                }
            }
        }
        places.push(Some(turn));
        placed.insert(first + places.len() - 1);
        let at = random() as usize % places.len();
        if random().is_multiple_of(3) {
            places.clear(at);
        } else if let Some(row) = places.get_mut(at) {
            *row = turn;
            placed.insert(first + at);
        }
        if places.len() > 1_000 {
            places.clear(0);
            first += places.trim();
        }
        if !random().is_multiple_of(500) {
            continue;
        }
        // A share that settles nothing hides nothing from the next.
        drop((map.share(), places.share()));
        let (view, view_of_places) = (map.share(), places.share());
        map.settle();
        places.settle();
        let walked: BTreeSet<_> = view.iter_of(Walk::Changed).map(|(id, _)| id).collect();
        touched.retain(|id| map.contains_key(id));
        assert!(touched.is_subset(&walked));
        let walked = view_of_places.iter_of(Walk::Changed);
        let walked: BTreeMap<_, _> = walked.map(|(at, row)| (first + at, *row)).collect();
        placed.retain(|at| {
            at.checked_sub(first)
                .is_some_and(|at| places.get(at).is_some())
        });
        assert!(
            placed
                .iter()
                .all(|at| walked.get(at) == places.get(at - first))
        );
        touched.clear();
        placed.clear();
        let after = (map.share(), places.share());
        assert_eq!(after.0.iter_of(Walk::Changed).count(), 0);
        assert_eq!(after.1.iter_of(Walk::Changed).count(), 0);
    }
}

/// A large map in which few rows changed is not walked.
#[test]
fn a_walk_of_what_changed_visits_few_rows_of_a_large_map() {
    let mut map = Deliveries::<u64>::new();
    for number in 0..100_000 {
        map.insert(delivery(1, 1, number, 0), number);
    }
    drop(map.share());
    map.settle();
    for number in 100_000..101_000 {
        map.insert(delivery(1, 1, number, 0), number);
    }
    *map.get_mut(&delivery(1, 1, 5, 0)).expect("a row") = 0;
    let walked = map.share().iter_of(Walk::Changed).count();
    assert!((1_001..40_000).contains(&walked), "{walked} rows");
}
