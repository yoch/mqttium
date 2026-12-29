//! One call on every small table of a `FlatMap`, beside a plain list.
#![cfg(kani)]

mod harnesses {
    use mqttiumd_contract::flat_map::{FlatKey, FlatMap};

    const PLACES: usize = 16;
    const KEYS: usize = 4;

    /// The own place of each key, counted from [`FIRST`]: two share theirs,
    /// and the last ones are at the start of the table.
    const HOMES: [usize; KEYS] = [0, 0, 1, 2];
    const FIRST: usize = 14;

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Key(u8);

    impl FlatKey for Key {
        fn flat_hash(self) -> u64 {
            (FIRST + HOMES[usize::from(self.0)]) as u64
        }
    }

    fn any_key() -> Key {
        let key = kani::any();
        kani::assume(usize::from(key) < KEYS);
        Key(key)
    }

    type Entry = Option<(Key, u8)>;

    fn any_entry() -> Entry {
        kani::any::<bool>().then(|| (any_key(), kani::any()))
    }

    /// The four places from [`FIRST`] on, round the end of the table. Each
    /// key held is held once, with no empty place between its own and it.
    fn valid(run: &[Entry; KEYS]) -> bool {
        let at = |place: usize| {
            let Some((key, _)) = run[place] else {
                return true;
            };
            let home = HOMES[usize::from(key.0)];
            let full = |other: usize| other < home || other >= place || run[other].is_some();
            let alone =
                |other: usize| other == place || run[other].is_none_or(|(second, _)| second != key);
            home <= place
                && full(0)
                && full(1)
                && full(2)
                && alone(0)
                && alone(1)
                && alone(2)
                && alone(3)
        };
        at(0) && at(1) && at(2) && at(3)
    }

    /// The map, and the value it is expected to give for each key.
    struct Both {
        map: FlatMap<Key, u8>,
        list: [Option<u8>; KEYS],
    }

    impl Both {
        /// Every valid table whose keys are among the four.
        fn any() -> Self {
            let run = [any_entry(), any_entry(), any_entry(), any_entry()];
            kani::assume(valid(&run));
            let mut places = [None; PLACES];
            places[14] = run[0];
            places[15] = run[1];
            places[0] = run[2];
            places[1] = run[3];
            let of = |key: u8| {
                let at = |place: usize| run[place].filter(|(held, _)| held.0 == key);
                let found = at(0).or(at(1)).or(at(2)).or(at(3));
                found.map(|(_, value)| value)
            };
            let list = [of(0), of(1), of(2), of(3)];
            Self {
                map: FlatMap::from_places(places, count(&list)),
                list,
            }
        }

        fn agrees(&self) {
            let run = [
                self.map.place_at(14).copied(),
                self.map.place_at(15).copied(),
                self.map.place_at(0).copied(),
                self.map.place_at(1).copied(),
            ];
            assert!(valid(&run), "no key is behind an empty place");
            let other: usize = kani::any();
            kani::assume(other > 1 && other < FIRST);
            assert!(
                self.map.slots() == PLACES && self.map.place_at(other).is_none(),
                "the other places stay empty"
            );
            assert!(
                self.map.len() == count(&self.list),
                "the count is that of the keys held"
            );
            let key = any_key();
            assert!(
                self.map.get(&key).copied() == self.list[usize::from(key.0)],
                "a key has the value it was given last"
            );
        }
    }

    fn count(list: &[Option<u8>; KEYS]) -> usize {
        let held = |key: usize| usize::from(list[key].is_some());
        held(0) + held(1) + held(2) + held(3)
    }

    #[kani::proof]
    #[kani::unwind(18)]
    fn a_removal_loses_no_other_key() {
        let mut both = Both::any();
        let key = any_key();
        let before = both.list[usize::from(key.0)].take();
        let done = both.map.remove(&key);
        assert!(done == before, "a removal gives the value it takes");
        both.agrees();
        kani::cover!(done.is_some() && both.map.len() == 3);
        kani::cover!(done.is_none());
        core::mem::forget(both);
    }

    #[kani::proof]
    #[kani::unwind(18)]
    fn an_insertion_is_found() {
        let mut both = Both::any();
        let (key, value) = (any_key(), kani::any());
        let before = both.list[usize::from(key.0)].replace(value);
        let done = both.map.insert(key, value);
        assert!(done == before, "an insertion gives the value it replaces");
        both.agrees();
        kani::cover!(done.is_none() && both.map.len() == 4);
        kani::cover!(done.is_some());
        core::mem::forget(both);
    }

    #[kani::proof]
    #[kani::unwind(18)]
    fn a_new_map_takes_a_first_key() {
        let mut both = Both {
            map: FlatMap::new(),
            list: [None; KEYS],
        };
        let (key, value) = (any_key(), kani::any());
        assert!(both.map.get(&key).is_none() && both.map.remove(&key).is_none());
        assert!(both.map.insert(key, value).is_none());
        both.list[usize::from(key.0)] = Some(value);
        both.agrees();
        core::mem::forget(both);
    }
}
