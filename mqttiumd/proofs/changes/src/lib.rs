//! The file follows a table held in memory, whatever happens to one row.
#[cfg(kani)]
mod harnesses {
    use std::ops::{Bound, RangeBounds};

    use mqttiumd_store_api::changes::{Changes, Keys, Taken};

    type Row = Option<u8>;

    /// A set of the keys 0 to 63, exact, without the tree of the store.
    #[derive(Clone, Default)]
    struct Bits(u64);

    impl Keys<u8> for Bits {
        fn insert(&mut self, key: &u8) {
            self.0 |= 1 << key;
        }

        fn holds(&self, key: &u8) -> bool {
            self.0 & (1 << key) != 0
        }

        fn count(&self) -> usize {
            self.0.count_ones() as usize
        }
    }

    fn any_key() -> u8 {
        kani::any_where(|key| *key < 64)
    }

    /// The changes of a table in any state, and one row of it: what the file
    /// holds of it and what the table does.
    struct Any {
        changes: Changes<u8, Bits>,
        key: u8,
        in_file: Row,
        in_table: Row,
        mark: Option<u8>,
        greatest: Option<u8>,
        noted: bool,
    }

    /// Every state that the invariant allows. The rows of the file are up to
    /// the mark, those of the table up to the greatest key, and a row that is
    /// not noted is the same in both, up to the mark.
    fn any() -> Any {
        let mut changes = Changes::default();
        let mark = kani::any::<bool>().then(any_key);
        if let Some(mark) = &mark {
            changes.touch(mark);
        }
        let _ = changes.take();
        let later = kani::any::<bool>().then(any_key);
        if let Some(later) = &later {
            changes.touch(later);
        }
        let key = any_key();
        let touched: bool = kani::any();
        if touched {
            changes.touch(&key);
        }
        let held = mark >= Some(key);
        let greatest = mark.max(later).max(touched.then_some(key));
        let noted = held && (touched || later == Some(key));
        let in_file = kani::any();
        let in_table = kani::any();
        kani::assume(in_file == None || held);
        kani::assume(in_table == None || greatest >= Some(key));
        kani::assume(in_file == in_table || noted || !held);
        Any {
            changes,
            key,
            in_file,
            in_table,
            mark,
            greatest,
            noted,
        }
    }

    /// What the file holds of the row once it was written.
    fn written(taken: &Taken<u8, Bits>, key: u8, in_file: Row, in_table: Row) -> Row {
        let left = if taken.noted().holds(&key) {
            None
        } else {
            in_file
        };
        if in_table.is_some() && taken.wants(&key) {
            assert!(left.is_none(), "C1: a row is inserted where there is none");
            in_table
        } else {
            left
        }
    }

    /// One change of any row keeps the invariant, and any write in any state
    /// leaves in the file the row of the table.
    #[kani::proof]
    fn a_write_gives_the_file_the_rows_of_the_table() {
        let Any {
            mut changes,
            key,
            in_file,
            mut in_table,
            mark,
            greatest,
            noted,
        } = any();
        let other = any_key();
        changes.touch(&other);
        if other == key {
            in_table = kani::any();
        }
        let taken = changes.take();
        assert_eq!(
            written(&taken, key, in_file, in_table),
            in_table,
            "C2: the file follows"
        );
        assert!(
            (taken.past(), Bound::Unbounded).contains(&key) == taken.is_past(&key),
            "C6: the rows past the mark are those the file never had"
        );
        assert!(
            !(taken.is_past(&key) && taken.noted().holds(&key)),
            "C7: a row is noted or past the mark, not both"
        );
        kani::cover!(
            noted && in_table.is_none() && in_file.is_some(),
            "a row leaves the file"
        );
        kani::cover!(
            noted && in_table.is_some() && in_file.is_some(),
            "a row is written again"
        );
        kani::cover!(mark < Some(key) && in_table.is_some(), "a row is new");
        kani::cover!(
            other != key && Some(other) > greatest,
            "another row is the greatest"
        );
    }

    /// After a write the next one starts from what the file holds: a row that
    /// is not touched is not written, one that the file may hold is noted.
    #[kani::proof]
    fn the_next_changes_start_from_the_file() {
        let Any {
            mut changes,
            key,
            in_file,
            in_table,
            greatest,
            ..
        } = any();
        let file = written(&changes.take(), key, in_file, in_table);
        let mut next = changes.clone();
        let taken = next.take();
        assert_eq!(
            written(&taken, key, file, in_table),
            in_table,
            "C3: nothing is lost after"
        );
        let one = any_key();
        assert!(
            taken.wants(&one) == (greatest < Some(one)),
            "C4: the mark is the greatest key"
        );
        changes.touch(&key);
        assert!(
            (changes.noted() == 1) == (greatest >= Some(key)),
            "C5: noted if the file may have it"
        );
        kani::cover!(changes.noted() == 0, "a new row leaves nothing");
        kani::cover!(changes.noted() == 1, "an old row is noted");
    }
}
