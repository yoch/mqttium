//! One call on every slab of three places.
//!
//! `BoundedSlab` is private to `mqttiumd-core`: its file is compiled here as
//! it is.
#![cfg(kani)]

extern crate alloc;

mod contract {
    pub use mqttiumd_core::contract::capacity;
}

#[allow(dead_code)]
#[path = "../../../crates/mqttiumd-core/src/slab.rs"]
mod slab;

mod harnesses {
    use super::slab::BoundedSlab;
    use super::slab::proof::PLACES;

    /// The slab, and what it is expected to hold, kept apart from it.
    struct Slab {
        slab: BoundedSlab<u32>,
        values: [Option<u32>; PLACES],
    }

    impl Slab {
        /// Every valid slab.
        fn any() -> Self {
            let (made, free_len): (usize, usize) = (kani::any(), kani::any());
            kani::assume(made <= PLACES && free_len <= made);
            let rows: [Option<u32>; PLACES] = kani::any();
            let slab = BoundedSlab::from_rows(rows, made, kani::any(), free_len);
            kani::assume(slab.is_valid());
            let value = |at: usize| if at < made { rows[at] } else { None };
            Self {
                slab,
                values: [value(0), value(1), value(2)],
            }
        }

        fn held(&self) -> usize {
            usize::from(self.values[0].is_some())
                + usize::from(self.values[1].is_some())
                + usize::from(self.values[2].is_some())
        }

        /// The slab is valid and holds what is expected at each place, and
        /// nothing at any other.
        fn agrees(&mut self) {
            assert!(self.slab.is_valid(), "the free places are the empty rows");
            assert!(
                self.slab.len() == self.held()
                    && self.slab.is_empty() == (self.held() == 0)
                    && self.slab.capacity() == PLACES,
                "the count is that of the places taken"
            );
            let place: usize = kani::any();
            let expected = self.values.get(place).copied().flatten();
            assert!(
                self.slab.get(place).copied() == expected
                    && self.slab.get_mut(place).copied() == expected,
                "a place holds what was put there"
            );
        }
    }

    /// `insert_with` when `by_make`, `insert` otherwise.
    fn insert(by_make: bool) {
        let mut state = Slab::any();
        let value: u32 = kani::any();
        let held = state.held();
        let place = if by_make {
            state.slab.insert_with(|| value).ok()
        } else {
            let done = state.slab.insert(value);
            assert!(
                done.is_ok() || done == Err(value),
                "a refusal gives the value back"
            );
            done.ok()
        };
        assert!(
            place.is_none() == (held == PLACES),
            "refused only when every place is taken"
        );
        if let Some(place) = place {
            assert!(
                place < PLACES && state.values[place].is_none(),
                "the place given was free"
            );
            state.values[place] = Some(value);
        }
        state.agrees();
        kani::cover!(place.is_none());
        kani::cover!(place == Some(0) && held == 2);
        kani::cover!(place == Some(2));
        core::mem::forget(state);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn insert_gives_a_free_place() {
        insert(false);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn insert_with_gives_a_free_place() {
        insert(true);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn discard_empties_one_place() {
        let mut state = Slab::any();
        let place: usize = kani::any();
        let held = state.held();
        let taken = place < PLACES && state.values[place].is_some();
        assert!(
            state.slab.discard(place) == taken,
            "only a place taken is discarded"
        );
        if taken {
            state.values[place] = None;
        }
        state.agrees();
        kani::cover!(taken && held == 1);
        kani::cover!(taken && held == PLACES);
        kani::cover!(!taken && place < PLACES);
        core::mem::forget(state);
    }

    /// A new slab is valid.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_new_slab_is_empty() {
        let mut state = Slab {
            slab: BoundedSlab::with_capacity(PLACES).unwrap(),
            values: [None; PLACES],
        };
        state.agrees();
        core::mem::forget(state);
    }
}
