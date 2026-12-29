//! One step of `LeaseTable` from every valid table of three slots.
//!
//! [`Table::any`] says which tables are valid; every step ends with
//! [`Table::agrees`], which says that the table it leaves is one of them.
#[cfg(kani)]
mod harnesses {
    use core::num::NonZeroU32;
    use mqttiumd_core::contract::capacity::{ExchangeSlots, PayloadBytes};
    use mqttiumd_core::contract::ids::{AccountId, LeaseGeneration, LeaseKey};
    use mqttiumd_core::credits::{Account, Credits, ReleaseOutcome};
    use mqttiumd_core::each_slot;
    use mqttiumd_core::leases::proof::{SLOTS, SlotState};
    use mqttiumd_core::leases::{LeaseRefused, LeaseTable, RestoreRefused};

    const OWNER: AccountId = AccountId::new(1);

    fn cost(bytes: u64, slots: u64) -> Credits {
        Credits::new(PayloadBytes::new(bytes), ExchangeSlots::new(slots))
    }

    fn any_cost() -> Credits {
        cost(kani::any(), kani::any())
    }

    fn any_key() -> LeaseKey {
        LeaseKey {
            account: AccountId::new(kani::any()),
            slot: kani::any(),
            generation: LeaseGeneration::new(kani::any()),
        }
    }

    fn key(slot: usize, generation: u64) -> LeaseKey {
        LeaseKey {
            account: OWNER,
            slot: slot as u32,
            generation: LeaseGeneration::new(generation),
        }
    }

    /// `a + b` in both dimensions, or `None` when it passes `limit`.
    fn sum(a: Credits, b: Credits, limit: Credits) -> Option<Credits> {
        let bytes = a.bytes.get().checked_add(b.bytes.get())?;
        let slots = a.slots.get().checked_add(b.slots.get())?;
        (bytes <= limit.bytes.get() && slots <= limit.slots.get()).then_some(cost(bytes, slots))
    }

    /// The table, and what it is expected to be, kept apart from it.
    struct Table {
        table: LeaseTable,
        limit: Credits,
        used: Credits,
        slots: [SlotState; SLOTS],
    }

    impl Table {
        /// Every valid table. A slot was never used, or it holds or held
        /// last a lease of any generation: its next one follows, or there is
        /// none after the last. What is used is anything within the limits;
        /// [`Self::others`] ties it to the leases.
        fn any() -> Self {
            let (limit, used) = (any_cost(), any_cost());
            kani::assume(sum(used, Credits::ZERO, limit).is_some());
            let mut slots: [SlotState; SLOTS] = [(Some(0), None); SLOTS];
            each_slot!(index => if kani::any() {
                let generation: u64 = kani::any();
                slots[index].0 = generation.checked_add(1);
                slots[index].1 = kani::any::<bool>().then_some((generation, any_cost()));
            });
            Self {
                table: LeaseTable::from_slots(Account::from_parts(OWNER, used, limit), &slots),
                limit,
                used,
                slots,
            }
        }

        /// The sum of the leases other than one that costs `charge`: what
        /// is used is that sum and `charge`.
        fn others(&self, charge: Credits) -> Credits {
            let others = any_cost();
            kani::assume(sum(others, charge, self.limit) == Some(self.used));
            others
        }

        /// The table is valid and holds what is expected, nothing else.
        fn agrees(&self) {
            assert!(
                self.table.slots_are(&self.slots),
                "each slot holds what is expected"
            );
            assert!(
                self.table.summary_is_of(&self.slots),
                "the free slots and the counts are those of the slots"
            );
            assert!(
                self.table.account().used() == self.used
                    && self.table.account().limit() == self.limit,
                "the account is charged for the leases held"
            );
        }

        /// The lease `wanted` names: its slot and its cost.
        fn named(&self, wanted: LeaseKey) -> Option<(usize, Credits)> {
            let index = wanted.slot as usize;
            let (generation, charge) = self.slots.get(index)?.1?;
            (wanted == key(index, generation)).then_some((index, charge))
        }

        /// The lowest slot that can be taken, and its generation.
        fn first_free(&self) -> Option<(usize, u64)> {
            each_slot!(index => if let (Some(next), None) = self.slots[index] {
                return Some((index, next));
            });
            None
        }

        fn hold(&mut self, index: usize, generation: u64, charge: Credits, used: Credits) {
            self.used = used;
            self.slots[index] = (generation.checked_add(1), Some((generation, charge)));
        }
    }

    #[kani::proof]
    #[kani::unwind(2)]
    fn reserve_does_what_check_says() {
        let mut state = Table::any();
        let charge = any_cost();
        let said = state.table.check(charge);
        let done = state.table.reserve(charge);
        assert!(said.err() == done.err(), "check and reserve say the same");
        let mut expected = None;
        if let Some((index, next)) = state.first_free()
            && let Some(total) = sum(state.used, charge, state.limit)
        {
            state.hold(index, next, charge, total);
            expected = Some(key(index, next));
        }
        assert!(
            done.ok() == expected,
            "granted when there is room, in the lowest free slot"
        );
        state.agrees();
        core::mem::forget(state);
        kani::cover!(done.is_ok());
        kani::cover!(done == Err(LeaseRefused::TableFull));
        kani::cover!(done == Err(LeaseRefused::TableExhausted));
        kani::cover!(matches!(done, Err(LeaseRefused::Limit { .. })));
        kani::cover!(matches!(done, Err(LeaseRefused::LargerThanAccount(_))));
    }

    #[kani::proof]
    #[kani::unwind(2)]
    fn release_gives_back_one_lease_once() {
        let mut state = Table::any();
        let wanted = any_key();
        let named = state.named(wanted);
        let others = named.map(|(_, charge)| state.others(charge));
        let done = state.table.release(wanted);
        let mut expected = ReleaseOutcome::Stale;
        if let (Some((index, _)), Some(others)) = (named, others) {
            state.used = others;
            state.slots[index].1 = None;
            expected = ReleaseOutcome::Released;
        }
        assert!(done == Ok(expected), "only the key of a lease releases it");
        state.agrees();
        core::mem::forget(state);
        kani::cover!(named.is_some());
        kani::cover!(named.is_none() && wanted.account != OWNER);
        kani::cover!(named.is_none() && wanted.account == OWNER);
    }

    #[kani::proof]
    #[kani::unwind(2)]
    fn lighten_replaces_one_lease() {
        let mut state = Table::any();
        let (wanted, charge) = (any_key(), any_cost());
        let named = state.named(wanted);
        let others = named.map(|(_, held)| state.others(held));
        let done = state.table.lighten(wanted, charge);
        let mut expected = named.map(|_| wanted);
        if let (Some((index, old)), Some(others)) = (named, others)
            && let Some(next) = state.slots[index].0
            && charge != old
            && charge.bytes <= old.bytes
            && charge.slots <= old.slots
        {
            let total = sum(others, charge, state.limit).unwrap();
            state.hold(index, next, charge, total);
            expected = Some(key(index, next));
        }
        assert!(
            done == expected,
            "a lease only gets lighter, under a new key"
        );
        state.agrees();
        core::mem::forget(state);
        kani::cover!(done.is_none());
        kani::cover!(done == Some(wanted));
        kani::cover!(done.is_some() && done != Some(wanted));
    }

    #[kani::proof]
    #[kani::unwind(2)]
    fn restore_takes_an_empty_slot_once() {
        let mut state = Table::any();
        let (wanted, charge) = (any_key(), any_cost());
        let done = state.table.restore(wanted, charge);
        let (index, generation) = (wanted.slot as usize, wanted.generation.get());
        let mut expected = false;
        if wanted.account == OWNER
            && let Some((Some(next), None)) = state.slots.get(index)
            && *next <= generation
            && let Some(total) = sum(state.used, charge, state.limit)
        {
            state.hold(index, generation, charge, total);
            expected = true;
        }
        assert!(
            done.is_ok() == expected,
            "no slot is given twice, nor a generation"
        );
        state.agrees();
        core::mem::forget(state);
        kani::cover!(done.is_ok());
        kani::cover!(done == Err(RestoreRefused::ForeignAccount));
        kani::cover!(done == Err(RestoreRefused::UnknownSlot));
        kani::cover!(done == Err(RestoreRefused::SlotHeld));
        kani::cover!(done == Err(RestoreRefused::GenerationReused));
        kani::cover!(matches!(done, Err(RestoreRefused::LimitExceeded(_))));
    }

    /// A new table gives a slot its storage at its first lease, which the
    /// tables of the other harnesses have from the start.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_new_table_makes_its_slots_when_they_are_taken() {
        let limit = any_cost();
        let count = NonZeroU32::new(SLOTS as u32).unwrap();
        let mut state = Table {
            table: LeaseTable::new(OWNER, limit, count).unwrap(),
            limit,
            used: Credits::ZERO,
            slots: [(Some(0), None); SLOTS],
        };
        state.agrees();
        let (index, generation, charge) = (kani::any(), kani::any(), any_cost());
        kani::assume(index < SLOTS && sum(state.used, charge, limit).is_some());
        assert!(
            state.table.restore(key(index, generation), charge).is_ok(),
            "a stored lease finds its slot in a new table"
        );
        state.hold(index, generation, charge, charge);
        state.agrees();
        kani::cover!(index == 0);
        kani::cover!(index == SLOTS - 1);
        core::mem::forget(state);
    }
}
