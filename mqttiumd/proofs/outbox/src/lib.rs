//! One call on every effect box of three places and three reservations.
//!
//! [`State::any`] says which boxes are valid; every call ends with
//! [`State::agrees`], which says that the box it leaves is one of them.
#![cfg(kani)]

mod harnesses {
    use core::num::NonZeroUsize;
    use mqttiumd_contract::capacity::{BoundedQueue, Resource};
    use mqttiumd_contract::effects::proof::{ENTRIES, Entry, PLACES, reserved};
    use mqttiumd_contract::effects::{
        Effect, EffectReservation, Outbox, OutboxId, OwnedEffect, ReservationError, ReserveRefused,
    };
    use mqttiumd_contract::ids::{ContinuationId, EffectId, EffectSeq, LogicalOwnerId, RunEpoch};

    const THIS: u64 = 1;

    fn effect(sequence: u64) -> OwnedEffect {
        let id = EffectId {
            epoch: RunEpoch::new(0),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(sequence),
        };
        let continuation = ContinuationId::new(0);
        OwnedEffect::new(id, Effect::Continue { continuation })
    }

    fn any_entry() -> Entry {
        let generation = kani::any();
        let places = kani::any();
        kani::assume(places <= PLACES);
        match kani::any::<u8>() {
            0 => Entry::Spent,
            1 if places != 0 => Entry::Held(generation, places),
            _ => Entry::Free(generation),
        }
    }

    /// The entry after the end of its reservation.
    fn ended(generation: u64) -> Entry {
        generation.checked_add(1).map_or(Entry::Spent, Entry::Free)
    }

    /// The box, and what it is expected to hold, kept apart from it.
    struct State {
        outbox: Outbox,
        entries: [Entry; ENTRIES],
        /// The sequences of the effects held are `0..queued`.
        queued: usize,
    }

    impl State {
        /// Every valid box: what is reserved and what is filled fit in it
        /// together.
        fn any() -> Self {
            Self::with(kani::any())
        }

        /// Every valid box that holds `queued` effects.
        fn with(queued: usize) -> Self {
            let entries = [any_entry(), any_entry(), any_entry()];
            kani::assume(queued <= PLACES && queued + reserved(&entries) <= PLACES);
            let mut outbox = Outbox::from_entries(OutboxId::of_serial(THIS), &entries);
            if queued > 0 {
                outbox.hold(effect(0));
            }
            if queued > 1 {
                outbox.hold(effect(1));
            }
            if queued > 2 {
                outbox.hold(effect(2));
            }
            Self {
                outbox,
                entries,
                queued,
            }
        }

        fn agrees(&self) {
            assert!(
                self.outbox.entries_are(&self.entries),
                "each entry holds what is expected, and the count is theirs"
            );
            let used = self.queued + reserved(&self.entries);
            assert!(
                self.outbox.len() == self.queued
                    && self.outbox.capacity() == PLACES
                    && used <= PLACES
                    && self.outbox.free_slots() == PLACES - used,
                "the places reserved and filled fit in the box"
            );
        }

        /// The held entry that `key` names, its generation and its places.
        fn named(&self, serial: u64, slot: u32, generation: u64) -> Option<(usize, usize)> {
            let index = slot as usize;
            match self.entries.get(index) {
                Some(Entry::Held(held, places)) if serial == THIS && *held == generation => {
                    Some((index, *places))
                }
                _ => None,
            }
        }

        fn first_free(&self) -> Option<(usize, u64)> {
            match self.entries {
                [Entry::Free(generation), _, _] => Some((0, generation)),
                [_, Entry::Free(generation), _] => Some((1, generation)),
                [_, _, Entry::Free(generation)] => Some((2, generation)),
                _ => None,
            }
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn reserve_does_what_check_says() {
        let mut state = State::any();
        let places: NonZeroUsize = kani::any();
        let said = state.outbox.check_reserve(places);
        let done = state.outbox.reserve(places);
        assert!(said.err() == done.err(), "check and reserve say the same");
        let room = PLACES - state.queued - reserved(&state.entries);
        let mut expected = None;
        if let Some((index, generation)) = state.first_free()
            && places.get() <= room
        {
            state.entries[index] = Entry::Held(generation, places.get());
            let outbox = OutboxId::of_serial(THIS);
            let key = EffectReservation::from_parts(outbox, index as u32, generation);
            expected = Some(key);
        }
        assert!(
            done.ok() == expected,
            "granted when there are places and an entry"
        );
        state.agrees();
        kani::cover!(done.is_ok());
        kani::cover!(done == Err(ReserveRefused::TableExhausted));
        kani::cover!(matches!(done, Err(ReserveRefused::LargerThanBox { .. })));
        let lacks = |what| matches!(done, Err(ReserveRefused::Need(need)) if need.resource == what);
        kani::cover!(lacks(Resource::EffectSlots));
        kani::cover!(lacks(Resource::Reservations));
        core::mem::forget(state);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn release_gives_back_what_was_not_filled() {
        let mut state = State::any();
        let (serial, slot, generation): (u64, u32, u64) = (kani::any(), kani::any(), kani::any());
        let key = EffectReservation::from_parts(OutboxId::of_serial(serial), slot, generation);
        let named = state.named(serial, slot, generation);
        let done = state.outbox.release(key);
        assert!(
            done.ok() == named.map(|(_, places)| places),
            "only the key of a reservation ends it"
        );
        if let Some((index, _)) = named {
            state.entries[index] = ended(generation);
        }
        state.agrees();
        kani::cover!(named.is_some());
        kani::cover!(named.is_some() && generation == u64::MAX);
        kani::cover!(done == Err(ReservationError::Stale));
        kani::cover!(done == Err(ReservationError::ForeignOutbox));
        kani::cover!(done == Err(ReservationError::UnknownSlot));
        core::mem::forget(state);
    }

    /// The number of effects held is a constant in each harness: the solver
    /// then sees no computed address among them.
    fn publish(queued: usize) {
        let mut state = State::with(queued);
        let (serial, slot, generation): (u64, u32, u64) = (kani::any(), kani::any(), kani::any());
        let key = EffectReservation::from_parts(OutboxId::of_serial(serial), slot, generation);
        let named = state.named(serial, slot, generation);
        let done = state.outbox.publish(key, effect(queued as u64));
        let left = done.as_ref().ok().copied();
        core::mem::forget(done);
        assert!(
            left == named.map(|(_, places)| places - 1),
            "every place of a reservation is filled, and no other"
        );
        if let Some((index, places)) = named {
            state.queued += 1;
            state.entries[index] = match places {
                1 => ended(generation),
                _ => Entry::Held(generation, places - 1),
            };
        }
        state.agrees();
        let mut sequence = 0;
        let mut in_order = true;
        for held in state.outbox.pending() {
            in_order &= held.id().sequence.get() == sequence;
            sequence += 1;
        }
        assert!(
            in_order,
            "the effects wait in the order in which they entered"
        );
        kani::cover!(left == Some(0));
        kani::cover!(queued == 2 || left == Some(1));
        kani::cover!(named.is_none());
        core::mem::forget(state);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn publish_fills_the_first_place() {
        publish(0);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn publish_fills_the_second_place() {
        publish(1);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn publish_fills_the_last_place() {
        publish(2);
    }

    /// The queue of the box, on numbers: `skipped` entered and left, and
    /// `held` entered since. All the places of the ring are so reached.
    fn queue(skipped: u32, held: u32) -> BoundedQueue<u32> {
        let mut queue = BoundedQueue::with_capacity(PLACES).unwrap();
        for number in 0..skipped {
            let _ = queue.try_push_back(number);
            let _ = queue.pop_front();
        }
        for number in skipped..skipped + held {
            let _ = queue.try_push_back(number);
        }
        queue
    }

    /// `queue` gives the numbers of `numbers` in order, then nothing.
    fn gives(mut queue: BoundedQueue<u32>, numbers: core::ops::Range<u32>) -> bool {
        let mut same = queue.len() as u32 == numbers.end - numbers.start;
        for number in numbers {
            same &= queue.pop_front() == Some(number);
        }
        same && queue.pop_front().is_none()
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn the_queue_gives_first_what_entered_first() {
        const FULL: u32 = PLACES as u32;
        for skipped in 0..FULL {
            for held in 0..=FULL {
                let mut one = queue(skipped, held);
                let end = skipped + held;
                let done = one.try_push_back(end);
                assert!(
                    done == if held < FULL { Ok(()) } else { Err(end) },
                    "the queue refuses only when it is full"
                );
                assert!(
                    gives(one, skipped..end + u32::from(held < FULL)),
                    "the first that entered leaves first"
                );
            }
        }
    }
}
