//! The indexes of the exchanges say what the rows say: checked on the rows
//! alone, after each step of the test worlds.

use super::*;

impl Owner {
    /// Asks each index for every row, then compares the sizes: an index that
    /// lacks a row fails at that row, one that keeps an entry of a row that is
    /// gone, or changed, fails on its size. One pass over the rows.
    pub(in crate::owner) fn assert_exchange_indexes(&self) {
        let exchanges = &self.slots;
        let (mut keys, mut operations, mut deadlines, mut effects) = (0, 0, 0, 0);
        let (mut held, mut unanswered, mut admissions) = (0, 0, 0);
        let (mut retries, mut requested, mut retired) = (0, 0, 0);
        for (index, slot) in exchanges.iter() {
            if !slot.replaced && !matches!(slot.state, SlotState::AckPending { .. }) {
                let key = (slot.session, slot.packet_id);
                assert_eq!(exchanges.slot_by_key.get(&key), Some(&index), "{key:?}");
                keys += 1;
            }
            if slot.retired {
                assert!(
                    exchanges.retired_slots.contains(&index),
                    "{index} is retired"
                );
                retired += 1;
            }
            let mut in_flight = |flight: &InFlight| {
                let operation = flight.operation;
                assert_eq!(exchanges.slot_by_op.get(&operation), Some(&index));
                operations += 1;
                if let Some(deadline) = flight.deadline() {
                    assert_eq!(exchanges.slot_by_deadline.get(&deadline), Some(&index));
                    deadlines += 1;
                }
            };
            match &slot.state {
                SlotState::AdmissionPending(flight, _) => {
                    in_flight(flight);
                    unanswered += 1;
                    admissions += usize::from(!flight.store_answered);
                }
                SlotState::ReleasePending(flight) => in_flight(flight),
                SlotState::ReleaseRetry(_) => {
                    assert!(exchanges.release_retry_slots.contains(&index), "{index}");
                    retries += 1;
                }
                SlotState::ReleaseRequested => {
                    assert!(
                        exchanges.release_requested_slots.contains(&index),
                        "{index}"
                    );
                    requested += 1;
                }
                SlotState::AckPending { effect, .. } => {
                    assert_eq!(exchanges.slot_by_effect.get(effect), Some(&index));
                    effects += 1;
                }
                SlotState::AnswerHeld { .. } => {
                    held += 1;
                    unanswered += 1;
                }
                SlotState::AwaitPubrel => {}
            }
        }
        assert_eq!(exchanges.slot_by_key.len(), keys, "by Packet Identifier");
        assert_eq!(exchanges.slot_by_op.len(), operations, "by operation");
        assert_eq!(exchanges.slot_by_deadline.len(), deadlines, "by deadline");
        assert_eq!(exchanges.slot_by_effect.len(), effects, "by effect");
        assert_eq!(
            exchanges.release_retry_slots.len(),
            retries,
            "to release again"
        );
        assert_eq!(
            exchanges.release_requested_slots.len(),
            requested,
            "to release"
        );
        assert_eq!(exchanges.retired_slots.len(), retired, "retired");
        assert_eq!(exchanges.held_answers, held, "answers held");
        assert_eq!(exchanges.unanswered, unanswered, "unanswered");
        assert_eq!(exchanges.unanswered_admissions, admissions, "store silent");
        self.assert_sets_of_exchanges(held + effects);
    }

    /// Each set holds an exchange once, and only its own: the sizes then say
    /// that none is missing. The `ending` answers are each for the connection
    /// bound to their session.
    fn assert_sets_of_exchanges(&self, ending: usize) {
        let exchanges = &self.slots;
        let (mut listed, mut answers) = (0, 0);
        for (session, own) in exchanges.slots_by_session.iter() {
            let bound = self.connection_of(*session);
            let mut closed = 0;
            for index in &own.rows {
                let slot = &exchanges[index];
                assert_eq!(slot.session, *session);
                if let Some(connection) = slot.closed_by() {
                    assert_eq!(Some(connection), bound, "{index} answers {session:?}");
                    closed += 1;
                }
            }
            assert_eq!(own.answers, closed, "answers of {session:?}");
            assert!(!own.rows.is_empty() || self.session_by_id.contains_key(session));
            listed += own.rows.len();
            answers += closed;
        }
        assert_eq!(listed, exchanges.len(), "by session");
        assert_eq!(answers, ending, "answers that end with a connection");
    }
}

/// `owner.leases`, in a test: the table is a field of the exchanges.
impl core::ops::Deref for Owner {
    type Target = Exchanges;

    fn deref(&self) -> &Exchanges {
        &self.slots
    }
}

impl core::ops::DerefMut for Owner {
    fn deref_mut(&mut self) -> &mut Exchanges {
        &mut self.slots
    }
}

/// What a test sees of the table, besides what the owner does.
impl Exchanges {
    pub(in crate::owner) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(in crate::owner) fn to_vec(&self) -> alloc::vec::Vec<Slot> {
        self.rows.to_vec()
    }

    /// How many sessions have a set of exchanges, which may be empty.
    pub(in crate::owner) fn sets(&self) -> usize {
        self.slots_by_session.len()
    }

    pub(in crate::owner) fn deadlines(&self) -> usize {
        self.slot_by_deadline.len()
    }
}

impl core::ops::IndexMut<usize> for Exchanges {
    fn index_mut(&mut self, index: usize) -> &mut Slot {
        &mut self.rows[index]
    }
}
