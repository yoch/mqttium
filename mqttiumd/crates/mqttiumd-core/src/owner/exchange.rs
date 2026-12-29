//! An inbound exchange: a QoS 2 publication from its PUBLISH to its end, or a
//! QoS 1 one until its PUBACK is written.

use super::*;

#[cfg(test)]
mod indexes;

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) enum SlotState {
    /// With its topic: a message at QoS 0 waits for it (`Owner::commands_ahead`).
    AdmissionPending(InFlight, SharedBytes),
    AwaitPubrel,
    /// The client sent its PUBREL: the broker owes the durable termination,
    /// which could not be submitted when the PUBREL was applied: no room for
    /// the answer of its `Persist` (`ReplyRoom`), no effect slots or no
    /// receipts, alone or together (rule
    /// `inbound_qos2.await_pubrel.pubrel.request`). Nothing was issued for
    /// it: no operation, no receipt, no deadline, no PUBCOMP. A wake submits it with the
    /// ordinary release (`Owner::plan_continue`); until then the exchange is
    /// no longer owed by the client (record 0061) and a repeated PUBREL is
    /// absorbed. Not durable: after a restart the exchange awaits PUBREL.
    ReleaseRequested,
    ReleasePending(InFlight),
    /// A known fenced termination awaits room for a fresh preparation.
    ReleaseRetry(alloc::boxed::Box<Finished>),
    /// The admission ended, but its own PUBACK frame is still outstanding.
    /// A later PUBLISH may reuse the Packet Identifier before this frame's
    /// write receipt is processed. Only effect + generation identifies it.
    AckPending {
        effect: EffectId,
        connection: ConnectionKey,
    },
    /// The result of the admission is known and consumed, and `frame`
    /// answers it, but an earlier publication of the same connection has
    /// no answer yet: the frame waits its turn (record 0050). `resent`
    /// says the frame repeats a PUBREC, for a PUBLISH received again while
    /// the exchange awaited its PUBREL: the client may then send PUBREL.
    AnswerHeld {
        frame: OutboundFrame,
        resent: bool,
    },
}

/// The exchanges of a session.
#[derive(Clone, Default, Debug)]
struct OfSession {
    rows: UnorderedIndexSet,
    /// How many of them have an answer that ends with the connection
    /// (`Slot::closed_by`).
    answers: usize,
}

/// A held answer the plan of a transition releases beside its change.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Released {
    pub(super) slot: usize,
    pub(super) next: Next,
}

/// What an exchange becomes when its held answer leaves.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Next {
    /// A PUBACK waits for its write receipt.
    Ack {
        effect: EffectId,
        connection: ConnectionKey,
    },
    /// A PUBREC that accepts: the exchange awaits its PUBREL.
    AwaitPubrel,
    /// A PUBREC that refuses: the exchange is over.
    End,
}

/// One slot seen as the transition being planned leaves it: unanswered at
/// `order` in the order of its connection, or answered (`None`). `serial`
/// is the PUBLISH occurrence its answer is correlated to when the
/// transition receives that PUBLISH again; `None` keeps the slot's own.
#[derive(Clone, Copy)]
pub(super) struct Seen {
    pub(super) slot: usize,
    pub(super) order: Option<u64>,
    pub(super) serial: Option<u64>,
}

/// One bounded inbound occurrence, using the shared admission path.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Slot {
    pub(super) session: SessionId,
    pub(super) packet_id: InboundPacketId,
    pub(super) exchange: ExchangeId,
    pub(super) publication: PublicationId,
    pub(super) qos: Qos,
    /// The latest PUBLISH of this active occurrence: the receipt serial
    /// its answer is correlated to. Recovery supplies no invented network
    /// ingress order.
    pub(super) publish_origin: Option<(ConnectionGeneration, u64)>,
    /// The packet that the next answer of this exchange answers: only its
    /// connection gets that answer (`Owner::plan_answer_frame`).
    ///
    /// Until the PUBREL, it is the PUBLISH that places the answer in the
    /// order of its connection: the first one received on that connection. A
    /// copy received again on the same connection refreshes `publish_origin`
    /// and keeps this place; one received on another connection takes a
    /// place there; a PUBREC sent again is placed after its copy (record
    /// 0050). Then it is the PUBREL, the first one received on its connection.
    pub(super) place_origin: Option<(ConnectionGeneration, u64)>,
    /// The admission of this exchange named no target: its PUBACK says
    /// that no subscription matched (record 0049). `false` for an exchange
    /// read from durable data, whose targets this owner never selected.
    pub(super) unmatched: bool,
    /// A retained publication: its commit clears or replaces a retained
    /// value. `false` for an exchange read from durable data.
    pub(super) retain: bool,
    /// The lease of the exchange in the account of the owner, held until
    /// the exchange ends.
    pub(super) lease: LeaseKey,
    /// The admission of the exchange once it is known committed and its
    /// PUBREC was published: a consumed command. `None` for an exchange
    /// read from durable data, whose admission belongs to an older epoch.
    pub(super) admission: Option<Finished>,
    pub(super) state: SlotState,
    /// A known durable lifecycle cut cancelled this session's own exchange.
    /// Unknown command knowledge remains here until its receipt is consumed.
    pub(super) retired: bool,
    /// What the message says, to tell a copy of it from another message under
    /// the same Packet Identifier (`Owner::belongs_to`). At QoS 2 only.
    pub(super) digest: Option<MessageDigest>,
    /// Another message has taken the Packet Identifier, at QoS 1: the exchange
    /// is in `slot_by_key` no more, and only waits for the answer of the store,
    /// which it tells nobody.
    pub(super) replaced: bool,
    /// The store has nothing of it (`Owner::plan_given`): its end needs no
    /// command either.
    pub(super) in_memory: bool,
}

/// The PUBLISH that opens an exchange, and the identities it was given.
#[derive(Clone, Copy, Debug)]
pub(super) struct Opening {
    pub(super) packet_id: InboundPacketId,
    pub(super) exchange: ExchangeId,
    pub(super) publication: PublicationId,
    pub(super) qos: Qos,
    pub(super) publish_origin: (ConnectionGeneration, u64),
    /// No target matched its topic.
    pub(super) unmatched: bool,
    pub(super) retain: bool,
}

impl Slot {
    /// An exchange whose admission, `in_flight`, is submitted.
    #[inline]
    pub(super) fn admitted(
        opening: Opening,
        (in_flight, topic): (InFlight, SharedBytes),
        digest: Option<MessageDigest>,
        lease: LeaseKey,
    ) -> Self {
        let state = SlotState::AdmissionPending(in_flight, topic);
        Self::opened(opening, state, false, digest, lease)
    }

    /// An exchange the store is told nothing of: its answer has left, or is
    /// held, as `state` says.
    #[inline]
    pub(super) fn given(
        opening: Opening,
        state: SlotState,
        digest: Option<MessageDigest>,
        lease: LeaseKey,
    ) -> Self {
        Self::opened(opening, state, true, digest, lease)
    }

    #[inline]
    fn opened(
        opening: Opening,
        state: SlotState,
        in_memory: bool,
        digest: Option<MessageDigest>,
        lease: LeaseKey,
    ) -> Self {
        Self {
            session: opening.exchange.session,
            packet_id: opening.packet_id,
            exchange: opening.exchange,
            publication: opening.publication,
            qos: opening.qos,
            publish_origin: Some(opening.publish_origin),
            place_origin: Some(opening.publish_origin),
            unmatched: opening.unmatched,
            retain: opening.retain,
            lease,
            admission: None,
            state,
            retired: false,
            digest,
            replaced: false,
            in_memory,
        }
    }

    /// An exchange read from the store, whose admission an earlier run
    /// committed.
    pub(super) fn recovered(
        exchange: ExchangeId,
        packet_id: InboundPacketId,
        publication: PublicationId,
        digest: MessageDigest,
        lease: LeaseKey,
    ) -> Self {
        Self {
            session: exchange.session,
            packet_id,
            exchange,
            publication,
            qos: Qos::ExactlyOnce,
            publish_origin: None,
            place_origin: None,
            unmatched: false,
            retain: false,
            lease,
            admission: None,
            state: SlotState::AwaitPubrel,
            retired: false,
            digest: Some(digest),
            replaced: false,
            in_memory: false,
        }
    }

    pub(super) fn unanswered(&self) -> bool {
        matches!(
            self.state,
            SlotState::AdmissionPending(..) | SlotState::AnswerHeld { .. }
        )
    }

    /// Whether the client owes its PUBREL: it may hold the PUBREC, even if a
    /// copy of it waits for its turn.
    pub(super) const fn awaits_release(&self) -> bool {
        matches!(
            self.state,
            SlotState::AwaitPubrel | SlotState::AnswerHeld { resent: true, .. }
        )
    }

    /// Whether the Packet Identifier leads to this exchange (`slot_by_key`). It
    /// is free again once its PUBACK is on its way.
    pub(super) const fn holds_identifier(&self) -> bool {
        !self.replaced && !matches!(self.state, SlotState::AckPending { .. })
    }

    /// Whether `connection` carried the last packet of this exchange. Its client
    /// knows the exchange there; on another connection it may have forgotten it.
    pub(super) fn carried_by(&self, connection: ConnectionGeneration) -> bool {
        self.place_origin
            .is_some_and(|(origin, _)| origin == connection)
    }

    /// Whether the client asked for the end of this exchange (PUBREL), or
    /// another message did (`Input::ReplaceExchange`).
    pub(super) const fn ends(&self) -> bool {
        matches!(
            self.state,
            SlotState::ReleaseRequested | SlotState::ReleasePending(_) | SlotState::ReleaseRetry(_)
        )
    }

    /// Lifecycle stage of this exchange for durable inbound acknowledgement
    /// decisions (`durable_ack`).
    pub(super) const fn inbound_stage(&self) -> crate::durable_ack::InboundStage {
        match self.state {
            SlotState::AdmissionPending(..) => crate::durable_ack::InboundStage::AdmissionPending,
            SlotState::AnswerHeld { resent, .. } => {
                crate::durable_ack::InboundStage::AnswerHeld { resent }
            }
            SlotState::AwaitPubrel => crate::durable_ack::InboundStage::AwaitPubrel,
            SlotState::ReleaseRequested
            | SlotState::ReleasePending(_)
            | SlotState::ReleaseRetry(_) => crate::durable_ack::InboundStage::ReleaseInProgress,
            SlotState::AckPending { .. } => crate::durable_ack::InboundStage::AckPending,
        }
    }

    /// Durable command kind and identity of this slot while it waits for a
    /// store answer (`AdmissionPending` or `ReleasePending`).
    pub(super) const fn durable_exchange(
        &self,
        session_ending: bool,
    ) -> Option<crate::durable_ack::Exchange> {
        let kind = match self.state {
            SlotState::AdmissionPending(..) => {
                let Some(qos) = crate::durable_ack::InboundQos::from_qos(self.qos) else {
                    return None;
                };
                crate::durable_ack::ExchangeKind::Admit {
                    qos,
                    unmatched: self.unmatched,
                    publication: self.publication,
                }
            }
            SlotState::ReleasePending(..) => crate::durable_ack::ExchangeKind::Release,
            _ => return None,
        };
        Some(crate::durable_ack::Exchange {
            kind,
            packet_id: self.packet_id,
            exchange: self.exchange,
            retired: self.retired,
            session_ending,
        })
    }

    /// The connection whose loss ends the answer of this exchange, which waits
    /// for its write or for its turn: the one bound to the session.
    pub(super) fn closed_by(&self) -> Option<ConnectionGeneration> {
        match self.state {
            SlotState::AckPending { connection, .. } => Some(connection.generation),
            SlotState::AnswerHeld { .. } => self.publish_origin.map(|(origin, _)| origin),
            _ => None,
        }
    }

    pub(super) fn in_flight(&self) -> Option<&InFlight> {
        match &self.state {
            SlotState::AdmissionPending(in_flight, _) | SlotState::ReleasePending(in_flight) => {
                Some(in_flight)
            }
            SlotState::AwaitPubrel
            | SlotState::ReleaseRequested
            | SlotState::ReleaseRetry(_)
            | SlotState::AckPending { .. }
            | SlotState::AnswerHeld { .. } => None,
        }
    }
}

/// The exchanges, one row each, and the indexes that find them. A row keeps
/// its index until it ends. Each index says what the rows say: only the
/// methods here write either.
#[derive(Debug)]
pub(super) struct Exchanges {
    rows: BoundedSlab<Slot>,
    slot_by_key: SegmentedMap<(SessionId, InboundPacketId), usize>,
    slot_by_op: ScopedSeqMap<OperationId, usize>,
    slot_by_deadline: SeqMap<DeadlineToken, usize>,
    slot_by_effect: ScopedSeqMap<EffectId, usize>,
    slots_by_session: SegmentedMap<SessionId, OfSession>,
    held_answers: usize,
    /// Those in `AdmissionPending` or `AnswerHeld`.
    unanswered: usize,
    /// Those in `AdmissionPending` of whose command the store has said
    /// nothing yet: it names the routes.
    unanswered_admissions: usize,
    release_retry_slots: BTreeSet<usize>,
    /// Those in `ReleaseRequested`, and the slot after the last one a wake
    /// submitted (`next_requested`).
    release_requested_slots: BTreeSet<usize>,
    release_cursor: usize,
    /// Those of sessions that ended while their command was in flight
    /// (`Slot::retired`).
    retired_slots: BTreeSet<usize>,
}

impl core::ops::Index<usize> for Exchanges {
    type Output = Slot;

    #[inline]
    fn index(&self, index: usize) -> &Slot {
        &self.rows[index]
    }
}

impl Exchanges {
    /// No exchange, in the table `rows`. `operations` is what the operations
    /// of the owner have in common.
    pub(super) fn new(
        rows: BoundedSlab<Slot>,
        operations: (StoreIncarnation, RunEpoch, LogicalOwnerId),
        max_sessions: usize,
        max_exchanges: usize,
    ) -> Self {
        let (_, epoch, owner) = operations;
        Self {
            rows,
            slot_by_key: SegmentedMap::with_limit(max_exchanges),
            slot_by_op: ScopedSeqMap::with_scope(operations, max_exchanges),
            slot_by_deadline: SeqMap::with_limit(max_exchanges),
            slot_by_effect: ScopedSeqMap::with_scope((epoch, owner), max_exchanges),
            slots_by_session: SegmentedMap::with_limit(max_sessions),
            held_answers: 0,
            unanswered: 0,
            unanswered_admissions: 0,
            release_retry_slots: BTreeSet::new(),
            release_requested_slots: BTreeSet::new(),
            release_cursor: 0,
            retired_slots: BTreeSet::new(),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.rows.capacity()
    }

    #[inline]
    pub(super) fn get(&self, index: usize) -> Option<&Slot> {
        self.rows.get(index)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, &Slot)> + '_ {
        self.rows.iter()
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Slot> + '_ {
        self.rows.values()
    }

    /// The one that has this Packet Identifier.
    #[inline]
    pub(super) fn find(&self, session: SessionId, packet_id: InboundPacketId) -> Option<usize> {
        self.slot_by_key.get(&(session, packet_id)).copied()
    }

    /// The one that waits for the answer to `operation`.
    #[inline]
    pub(super) fn by_operation(&self, operation: OperationId) -> Option<usize> {
        self.slot_by_op.get(&operation).copied()
    }

    /// The one whose command has the deadline `token`.
    #[inline]
    pub(super) fn by_deadline(&self, token: DeadlineToken) -> Option<usize> {
        self.slot_by_deadline.get(&token).copied()
    }

    /// The one that waits for the write of the PUBACK `effect`.
    #[inline]
    pub(super) fn by_frame(&self, effect: EffectId) -> Option<usize> {
        self.slot_by_effect.get(&effect).copied()
    }

    /// Those of `session`, in no order.
    #[inline]
    pub(super) fn of_session(
        &self,
        session: SessionId,
    ) -> impl Iterator<Item = (usize, &Slot)> + '_ {
        (self.slots_by_session.get(&session).into_iter())
            .flat_map(|own| &own.rows)
            .map(|index| (index, &self.rows[index]))
    }

    /// Those of `session`, if the loss of its connection ends the answer of one
    /// at least (`Slot::closed_by`).
    pub(super) fn with_answers(&self, session: SessionId) -> Option<&UnorderedIndexSet> {
        let own = self.slots_by_session.get(&session)?;
        (own.answers > 0).then_some(&own.rows)
    }

    /// How many answers wait for their turn.
    #[inline]
    pub(super) fn held_answers(&self) -> usize {
        self.held_answers
    }

    /// How many have no answer yet, or one that waits for its turn.
    #[inline]
    pub(super) fn unanswered(&self) -> usize {
        self.unanswered
    }

    /// Whether the store has said nothing yet of an admission.
    #[inline]
    pub(super) fn awaits_first_answer(&self) -> bool {
        self.unanswered_admissions > 0
    }

    /// What `order` asks of the exchanges of `session`, and how many they are.
    fn answer_rows(
        &self,
        session: SessionId,
    ) -> Option<(usize, impl Iterator<Item = order::Row> + '_)> {
        let own = self.slots_by_session.get(&session)?;
        let row = |index| {
            let slot: &Slot = &self.rows[index];
            (index, slot.unanswered(), slot.place_origin)
        };
        Some((own.rows.len(), own.rows.iter().map(row)))
    }

    /// Whether an answer at `order` on the connection of `session`, `current`,
    /// would overtake: another exchange of the session whose PUBLISH came
    /// earlier on that connection has no answer yet. `seen` replaces what the
    /// row says of the one exchange the transition being planned changes.
    pub(super) fn preceded(
        &self,
        session: SessionId,
        order: u64,
        seen: Option<Seen>,
        current: impl FnOnce() -> Option<ConnectionGeneration>,
    ) -> bool {
        order::preceded(
            self.unanswered,
            order,
            seen.map(|seen| (seen.slot, seen.order)),
            || self.answer_rows(session),
            current,
        )
    }

    /// `preceded`, for an answer that no exchange owes.
    pub(super) fn owes_answer_before(
        &self,
        session: SessionId,
        order: u64,
        current: impl FnOnce() -> Option<ConnectionGeneration>,
    ) -> bool {
        // The slot of no exchange: every row counts as it is.
        let none = Seen {
            slot: usize::MAX,
            order: None,
            serial: None,
        };
        self.unanswered > 0 && self.preceded(session, order, Some(none), current)
    }

    /// Whether the answer of `slot` must wait its turn on `current`, the
    /// connection of its session.
    pub(super) fn must_wait(
        &self,
        slot: &Slot,
        current: impl FnOnce() -> Option<ConnectionGeneration>,
    ) -> bool {
        order::must_wait(
            self.unanswered,
            slot.unanswered(),
            slot.place_origin,
            || self.answer_rows(slot.session),
            current,
        )
    }

    /// The finished `operation`, if an exchange keeps it: its admission, or its
    /// refused release.
    pub(super) fn finished(&self, operation: OperationId) -> Option<&Finished> {
        (self.values().filter_map(|slot| slot.admission.as_ref()))
            .chain(self.retries().map(|(_, refused)| refused))
            .find(|finished| finished.operation == operation)
    }

    /// The release that a wake submits, with its refusal if the store refused
    /// it: one of those first, if there is room for its receipt (`control`),
    /// then one that was only requested, in turn.
    pub(super) fn release_due(&self, control: bool) -> Option<(usize, Option<&Finished>)> {
        let refused = control.then(|| self.retries().next()).flatten();
        refused
            .map(|(index, refused)| (index, Some(refused)))
            .or_else(|| self.next_requested().map(|index| (index, None)))
    }

    /// Those whose release was refused and waits for its next issue, with that
    /// refusal.
    fn retries(&self) -> impl Iterator<Item = (usize, &Finished)> + '_ {
        self.release_retry_slots
            .iter()
            .filter_map(|&index| match &self.rows[index].state {
                SlotState::ReleaseRetry(refused) => Some((index, &**refused)),
                _ => None,
            })
    }

    /// How many releases are requested and not submitted.
    #[inline]
    pub(super) fn requested(&self) -> usize {
        self.release_requested_slots.len()
    }

    /// The requested release a wake serves: the first from the slot after
    /// the last one served, in turn, so that each is served within one round.
    fn next_requested(&self) -> Option<usize> {
        self.release_requested_slots
            .range(self.release_cursor..)
            .next()
            .or_else(|| self.release_requested_slots.first())
            .copied()
    }

    /// The requested release at `index` is submitted, or needs no command.
    #[inline]
    pub(super) fn release_served(&mut self, index: usize) {
        self.release_cursor = index.saturating_add(1);
    }

    /// The invariants of requested releases, checked in test builds after
    /// each transition that records or submits one: the index holds exactly
    /// the exchanges in `ReleaseRequested`, each one a known QoS 2 exchange.
    pub(super) fn requested_consistent(&self) -> bool {
        let requested = |slot: &Slot| slot.state == SlotState::ReleaseRequested;
        self.release_requested_slots.iter().all(|&index| {
            self.rows.get(index).is_some_and(|slot| {
                requested(slot)
                    && slot.qos == Qos::ExactlyOnce
                    && self.find(slot.session, slot.packet_id) == Some(index)
            })
        }) && self.values().filter(|slot| requested(slot)).count() == self.requested()
    }

    /// Those of sessions that ended, in slot order.
    pub(super) fn retired(&self) -> impl Iterator<Item = usize> + '_ {
        self.retired_slots.iter().copied()
    }

    /// Adds the exchange `make` builds, in its place of the table.
    #[inline]
    pub(super) fn push(&mut self, make: impl FnOnce() -> Slot) -> Result<(), CoreFault> {
        let index = self
            .rows
            .insert_with(make)
            .map_err(|()| CoreFault::StalePlan)?;
        let slot = &self.rows[index];
        let own = self.slots_by_session.get_or_insert_default(slot.session);
        own.rows.insert(index);
        own.answers += usize::from(slot.closed_by().is_some());
        self.index_state(index);
        Ok(())
    }

    /// Removes the exchange at `index` and returns its admission, the one field
    /// its callers keep; the rest of the row is dropped in place.
    pub(super) fn remove(&mut self, index: usize) -> Result<Option<Finished>, CoreFault> {
        let slot = self.rows.get(index).ok_or(CoreFault::StalePlan)?;
        let (session, retired) = (slot.session, slot.retired);
        if let Some(own) = self.slots_by_session.get_mut(&session) {
            own.rows.remove(&index);
            own.answers -= usize::from(slot.closed_by().is_some());
        }
        if retired {
            self.retired_slots.remove(&index);
            self.forget_if_none(session);
        }
        self.unindex_state(index);
        let admission = self.rows[index].admission.take();
        self.rows.discard(index);
        Ok(admission)
    }

    /// The exchange at `index` changes its state.
    #[inline]
    pub(super) fn enter(&mut self, index: usize, state: SlotState) {
        self.leaves_state(index);
        self.rows[index].state = state;
        self.enters_state(index);
    }

    /// The store admitted the exchange at `index`, or refused it: the result
    /// stays with the row.
    #[inline]
    pub(super) fn admitted(&mut self, index: usize, result: Finished) {
        self.rows[index].admission = Some(result);
    }

    /// The command of the exchange at `index` has no known result yet.
    pub(super) fn still_unknown(
        &mut self,
        index: usize,
        phase: CommandPhase,
        resolution: Option<(DeadlineToken, EffectId)>,
        armed: Option<DeadlineToken>,
    ) -> Result<(), CoreFault> {
        if self.rows.get(index).and_then(Slot::in_flight).is_none() {
            return Err(CoreFault::StalePlan);
        }
        self.leaves_state(index);
        if let SlotState::AdmissionPending(in_flight, _) | SlotState::ReleasePending(in_flight) =
            &mut self.rows[index].state
        {
            in_flight.still_unknown(phase, resolution, armed);
        }
        self.enters_state(index);
        Ok(())
    }

    /// The store refused the release of the exchange at `index` as fenced: the
    /// row keeps it until `deadline`.
    pub(super) fn release_fenced(
        &mut self,
        index: usize,
        deadline: DeadlineToken,
    ) -> Result<(), CoreFault> {
        if !matches!(
            self.rows.get(index).map(|slot| &slot.state),
            Some(SlotState::ReleasePending(_))
        ) {
            return Err(CoreFault::StalePlan);
        }
        self.leaves_state(index);
        if let SlotState::ReleasePending(in_flight) = &mut self.rows[index].state {
            in_flight.phase = CommandPhase::RejectedCertain;
            in_flight.deadline = deadline;
        }
        self.enters_state(index);
        Ok(())
    }

    /// The PUBLISH of the exchange at `index` came again, as `origin`, and its
    /// PUBREC, held, goes after the answers to those before it.
    #[inline]
    pub(super) fn received(&mut self, index: usize, origin: (ConnectionGeneration, u64)) {
        let slot = &mut self.rows[index];
        slot.publish_origin = Some(origin);
        slot.place_origin = Some(origin);
    }

    /// The PUBLISH of the exchange at `index` came again, as `origin`. On its
    /// connection, the exchange keeps the place of the first one.
    pub(super) fn received_again(
        &mut self,
        index: usize,
        origin: (ConnectionGeneration, u64),
    ) -> Result<(), CoreFault> {
        let slot = self.rows.get_mut(index).ok_or(CoreFault::StalePlan)?;
        slot.publish_origin = Some(origin);
        if slot.place_origin.map(|(on, _)| on) != Some(origin.0) {
            slot.place_origin = Some(origin);
        }
        Ok(())
    }

    /// The next answer of the exchange at `index` goes to the PUBREL `origin`.
    #[inline]
    pub(super) fn answers_to(
        &mut self,
        index: usize,
        origin: (ConnectionGeneration, u64),
    ) -> Result<(), CoreFault> {
        let slot = self.rows.get_mut(index).ok_or(CoreFault::StalePlan)?;
        slot.place_origin = Some(origin);
        Ok(())
    }

    /// The exchange at `index` holds `lease` in place of its own.
    #[inline]
    pub(super) fn holds(&mut self, index: usize, lease: LeaseKey) {
        self.rows[index].lease = lease;
    }

    /// Another message takes this Packet Identifier. An exchange at QoS 1 that
    /// its client has forgotten had it (`Owner::belongs_to`): its command goes
    /// on, for its receivers.
    pub(super) fn replaces(&mut self, session: SessionId, packet_id: InboundPacketId) {
        if let Some(old) = self.slot_by_key.remove(&(session, packet_id)) {
            let old = &mut self.rows[old];
            debug_assert_eq!(old.qos, Qos::AtLeastOnce);
            old.replaced = true;
        }
    }

    /// The session of the exchange at `index` ended: the exchange only waits
    /// for the end of its command.
    pub(super) fn retire(&mut self, index: usize) {
        self.rows[index].retired = true;
        self.retired_slots.insert(index);
    }

    /// `session` has ended, or ends: its set of exchanges goes with the last of
    /// them.
    pub(super) fn forget_if_none(&mut self, session: SessionId) {
        let own = self.slots_by_session.get(&session);
        if own.is_some_and(|own| own.rows.is_empty()) {
            self.slots_by_session.remove(&session);
        }
    }

    /// The exchange at `index` has its new state.
    fn enters_state(&mut self, index: usize) {
        let slot = &self.rows[index];
        if slot.closed_by().is_some()
            && let Some(own) = self.slots_by_session.get_mut(&slot.session)
        {
            own.answers += 1;
        }
        self.index_state(index);
    }

    /// The exchange at `index` is about to leave its state.
    fn leaves_state(&mut self, index: usize) {
        let slot = &self.rows[index];
        if slot.closed_by().is_some()
            && let Some(own) = self.slots_by_session.get_mut(&slot.session)
        {
            own.answers -= 1;
        }
        self.unindex_state(index);
    }

    fn index_state(&mut self, index: usize) {
        let slot = &self.rows[index];
        if slot.holds_identifier() {
            self.slot_by_key
                .insert((slot.session, slot.packet_id), index);
        }
        match &slot.state {
            SlotState::AckPending { effect, .. } => {
                self.slot_by_effect.insert(*effect, index);
            }
            SlotState::AdmissionPending(f, _) => {
                let op = f.operation;
                let dl = f.deadline();
                self.slot_by_op.insert(op, index);
                if let Some(dl) = dl {
                    self.slot_by_deadline.insert(dl, index);
                }
                self.unanswered += 1;
                self.unanswered_admissions += usize::from(!f.store_answered);
            }
            SlotState::ReleasePending(f) => {
                let op = f.operation;
                let dl = f.deadline();
                self.slot_by_op.insert(op, index);
                if let Some(dl) = dl {
                    self.slot_by_deadline.insert(dl, index);
                }
            }
            SlotState::ReleaseRetry(_) => {
                self.release_retry_slots.insert(index);
            }
            SlotState::ReleaseRequested => {
                self.release_requested_slots.insert(index);
            }
            SlotState::AnswerHeld { .. } => {
                self.held_answers += 1;
                self.unanswered += 1;
            }
            SlotState::AwaitPubrel => {}
        }
    }

    fn unindex_state(&mut self, index: usize) {
        let slot = &self.rows[index];
        if slot.holds_identifier() {
            self.slot_by_key.remove(&(slot.session, slot.packet_id));
        }
        match &slot.state {
            SlotState::AckPending { effect, .. } => {
                let effect = *effect;
                self.slot_by_effect.remove(&effect);
            }
            SlotState::AdmissionPending(f, _) => {
                let op = f.operation;
                let dl = f.deadline();
                self.slot_by_op.remove(&op);
                if let Some(dl) = dl {
                    self.slot_by_deadline.remove(&dl);
                }
                self.unanswered = self.unanswered.saturating_sub(1);
                self.unanswered_admissions -= usize::from(!f.store_answered);
            }
            SlotState::ReleasePending(f) => {
                let op = f.operation;
                let dl = f.deadline();
                self.slot_by_op.remove(&op);
                if let Some(dl) = dl {
                    self.slot_by_deadline.remove(&dl);
                }
            }
            SlotState::ReleaseRetry(_) => {
                self.release_retry_slots.remove(&index);
            }
            SlotState::ReleaseRequested => {
                self.release_requested_slots.remove(&index);
            }
            SlotState::AnswerHeld { .. } => {
                self.held_answers = self.held_answers.saturating_sub(1);
                self.unanswered = self.unanswered.saturating_sub(1);
            }
            SlotState::AwaitPubrel => {}
        }
    }
}
