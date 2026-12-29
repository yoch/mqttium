//! An inbound exchange: a QoS 2 publication from its PUBLISH to its end, or a
//! QoS 1 one until its PUBACK is written.

use super::*;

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

    /// The connection whose close ends this exchange: the one its PUBACK
    /// awaits a write on, or the one whose PUBLISH its held answer follows.
    pub(super) fn closed_by(&self) -> Option<ConnectionGeneration> {
        match self.state {
            SlotState::AckPending { connection, .. } => Some(connection.generation),
            SlotState::AnswerHeld { .. } => self.publish_origin.map(|(origin, _)| origin),
            _ => None,
        }
    }

    /// The generation of the PUBACK this exchange awaits a write on.
    pub(super) fn ack_pending_on(&self) -> Option<ConnectionGeneration> {
        match self.state {
            SlotState::AckPending { connection, .. } => Some(connection.generation),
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
