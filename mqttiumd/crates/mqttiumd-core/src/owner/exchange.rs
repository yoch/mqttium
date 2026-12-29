//! An inbound exchange: a QoS 2 publication from its PUBLISH to its end, or a
//! QoS 1 one until its PUBACK is written.

use super::*;
use crate::credits::Account;

#[cfg(test)]
mod indexes;
#[cfg(kani)]
pub mod proof;
#[cfg(test)]
mod transitions;

#[derive(Clone, PartialEq, Eq, Debug)]
// Without a tag of its own the proof takes four times the memory.
#[cfg_attr(kani, repr(u8))]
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

/// What an exchange takes of the account of the owner once the store has its
/// message, or if the store is told nothing of it: its place, and no byte. The
/// content of a message in memory counts with its receivers.
pub(super) const KEPT: Credits = Credits::new(PayloadBytes::ZERO, ExchangeSlots::new(1));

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

impl Released {
    /// Whether it is applied before the change it is planned beside, `ended`
    /// being the exchange that this change ends as `Event::Ended`.
    ///
    /// A row keeps its index until it ends, and an answer is let go in view of
    /// the change: it comes after it. The copy of a message, for one, may let go
    /// the answer to that very message, which has no copy any more once it left.
    ///
    /// Only when both end an exchange, the larger index goes first. No row
    /// needs it. It decides which place the next exchange takes, that of the
    /// smaller index, and which of the two operations the ring of the finished
    /// ones keeps longer.
    pub(super) fn first(&self, ended: Option<usize>) -> bool {
        self.next == Next::End && ended.is_some_and(|ended| self.slot > ended)
    }
}

/// What an exchange becomes when its first answer, or its held one, leaves.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Next {
    /// A PUBACK waits for its write receipt.
    Ack {
        effect: EffectId,
        connection: ConnectionKey,
    },
    /// A PUBREC that accepts: the exchange awaits its PUBREL.
    AwaitPubrel,
    /// A PUBREC that refuses, or an answer that nobody gets: the exchange is
    /// over.
    End,
}

impl Next {
    /// What `frame` makes of the exchange it answers. `sent` is its effect, and
    /// where it goes; `None` if the client has left the connection it is for.
    #[inline]
    pub(super) const fn after(
        frame: &OutboundFrame,
        sent: Option<(EffectId, ConnectionKey)>,
    ) -> Self {
        match (frame, sent) {
            // Sent or not: a client that did not get it asks for it again.
            (
                OutboundFrame::Pubrec {
                    reason: AckReason::Success,
                    ..
                },
                _,
            ) => Self::AwaitPubrel,
            (OutboundFrame::Puback { .. }, Some((effect, connection))) => {
                Self::Ack { effect, connection }
            }
            _ => Self::End,
        }
    }

    /// The state it names, unless the exchange is over.
    #[inline]
    pub(super) const fn state(self) -> Option<SlotState> {
        match self {
            Self::Ack { effect, connection } => Some(SlotState::AckPending { effect, connection }),
            Self::AwaitPubrel => Some(SlotState::AwaitPubrel),
            Self::End => None,
        }
    }
}

/// What a PUBLISH at QoS 1 or 2 is to the exchange that has its Packet
/// Identifier.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum OnPublish {
    /// Another message, for a new exchange beside this one, at QoS 1, which has
    /// no row in the store and ends on its own.
    Beside,
    /// Another message. The store has one row for it and for this exchange, at
    /// QoS 2, which ends first (`Owner::replaced_by`).
    Blocked,
    /// A copy, at another QoS or after the PUBREL.
    ProtocolError,
    /// A copy of a message that has no answer yet. The answer keeps its place in
    /// the order of the connection, that of the first copy received there.
    Copy { place: u64 },
    /// A copy of a message that was answered: this PUBREC leaves again.
    Again(OutboundFrame),
    /// No Packet Identifier leads to such an exchange.
    Impossible,
}

/// What a PUBREL is to the exchange that has its Packet Identifier.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum OnPubrel {
    /// Its client has no PUBREC of this exchange, on this connection or before.
    Unknown,
    /// The exchange is at QoS 1, or its PUBREC never left.
    ProtocolError,
    /// The release is owed. `clear_held`: the PUBREC that waits to leave again
    /// goes with it.
    Release { clear_held: bool },
    /// The release is owed already, and its PUBCOMP goes to this PUBREL.
    Again,
    /// A copy, on the same connection.
    Absorbed,
    /// No Packet Identifier leads to such an exchange.
    Impossible,
}

/// A held answer whose turn has come.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Due {
    pub(super) slot: usize,
    pub(super) frame: OutboundFrame,
    /// The reception of the latest copy, not that of the first, which gives the
    /// place.
    pub(super) serial: Option<u64>,
}

/// What happens to an exchange.
#[derive(Debug)]
// As `SlotState`.
#[cfg_attr(kani, repr(u8))]
pub(super) enum Event {
    /// Another message takes its Packet Identifier, at QoS 1: its client has
    /// forgotten it (`Slot::owns`), and its command goes on, for its
    /// receivers.
    Replaced,
    /// Its PUBLISH came again, as this origin.
    PublishAgain((ConnectionGeneration, u64)),
    /// Its PUBLISH came again, as `origin`, and its PUBREC waits for its turn
    /// to leave again.
    RepeatHeld {
        frame: OutboundFrame,
        origin: (ConnectionGeneration, u64),
    },
    /// The store answered the admission, and the PUBREC leaves.
    Committed(Finished),
    /// The store answered the admission, and the PUBACK leaves.
    AckReady {
        result: Finished,
        effect: EffectId,
        connection: ConnectionKey,
    },
    /// The store answered the admission, and `frame` waits for its turn.
    AnswerHeld {
        result: Finished,
        frame: OutboundFrame,
    },
    /// The answer that waited for its turn leaves.
    AnswerLeaves(Next),
    /// Its command has no known result yet.
    StillUnknown {
        phase: CommandPhase,
        resolution: Option<(DeadlineToken, EffectId)>,
        armed: Option<DeadlineToken>,
    },
    /// Its release is owed and not submitted. `pubrel` asked for it.
    ReleaseRequested {
        pubrel: Option<(ConnectionGeneration, u64)>,
    },
    /// Its release is submitted. `pubrel` asked for it just now.
    ReleaseSubmitted {
        in_flight: InFlight,
        pubrel: Option<(ConnectionGeneration, u64)>,
    },
    /// Its PUBREL came again, as this origin, on another connection.
    PubrelAgain((ConnectionGeneration, u64)),
    /// The store refused its release, which is kept until this deadline.
    ReleaseKept(DeadlineToken),
    /// The release that was kept waits for room to be made again.
    ReleaseDeferred(alloc::boxed::Box<Finished>),
    /// Its command has a last result, or its PUBACK is written: it is over.
    Ended,
    /// The same, for one that the store has nothing of.
    EndedInMemory,
    ConnectionLost,
    SessionEnded,
}

/// What an event leaves of an exchange.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum After {
    Stays,
    /// It stays, and its message is no longer in this process.
    Lighter,
    /// It is over: the row, as it was, is to be removed.
    Ends,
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
    /// the same Packet Identifier (`Slot::owns`). At QoS 2 only.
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

    /// Whether a PUBLISH, received on `connection`, belongs to this exchange,
    /// which has its Packet Identifier, or is another message (record 0001).
    ///
    /// On the connection that carried the exchange it belongs to it, and the
    /// state says what is done. On another one the client may have lost its
    /// state, and counts its identifiers from the start again. The content tells
    /// then, not DUP, which does not prove that an earlier copy was received
    /// (MQTT 5.0, 3.3.1.1): taken for a copy, another message would be
    /// acknowledged and lost.
    ///
    /// - At QoS 2 the same content is a copy: a message must not be delivered
    ///   twice. The store keeps what tells it, for the runs that follow. An
    ///   exchange that does not know what its message says takes any other for a
    ///   copy. Once it ends, there is no copy any more (MQTT-4.3.3-6).
    /// - At QoS 1 nothing is a copy: a message delivered twice is allowed.
    fn owns(
        &self,
        connection: ConnectionGeneration,
        qos: Qos,
        says: impl FnOnce() -> MessageDigest,
    ) -> bool {
        self.carried_by(connection)
            || (qos == Qos::ExactlyOnce
                && self.qos == qos
                && !self.ends()
                && self.digest.is_none_or(|digest| digest == says()))
    }

    /// What a PUBLISH at `qos`, received at `order` on `connection` under the
    /// Packet Identifier of this exchange, is to it. `says`: its content.
    #[inline]
    pub(super) fn on_publish(
        &self,
        (connection, order): (ConnectionGeneration, u64),
        qos: Qos,
        says: impl FnOnce() -> MessageDigest,
    ) -> OnPublish {
        use crate::durable_ack::{DuplicatePublishDecision, on_duplicate_publish};
        if !self.owns(connection, qos, says) {
            return if self.qos == Qos::ExactlyOnce {
                OnPublish::Blocked
            } else {
                OnPublish::Beside
            };
        }
        if self.qos != qos {
            return OnPublish::ProtocolError;
        }
        match on_duplicate_publish(self.inbound_stage(), self.packet_id) {
            DuplicatePublishDecision::Absorb => OnPublish::Copy {
                place: order::place(connection, self.place_origin).unwrap_or(order),
            },
            DuplicatePublishDecision::Resend(frame) => OnPublish::Again(frame),
            // After its PUBREL a client may only resend PUBREL.
            DuplicatePublishDecision::ProtocolError => OnPublish::ProtocolError,
            DuplicatePublishDecision::Impossible => OnPublish::Impossible,
        }
    }

    /// What a PUBREL, received on `connection` under the Packet Identifier of
    /// this exchange, is to it.
    ///
    /// On another connection, the exchange of a message that is being stored is
    /// not that of the PUBREL: its client has no PUBREC of it. The PUBREL ends
    /// one that was refused since.
    #[inline]
    pub(super) fn on_pubrel(&self, connection: ConnectionGeneration) -> OnPubrel {
        use crate::durable_ack::{PubrelDecision, on_pubrel};
        let twice = self.qos == Qos::ExactlyOnce;
        let carried = self.carried_by(connection);
        let admitting = matches!(self.state, SlotState::AdmissionPending(..));
        if !carried && (!twice || admitting) {
            return OnPubrel::Unknown;
        }
        if !twice {
            return OnPubrel::ProtocolError;
        }
        match on_pubrel(self.inbound_stage()) {
            PubrelDecision::ProtocolError => OnPubrel::ProtocolError,
            PubrelDecision::Release { clear_held } => OnPubrel::Release { clear_held },
            // No second release, and no PUBCOMP before the commit.
            PubrelDecision::AlreadyReleasing if carried => OnPubrel::Absorbed,
            PubrelDecision::AlreadyReleasing => OnPubrel::Again,
            PubrelDecision::Impossible => OnPubrel::Impossible,
        }
    }

    /// `event` happens to this exchange: the one place that changes a row. In a
    /// state where the event has no meaning, it is a fault and changes nothing.
    pub(super) fn on(&mut self, event: Event) -> Result<After, CoreFault> {
        let admitting = matches!(self.state, SlotState::AdmissionPending(..));
        // Once its session has ended, no answer leaves for the message.
        let answers = admitting && !self.retired;
        let held = matches!(self.state, SlotState::AnswerHeld { .. });
        let written = matches!(self.state, SlotState::AckPending { .. });
        let requested = matches!(self.state, SlotState::ReleaseRequested);
        let refused = match &self.state {
            SlotState::ReleasePending(release) => release.phase == CommandPhase::RejectedCertain,
            _ => false,
        };
        let releasing = matches!(self.state, SlotState::ReleasePending(_)) && !refused;
        let twice = self.qos == Qos::ExactlyOnce;
        match event {
            Event::Replaced if admitting && !twice => self.replaced = true,
            Event::PublishAgain(origin) if self.unanswered() || self.awaits_release() => {
                self.publish_origin = Some(origin);
                // On its connection, it keeps the place of the first one.
                if !self.carried_by(origin.0) {
                    self.place_origin = Some(origin);
                }
            }
            Event::RepeatHeld { frame, origin } if self.state == SlotState::AwaitPubrel => {
                self.publish_origin = Some(origin);
                self.place_origin = Some(origin);
                let resent = true;
                self.state = SlotState::AnswerHeld { frame, resent };
            }
            Event::Committed(result) if answers && twice => {
                self.admission = Some(result);
                self.state = SlotState::AwaitPubrel;
                return Ok(After::Lighter);
            }
            Event::AckReady {
                result,
                effect,
                connection,
            } if answers && !twice => {
                self.admission = Some(result);
                self.state = SlotState::AckPending { effect, connection };
                return Ok(After::Lighter);
            }
            Event::AnswerHeld { result, frame } if answers => {
                self.admission = Some(result);
                let resent = false;
                self.state = SlotState::AnswerHeld { frame, resent };
                return Ok(After::Lighter);
            }
            Event::AnswerLeaves(next) if self.holds_answer_to(next) => match next.state() {
                Some(state) => self.state = state,
                None => return Ok(After::Ends),
            },
            Event::StillUnknown {
                phase,
                resolution,
                armed,
            } => match &mut self.state {
                SlotState::AdmissionPending(command, _) | SlotState::ReleasePending(command)
                    if !refused =>
                {
                    command.still_unknown(phase, resolution, armed);
                }
                _ => return Err(CoreFault::StalePlan),
            },
            Event::ReleaseRequested { pubrel } if self.awaits_release() => {
                self.state = SlotState::ReleaseRequested;
                self.place_origin = pubrel.or(self.place_origin);
            }
            Event::ReleaseSubmitted { in_flight, pubrel }
                if !self.in_memory && (self.awaits_release() || (self.ends() && !releasing)) =>
            {
                self.state = SlotState::ReleasePending(in_flight);
                self.place_origin = pubrel.or(self.place_origin);
            }
            Event::PubrelAgain(origin) if self.ends() => self.place_origin = Some(origin),
            Event::ReleaseKept(deadline) => match &mut self.state {
                SlotState::ReleasePending(release) if releasing => {
                    release.phase = CommandPhase::RejectedCertain;
                    release.deadline = deadline;
                }
                _ => return Err(CoreFault::StalePlan),
            },
            Event::ReleaseDeferred(result) if refused && !self.retired => {
                self.state = SlotState::ReleaseRetry(result);
            }
            // A refused release is owed for as long as the session is there.
            Event::Ended
                if admitting
                    || releasing
                    || (written && !self.in_memory)
                    || (refused && self.retired) =>
            {
                return Ok(After::Ends);
            }
            Event::EndedInMemory
                if self.in_memory && (written || self.awaits_release() || requested) =>
            {
                return Ok(After::Ends);
            }
            // A PUBREC that was held counts as sent: the client asks for it
            // again.
            Event::ConnectionLost if self.holds_acceptance() => {
                self.state = SlotState::AwaitPubrel;
            }
            Event::ConnectionLost if (held || written) && self.has_result() => {
                return Ok(After::Ends);
            }
            // The command goes on, and its last result ends the exchange.
            Event::SessionEnded if admitting || releasing || refused => self.retired = true,
            Event::SessionEnded => return Ok(After::Ends),
            _ => return Err(CoreFault::StalePlan),
        }
        Ok(After::Stays)
    }

    /// Whether the result of its admission is known, or it had none to wait for.
    const fn has_result(&self) -> bool {
        self.admission.is_some() || self.in_memory
    }

    /// Whether a PUBREC that accepts the message waits for its turn.
    const fn holds_acceptance(&self) -> bool {
        match &self.state {
            SlotState::AnswerHeld { frame, .. } => {
                matches!(Next::after(frame, None), Next::AwaitPubrel)
            }
            _ => false,
        }
    }

    /// Whether the held answer, if there is one, makes this exchange `next` when
    /// it leaves.
    fn holds_answer_to(&self, next: Next) -> bool {
        let refused = !self.holds_acceptance();
        let twice = self.qos == Qos::ExactlyOnce;
        matches!(self.state, SlotState::AnswerHeld { .. })
            && match next {
                Next::Ack { .. } => !twice,
                Next::AwaitPubrel => !refused,
                Next::End => twice && refused && self.has_result(),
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

/// The exchanges of a session that its end, or the loss of its connection,
/// reaches, and that `Exchanges::next_ended` has still to visit.
#[derive(Debug)]
pub(super) struct Ending {
    session: SessionId,
    rows: alloc::vec::IntoIter<usize>,
    session_ended: bool,
}

impl Ending {
    /// In slot order: it decides the places that later exchanges take, and
    /// which ended operations are remembered.
    fn new(session: SessionId, mut rows: alloc::vec::Vec<usize>, session_ended: bool) -> Self {
        rows.sort_unstable();
        Self {
            session,
            rows: rows.into_iter(),
            session_ended,
        }
    }
}

/// The exchanges, one row each, and the indexes that find them. A row keeps
/// its index until it ends. Each index says what the rows say, and each row
/// has one lease, given back when it ends: only the methods here write them.
#[derive(Debug)]
pub(super) struct Exchanges {
    rows: BoundedSlab<Slot>,
    #[cfg(not(test))]
    leases: LeaseTable,
    #[cfg(test)]
    pub(super) leases: LeaseTable,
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
    /// No exchange, in the tables `rows` and `leases`. `operations` is what the operations
    /// of the owner have in common.
    pub(super) fn new(
        (rows, leases): (BoundedSlab<Slot>, LeaseTable),
        operations: (StoreIncarnation, RunEpoch, LogicalOwnerId),
        max_sessions: usize,
        max_exchanges: usize,
    ) -> Self {
        let (_, epoch, owner) = operations;
        Self {
            rows,
            leases,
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

    /// What the exchanges take, of what they may.
    #[inline]
    pub(super) fn account(&self) -> &Account {
        self.leases.account()
    }

    /// Whether an exchange of this cost has a place (`open`).
    #[inline]
    pub(super) fn room_for(&self, cost: Credits) -> Result<(), LeaseRefused> {
        self.leases.check(cost)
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

    /// What a PUBLISH is to the exchange that has its Packet Identifier, if one
    /// has (`Slot::on_publish`).
    #[inline]
    pub(super) fn on_publish(
        &self,
        (session, packet_id): (SessionId, InboundPacketId),
        origin: (ConnectionGeneration, u64),
        qos: Qos,
        says: impl FnOnce() -> MessageDigest,
    ) -> Option<(usize, OnPublish)> {
        let slot = self.find(session, packet_id)?;
        Some((slot, self.rows[slot].on_publish(origin, qos, says)))
    }

    /// What a PUBREL is to the exchange that has its Packet Identifier, if one
    /// has (`Slot::on_pubrel`).
    #[inline]
    pub(super) fn on_pubrel(
        &self,
        (session, packet_id): (SessionId, InboundPacketId),
        connection: ConnectionGeneration,
    ) -> Option<(usize, OnPubrel)> {
        let slot = self.find(session, packet_id)?;
        Some((slot, self.rows[slot].on_pubrel(connection)))
    }

    /// The exchange at QoS 2 that a new message on `connection` can end: it was
    /// carried by an earlier connection, and waits for a PUBREL that its client
    /// has forgotten. One that is still being stored is waited for.
    pub(super) fn replaceable(
        &self,
        (session, packet_id): (SessionId, InboundPacketId),
        connection: ConnectionGeneration,
    ) -> Option<usize> {
        self.find(session, packet_id).filter(|&slot| {
            let held = &self.rows[slot];
            held.state == SlotState::AwaitPubrel && !held.carried_by(connection)
        })
    }

    /// The oldest held answer of `session`, whose connection is `current`, if
    /// nothing precedes it any more. `seen`: as in `preceded`.
    pub(super) fn next_held(
        &self,
        session: SessionId,
        seen: Option<Seen>,
        current: ConnectionGeneration,
    ) -> Option<Due> {
        let planned = |index| seen.filter(|seen| seen.slot == index);
        let (order, slot, frame) = (self.of_session(session))
            .filter_map(|(index, slot)| {
                let SlotState::AnswerHeld { frame, .. } = slot.state else {
                    return None;
                };
                let order = match planned(index) {
                    // The transition answers it: it holds nothing to let go.
                    Some(Seen { order: None, .. }) => return None,
                    Some(seen) => seen.order,
                    None => order::place(current, slot.place_origin),
                };
                Some((order, index, frame))
            })
            .min_by_key(|(order, index, _)| (*order, *index))?;
        if order.is_some_and(|order| self.preceded(session, order, seen, || Some(current))) {
            return None;
        }
        let serial = planned(slot)
            .and_then(|seen| seen.serial)
            .or_else(|| order::place(current, self.rows[slot].publish_origin));
        Some(Due {
            slot,
            frame,
            serial,
        })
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

    /// Adds the exchange `make` builds, under a lease of `cost`.
    #[inline]
    pub(super) fn open(
        &mut self,
        cost: Credits,
        make: impl FnOnce(LeaseKey) -> Slot,
    ) -> Result<(), CoreFault> {
        let lease = (self.leases.reserve(cost)).map_err(|_| CoreFault::StalePlan)?;
        self.push(|| make(lease))
    }

    /// Adds the exchange `make` builds from a row of the store, under the lease
    /// of its rank. Its payload never entered this process.
    pub(super) fn recover(&mut self, make: impl FnOnce(LeaseKey) -> Slot) -> Result<(), CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        let lease = LeaseKey {
            account: self.leases.account().id(),
            slot: u32::try_from(self.rows.len()).map_err(|_| STALE)?,
            generation: LeaseGeneration::new(0),
        };
        self.leases.restore(lease, KEPT).map_err(|_| STALE)?;
        self.push(|| make(lease))
    }

    /// Adds the exchange `make` builds, in its place of the table.
    #[inline]
    fn push(&mut self, make: impl FnOnce() -> Slot) -> Result<(), CoreFault> {
        let index = self
            .rows
            .insert_with(make)
            .map_err(|()| CoreFault::StalePlan)?;
        let slot = &self.rows[index];
        let own = self.slots_by_session.get_or_insert_default(slot.session);
        own.rows.insert(index);
        own.answers += usize::from(slot.closed_by().is_some());
        if slot.holds_identifier() {
            self.slot_by_key
                .insert((slot.session, slot.packet_id), index);
        }
        self.index_state(index);
        Ok(())
    }

    /// `event` happens to the exchange at `index`. If it ends, its place and its
    /// lease are given back, and the result of its admission is returned.
    #[inline]
    pub(super) fn apply(
        &mut self,
        index: usize,
        event: Event,
    ) -> Result<Option<Finished>, CoreFault> {
        let slot = self.rows.get(index).ok_or(CoreFault::StalePlan)?;
        let served = matches!(slot.state, SlotState::ReleaseRequested)
            && matches!(event, Event::ReleaseSubmitted { .. } | Event::EndedInMemory);
        let named = slot.holds_identifier();
        self.leaves_state(index);
        let after = self.rows[index].on(event);
        let after = after.and_then(|after| self.settle_lease(index, after));
        if served && after.is_ok() {
            self.release_cursor = index.saturating_add(1);
        }
        let ends = after == Ok(After::Ends);
        // An exchange that let its Packet Identifier go never takes it again.
        let slot = &self.rows[index];
        debug_assert!(named || !slot.holds_identifier());
        if named && (ends || !slot.holds_identifier()) {
            self.slot_by_key.remove(&(slot.session, slot.packet_id));
        }
        if ends {
            return Ok(self.remove(index));
        }
        self.enters_state(index);
        if self.rows[index].retired {
            self.retired_slots.insert(index);
        }
        after.map(|_| None)
    }

    /// The lease of the exchange at `index` follows it. Once the store has
    /// answered, the lease keeps the exchange and returns all its bytes, as
    /// that of an exchange recovered from the store holds none (record 0061):
    /// the answer may wait for a client that reads nothing, and the
    /// publications of the others need the room meanwhile.
    #[inline]
    fn settle_lease(&mut self, index: usize, after: After) -> Result<After, CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        let lease = self.rows[index].lease;
        match after {
            After::Stays => {}
            After::Lighter => {
                self.rows[index].lease = self.leases.lighten(lease, KEPT).ok_or(STALE)?;
            }
            After::Ends => {
                if self.leases.release(lease) != Ok(ReleaseOutcome::Released) {
                    return Err(STALE);
                }
            }
        }
        Ok(after)
    }

    /// Removes the exchange at `index`, which no index of its state holds any
    /// more, and returns its admission, the one field its callers keep; the rest
    /// of the row is dropped in place.
    fn remove(&mut self, index: usize) -> Option<Finished> {
        let slot = &mut self.rows[index];
        let (session, retired) = (slot.session, slot.retired);
        let admission = slot.admission.take();
        if let Some(own) = self.slots_by_session.get_mut(&session) {
            own.rows.remove(&index);
        }
        if retired {
            self.retired_slots.remove(&index);
            self.forget_if_none(session);
        }
        self.rows.discard(index);
        admission
    }

    /// Another message takes this Packet Identifier.
    pub(super) fn replaces(
        &mut self,
        session: SessionId,
        packet_id: InboundPacketId,
    ) -> Result<(), CoreFault> {
        if let Some(old) = self.find(session, packet_id) {
            self.apply(old, Event::Replaced)?;
        }
        Ok(())
    }

    /// `session` loses `connection`: what waits to be written there is to end. A
    /// session with no such answer costs one look-up.
    pub(super) fn close(
        &self,
        session: SessionId,
        connection: ConnectionGeneration,
        work: &dyn crate::work::WorkObserver,
    ) -> Ending {
        let own = self.slots_by_session.get(&session);
        let mut rows = alloc::vec::Vec::new();
        if let Some(own) = own.filter(|own| own.answers > 0) {
            work.note(crate::work::Work::ClosedSlot, own.rows.len());
            rows.extend((own.rows.iter()).filter(|&index| {
                let closed_by = self.rows[index].closed_by();
                debug_assert!(closed_by.is_none_or(|by| by == connection));
                closed_by.is_some()
            }));
        }
        Ending::new(session, rows, false)
    }

    /// `session` ends, and each of its exchanges with it, but for those whose
    /// command goes on.
    pub(super) fn retire(&self, session: SessionId) -> Ending {
        let rows = self.of_session(session).map(|(index, _)| index).collect();
        Ending::new(session, rows, true)
    }

    /// Goes on with `ending` to the next exchange that is over and whose
    /// admission is to be remembered, and returns that admission. `None` once
    /// all of them are done.
    pub(super) fn next_ended(
        &mut self,
        ending: &mut Ending,
    ) -> Result<Option<Finished>, CoreFault> {
        for index in ending.rows.by_ref() {
            let event = if ending.session_ended {
                Event::SessionEnded
            } else {
                Event::ConnectionLost
            };
            if let Some(admission) = self.apply(index, event)? {
                return Ok(Some(admission));
            }
        }
        if ending.session_ended {
            self.forget_if_none(ending.session);
        }
        Ok(None)
    }

    /// `session` has ended, or ends: its set of exchanges goes with the last of
    /// them.
    fn forget_if_none(&mut self, session: SessionId) {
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
