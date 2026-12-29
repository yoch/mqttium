//! Access to one private row for the proof of its transitions.
use super::{
    AckReason, After, Answers, CommandPhase, ConnectionKey, DeadlineToken, EffectId, EffectSeq,
    Event, ExchangeId, Finished, InFlight, InboundPacketId, LeaseGeneration, LeaseKey,
    MessageDigest, Next, OnPublish, OnPubrel, Opening, OperationId, OutboundFrame, PubackReason,
    PublicationId, Qos, Resolutions, SharedBytes, Slot, SlotState, order::Origin,
};
use crate::contract::ids::{AccountId, ConnectionGeneration};
use crate::durable_ack::Exchange;
use alloc::boxed::Box;

/// The answer to a message, for the Packet Identifier of its row.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Reply {
    Puback(PubackReason),
    Pubrec(AckReason),
}

impl Reply {
    pub fn frame(self, packet_id: InboundPacketId) -> OutboundFrame {
        match self {
            Self::Puback(reason) => OutboundFrame::Puback { packet_id, reason },
            Self::Pubrec(reason) => OutboundFrame::Pubrec { packet_id, reason },
        }
    }

    /// `None` for a frame that answers no message, or another one.
    pub fn of(frame: &OutboundFrame, to: InboundPacketId) -> Option<Self> {
        match *frame {
            OutboundFrame::Puback { packet_id, reason } if packet_id == to => {
                Some(Self::Puback(reason))
            }
            OutboundFrame::Pubrec { packet_id, reason } if packet_id == to => {
                Some(Self::Pubrec(reason))
            }
            _ => None,
        }
    }
}

/// A command with the store. `resolutions`: how many were asked.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Command {
    pub operation: OperationId,
    pub phase: CommandPhase,
    pub deadline: DeadlineToken,
    pub persist: EffectId,
    pub resolutions: Option<u64>,
    pub store_answered: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum State {
    Admission(Command),
    AwaitPubrel,
    Requested,
    Release(Command),
    /// The refused operation.
    Retry(OperationId),
    Ack(EffectId, ConnectionKey),
    /// With `resent`. No reply: another frame.
    Held(Option<Reply>, bool),
}

/// Every field of a row but its topic, empty here, its session, that of
/// `exchange`, and its lease, which no event reads.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Row {
    pub packet_id: InboundPacketId,
    pub exchange: ExchangeId,
    pub publication: PublicationId,
    pub qos: Qos,
    pub publish_origin: Origin,
    pub place_origin: Origin,
    pub unmatched: bool,
    pub retain: bool,
    /// The operation of its admission, once its result is known.
    pub admission: Option<OperationId>,
    pub state: State,
    pub retired: bool,
    pub digest: Option<MessageDigest>,
    pub replaced: bool,
    pub in_memory: bool,
}

/// What a held answer makes of its exchange.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Becomes {
    Ack(EffectId, ConnectionKey),
    AwaitPubrel,
    End,
}

/// An event, as `Event`. An operation stands for its result.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Happens {
    Replaced,
    PublishAgain((ConnectionGeneration, u64)),
    RepeatHeld(Reply, (ConnectionGeneration, u64)),
    Committed(OperationId),
    AckReady(OperationId, EffectId, ConnectionKey),
    AnswerHeld(OperationId, Reply),
    AnswerLeaves(Becomes),
    StillUnknown(
        CommandPhase,
        Option<(DeadlineToken, EffectId)>,
        Option<DeadlineToken>,
    ),
    ReleaseRequested(Origin),
    ReleaseSubmitted(Command, Origin),
    PubrelAgain((ConnectionGeneration, u64)),
    ReleaseKept(DeadlineToken),
    ReleaseDeferred(OperationId),
    Ended,
    EndedInMemory,
    ConnectionLost,
    SessionEnded,
}

/// What it leaves, as `After`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Leaves {
    Stays,
    Lighter,
    Ends,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Published {
    Beside,
    Blocked,
    ProtocolError,
    Copy(u64),
    Again(Option<Reply>),
    Impossible,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Released {
    Unknown,
    ProtocolError,
    Release { clear_held: bool },
    Again,
    Absorbed,
    Impossible,
}

fn answers(persist: EffectId, resolutions: Option<u64>) -> Answers {
    let mut answers = Answers::new(persist);
    answers.resolutions = resolutions.map(|emitted| {
        Box::new(Resolutions {
            emitted,
            present: 0,
            recent: [EffectSeq::new(0); _],
            landmarks: [EffectSeq::new(0); _],
        })
    });
    answers
}

fn in_flight(command: Command) -> InFlight {
    InFlight {
        operation: command.operation,
        phase: command.phase,
        deadline: command.deadline,
        answers: answers(command.persist, command.resolutions),
        store_answered: command.store_answered,
    }
}

fn command(held: &InFlight) -> Command {
    let InFlight {
        operation,
        phase,
        deadline,
        answers,
        store_answered,
    } = held;
    Command {
        operation: *operation,
        phase: *phase,
        deadline: *deadline,
        persist: answers.persist,
        resolutions: answers.resolutions.as_ref().map(|asked| asked.emitted),
        store_answered: *store_answered,
    }
}

fn finished(operation: OperationId) -> Finished {
    let persist = EffectId {
        epoch: operation.epoch(),
        owner: operation.owner(),
        sequence: EffectSeq::new(1),
    };
    Finished::new(
        operation,
        Answers::new(persist),
        CommandPhase::Consumed,
        None,
    )
}

fn state(state: State, packet_id: InboundPacketId, topic: SharedBytes) -> SlotState {
    match state {
        State::Admission(held) => SlotState::AdmissionPending(in_flight(held), topic),
        State::AwaitPubrel => SlotState::AwaitPubrel,
        State::Requested => SlotState::ReleaseRequested,
        State::Release(held) => SlotState::ReleasePending(in_flight(held)),
        State::Retry(refused) => SlotState::ReleaseRetry(Box::new(finished(refused))),
        State::Ack(effect, connection) => SlotState::AckPending { effect, connection },
        State::Held(reply, resent) => SlotState::AnswerHeld {
            frame: reply.map_or(OutboundFrame::Pingresp, |reply| reply.frame(packet_id)),
            resent,
        },
    }
}

const LEASE: LeaseKey = LeaseKey {
    account: AccountId::new(0),
    slot: 0,
    generation: LeaseGeneration::new(0),
};

pub struct Probe(Slot);

impl Probe {
    pub fn new(row: Row, topic: SharedBytes) -> Self {
        Self(Slot {
            session: row.exchange.session,
            packet_id: row.packet_id,
            exchange: row.exchange,
            publication: row.publication,
            qos: row.qos,
            publish_origin: row.publish_origin,
            place_origin: row.place_origin,
            unmatched: row.unmatched,
            retain: row.retain,
            lease: LEASE,
            admission: row.admission.map(finished),
            state: state(row.state, row.packet_id, topic),
            retired: row.retired,
            digest: row.digest,
            replaced: row.replaced,
            in_memory: row.in_memory,
        })
    }

    pub fn row(&self) -> Row {
        // Each field is named: a new one is not forgotten here.
        let Slot {
            session: _,
            packet_id,
            exchange,
            publication,
            qos,
            publish_origin,
            place_origin,
            unmatched,
            retain,
            lease: _,
            admission,
            state,
            retired,
            digest,
            replaced,
            in_memory,
        } = &self.0;
        Row {
            packet_id: *packet_id,
            exchange: *exchange,
            publication: *publication,
            qos: *qos,
            publish_origin: *publish_origin,
            place_origin: *place_origin,
            unmatched: *unmatched,
            retain: *retain,
            admission: admission.as_ref().map(|done| done.operation),
            state: match state {
                SlotState::AdmissionPending(held, _) => State::Admission(command(held)),
                SlotState::AwaitPubrel => State::AwaitPubrel,
                SlotState::ReleaseRequested => State::Requested,
                SlotState::ReleasePending(held) => State::Release(command(held)),
                SlotState::ReleaseRetry(refused) => State::Retry(refused.operation),
                SlotState::AckPending { effect, connection } => State::Ack(*effect, *connection),
                SlotState::AnswerHeld { frame, resent } => {
                    State::Held(Reply::of(frame, *packet_id), *resent)
                }
            },
            retired: *retired,
            digest: *digest,
            replaced: *replaced,
            in_memory: *in_memory,
        }
    }

    /// The row that the PUBLISH of `row` opens: with its command at the store,
    /// or in memory, answered or not yet as the state of `row` says.
    pub fn opens(row: Row, topic: SharedBytes) -> Option<Self> {
        let opening = Opening {
            packet_id: row.packet_id,
            exchange: row.exchange,
            publication: row.publication,
            qos: row.qos,
            publish_origin: row.publish_origin?,
            unmatched: row.unmatched,
            retain: row.retain,
        };
        Some(Self(match row.state {
            State::Admission(held) => {
                Slot::admitted(opening, (in_flight(held), topic), row.digest, LEASE)
            }
            _ => Slot::given(
                opening,
                state(row.state, row.packet_id, topic),
                row.digest,
                LEASE,
            ),
        }))
    }

    pub fn recovered(row: Row, digest: MessageDigest) -> Self {
        let (exchange, packet_id, publication) = (row.exchange, row.packet_id, row.publication);
        Self(Slot::recovered(
            exchange,
            packet_id,
            publication,
            digest,
            LEASE,
        ))
    }

    /// `Slot::on`. `None`: refused.
    pub fn on(&mut self, happens: Happens) -> Option<Leaves> {
        let event = match happens {
            Happens::Replaced => Event::Replaced,
            Happens::PublishAgain(origin) => Event::PublishAgain(origin),
            Happens::RepeatHeld(reply, origin) => Event::RepeatHeld {
                frame: reply.frame(self.0.packet_id),
                origin,
            },
            Happens::Committed(done) => Event::Committed(finished(done)),
            Happens::AckReady(done, effect, connection) => Event::AckReady {
                result: finished(done),
                effect,
                connection,
            },
            Happens::AnswerHeld(done, reply) => Event::AnswerHeld {
                result: finished(done),
                frame: reply.frame(self.0.packet_id),
            },
            Happens::AnswerLeaves(next) => Event::AnswerLeaves(match next {
                Becomes::Ack(effect, connection) => Next::Ack { effect, connection },
                Becomes::AwaitPubrel => Next::AwaitPubrel,
                Becomes::End => Next::End,
            }),
            Happens::StillUnknown(phase, resolution, armed) => Event::StillUnknown {
                phase,
                resolution,
                armed,
            },
            Happens::ReleaseRequested(pubrel) => Event::ReleaseRequested { pubrel },
            Happens::ReleaseSubmitted(held, pubrel) => Event::ReleaseSubmitted {
                in_flight: in_flight(held),
                pubrel,
            },
            Happens::PubrelAgain(origin) => Event::PubrelAgain(origin),
            Happens::ReleaseKept(deadline) => Event::ReleaseKept(deadline),
            Happens::ReleaseDeferred(done) => Event::ReleaseDeferred(Box::new(finished(done))),
            Happens::Ended => Event::Ended,
            Happens::EndedInMemory => Event::EndedInMemory,
            Happens::ConnectionLost => Event::ConnectionLost,
            Happens::SessionEnded => Event::SessionEnded,
        };
        self.0.on(event).ok().map(|after| match after {
            After::Stays => Leaves::Stays,
            After::Lighter => Leaves::Lighter,
            After::Ends => Leaves::Ends,
        })
    }

    /// `Next::after`, for an answer that leaves as `sent`.
    pub fn after(frame: &OutboundFrame, sent: Option<(EffectId, ConnectionKey)>) -> Becomes {
        match Next::after(frame, sent) {
            Next::Ack { effect, connection } => Becomes::Ack(effect, connection),
            Next::AwaitPubrel => Becomes::AwaitPubrel,
            Next::End => Becomes::End,
        }
    }

    pub fn on_publish(
        &self,
        origin: (ConnectionGeneration, u64),
        qos: Qos,
        says: MessageDigest,
    ) -> Published {
        match self.0.on_publish(origin, qos, || says) {
            OnPublish::Beside => Published::Beside,
            OnPublish::Blocked => Published::Blocked,
            OnPublish::ProtocolError => Published::ProtocolError,
            OnPublish::Copy { place } => Published::Copy(place),
            OnPublish::Again(frame) => Published::Again(Reply::of(&frame, self.0.packet_id)),
            OnPublish::Impossible => Published::Impossible,
        }
    }

    pub fn on_pubrel(&self, connection: ConnectionGeneration) -> Released {
        match self.0.on_pubrel(connection) {
            OnPubrel::Unknown => Released::Unknown,
            OnPubrel::ProtocolError => Released::ProtocolError,
            OnPubrel::Release { clear_held } => Released::Release { clear_held },
            OnPubrel::Again => Released::Again,
            OnPubrel::Absorbed => Released::Absorbed,
            OnPubrel::Impossible => Released::Impossible,
        }
    }

    pub fn durable_exchange(&self, session_ending: bool) -> Option<Exchange> {
        self.0.durable_exchange(session_ending)
    }
}
