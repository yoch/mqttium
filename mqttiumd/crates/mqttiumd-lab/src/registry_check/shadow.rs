//! The shadow model: what the checker knows of the inbound QoS 2 exchanges
//! of the producer session from the inputs it supplied and the effects the
//! owner emitted, and nothing else. It never asks the owner what it decided.

use std::collections::BTreeMap;

use mqttiumd_core::contract::command::Recipe;
use mqttiumd_core::contract::effects::{Effect, Input};
use mqttiumd_core::contract::ids::{
    ConnectionGeneration, DeadlineToken, EffectId, ExchangeId, InboundPacketId, OperationId,
    SessionId,
};
use mqttiumd_core::contract::outcome::{CommitFacts, StoreOutcome, StoreReply};
use mqttiumd_core::contract::packet::{AckReason, InboundPacket, OutboundFrame};

/// The session whose exchanges are checked.
pub const PRODUCER: SessionId = SessionId::new(1);

/// The kind of a command of an exchange.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpKind {
    Admit,
    Release,
}

/// How an operation ended, as its results told.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Terminal {
    Committed,
    Rejected,
}

/// One command the owner submitted for an exchange of the producer.
#[derive(Clone, Debug)]
pub struct Op {
    pub kind: OpKind,
    pub pid: u16,
    pub exchange: ExchangeId,
    pub operation: OperationId,
    /// The effect of its `Persist`.
    pub persist: EffectId,
    /// The effects of its `ResolveAndFence`s, in order.
    pub resolutions: Vec<EffectId>,
    /// What a commit of it establishes, read from its recipe.
    pub facts: CommitFacts,
    /// The latest deadline armed for it, if any.
    pub deadline: Option<DeadlineToken>,
    pub terminal: Option<Terminal>,
    /// A result left it undecided.
    pub indeterminate: bool,
}

/// What the shadow believes an exchange is waiting for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Belief {
    /// Its admission `op` was submitted and has no terminal result.
    AdmissionPending { op: usize },
    /// Its admission ended and no answer for it left while a connection
    /// was current: the answer waits. `resent` when the waiting answer
    /// repeats a PUBREC already sent, `refusal` when it refuses.
    /// When the connection that carried the latest PUBLISH of the exchange
    /// ends, a waiting refusal ends the exchange and a waiting PUBREC is
    /// taken as sent: nothing can carry it any more.
    AnswerHeld { resent: bool, refusal: bool },
    /// Its PUBREC left, or the admission committed without a connection.
    AwaitPubrel,
    /// Its release `op` was submitted and has no terminal result.
    ReleasePending { op: usize },
    /// Its release `op` was refused as fenced: the release is kept for a
    /// new preparation.
    ReleaseFenced { op: usize },
}

/// One exchange of the producer, under one Packet Identifier.
#[derive(Clone, Debug)]
pub struct Exchange {
    pub exchange: ExchangeId,
    /// Every connection that carried a PUBLISH of the exchange.
    pub publish_conns: Vec<ConnectionGeneration>,
    /// The ingress order of its first PUBLISH on each such connection.
    pub places: Vec<(ConnectionGeneration, u64)>,
    /// The connection of its latest PUBLISH.
    pub last_publish: ConnectionGeneration,
    pub admission: usize,
    pub releases: Vec<usize>,
    pub belief: Belief,
}

/// What the checker knows.
#[derive(Clone, Debug, Default)]
pub struct Shadow {
    /// The current connection of the producer, if one is.
    pub conn: Option<ConnectionGeneration>,
    /// Connections the producer used so far.
    pub connections: u64,
    pub ops: Vec<Op>,
    /// The exchange each Packet Identifier holds.
    pub slots: BTreeMap<u16, Exchange>,
    /// The order in which operations reached a terminal result.
    pub ended: Vec<usize>,
    /// Under a store that answers every `Persist` when it accepts it, the
    /// operation whose answer the store owes before any other input.
    pub owed_answer: Option<usize>,
    /// The store answers every `Persist` when it accepts it.
    pub answered_on_accept: bool,
}

/// The packet identifier of an inbound frame of the producer, and the frame.
fn producer_frame(effect: &Effect) -> Option<(u16, &OutboundFrame)> {
    match effect {
        Effect::EmitFrame {
            connection, frame, ..
        } if connection.session == PRODUCER => match frame {
            OutboundFrame::Pubrec { packet_id, .. }
            | OutboundFrame::Pubcomp { packet_id, .. }
            | OutboundFrame::Puback { packet_id, .. } => Some((packet_id.get(), frame)),
            _ => None,
        },
        _ => None,
    }
}

/// The exchange a recipe of the producer's inbound QoS 2 work names.
pub fn recipe_target(recipe: &Recipe) -> Option<(OpKind, u16, ExchangeId, CommitFacts)> {
    match recipe {
        Recipe::AdmitPublication(admit) if admit.source.session == PRODUCER => Some((
            OpKind::Admit,
            admit.source.packet_id.get(),
            admit.source.exchange,
            CommitFacts::PublicationAdmitted {
                publication: admit.publication,
                exchange: admit.source.exchange,
            },
        )),
        Recipe::ReleaseInbound(release) if release.source_session == PRODUCER => Some((
            OpKind::Release,
            release.packet_id.get(),
            release.exchange,
            CommitFacts::InboundReleased {
                exchange: release.exchange,
            },
        )),
        _ => None,
    }
}

impl Shadow {
    /// The operation the slot of `pid` waits for, if it waits for one.
    pub fn waiting(&self, pid: u16) -> Option<usize> {
        match self.slots.get(&pid)?.belief {
            Belief::AdmissionPending { op } | Belief::ReleasePending { op } => Some(op),
            Belief::ReleaseFenced { .. } | Belief::AnswerHeld { .. } | Belief::AwaitPubrel => None,
        }
    }

    /// The operation an `OperationId` names, if the shadow knows it.
    pub fn op_of(&self, operation: OperationId) -> Option<usize> {
        self.ops.iter().position(|op| op.operation == operation)
    }

    /// Learns what one applied step of the owner did, from its input and
    /// the effects it emitted.
    pub fn observe(&mut self, input: &Input, effects: &[(EffectId, Effect)]) {
        let mut touched: Option<usize> = None;
        let mut closed: Option<ConnectionGeneration> = None;
        let mut answered: Vec<(u16, bool)> = Vec::new();
        // The result this step answered, if it is one of an exchange.
        let result = match input {
            Input::StoreResult {
                effect,
                operation,
                reply,
            } => self.op_of(*operation).map(|op| (op, *effect, reply)),
            _ => None,
        };
        if let Some((op, effect, _)) = result
            && self.owed_answer == Some(op)
            && self.ops[op].persist == effect
        {
            self.owed_answer = None;
        }
        for (id, effect) in effects {
            match effect {
                Effect::Persist { command } => {
                    let Some((kind, pid, exchange, facts)) = recipe_target(command.recipe.get())
                    else {
                        continue;
                    };
                    let op = self.ops.len();
                    self.ops.push(Op {
                        kind,
                        pid,
                        exchange,
                        operation: command.recipe.get().operation(),
                        persist: *id,
                        resolutions: Vec::new(),
                        facts,
                        deadline: None,
                        terminal: None,
                        indeterminate: false,
                    });
                    touched = Some(op);
                    if self.answered_on_accept {
                        self.owed_answer = Some(op);
                    }
                    match kind {
                        OpKind::Admit => {
                            let (conn, order) = match input {
                                Input::Packet {
                                    connection,
                                    ingress_order,
                                    ..
                                } => (*connection, *ingress_order),
                                _ => (ConnectionGeneration::new(0), 0),
                            };
                            self.slots.insert(
                                pid,
                                Exchange {
                                    exchange,
                                    publish_conns: vec![conn],
                                    places: vec![(conn, order)],
                                    last_publish: conn,
                                    admission: op,
                                    releases: Vec::new(),
                                    belief: Belief::AdmissionPending { op },
                                },
                            );
                        }
                        OpKind::Release => {
                            if let Some(slot) = self.slots.get_mut(&pid) {
                                slot.releases.push(op);
                                slot.belief = Belief::ReleasePending { op };
                            }
                        }
                    }
                }
                Effect::ResolveAndFence { operation } => {
                    if let Some(op) = self.op_of(*operation) {
                        self.ops[op].resolutions.push(*id);
                        touched = Some(op);
                    }
                }
                Effect::ArmDeadline { token, .. } => {
                    let owner = touched.or(result.map(|(op, _, _)| op));
                    if let Some(op) = owner {
                        self.ops[op].deadline = Some(*token);
                    }
                }
                Effect::CloseConnection { connection, .. } => {
                    if self.conn == Some(*connection) {
                        self.conn = None;
                        closed = Some(*connection);
                    }
                }
                Effect::EmitFrame {
                    connection, frame, ..
                } if connection.session == PRODUCER => {
                    if let OutboundFrame::Connack { .. } = frame {
                        if let Some(previous) = self.conn {
                            closed = Some(previous);
                        }
                        self.conn = Some(connection.generation);
                        self.connections += 1;
                    } else if let Some((pid, frame)) = producer_frame(effect) {
                        let success = matches!(
                            frame,
                            OutboundFrame::Pubrec {
                                reason: AckReason::Success,
                                ..
                            }
                        );
                        match frame {
                            OutboundFrame::Pubrec { .. } => answered.push((pid, success)),
                            OutboundFrame::Pubcomp { .. } => answered.push((pid, false)),
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        // The input, judged by what it reported and what was emitted.
        match input {
            Input::ConnectionClosed { connection } if self.conn == Some(*connection) => {
                self.conn = None;
                closed = Some(*connection);
            }
            Input::Packet {
                connection,
                ingress_order,
                packet:
                    InboundPacket::Publish {
                        packet_id: Some(packet_id),
                        ..
                    },
            } if Some(*connection) == self.conn => {
                let pid = packet_id.get();
                let created = touched.is_some_and(|op| self.ops[op].kind == OpKind::Admit);
                if let Some(slot) = self.slots.get_mut(&pid)
                    && !created
                {
                    slot.last_publish = *connection;
                    if !slot.publish_conns.contains(connection) {
                        slot.publish_conns.push(*connection);
                        slot.places.push((*connection, *ingress_order));
                    }
                    let resent = answered.iter().any(|(p, _)| *p == pid);
                    if slot.belief == Belief::AwaitPubrel && !resent && self.conn.is_some() {
                        slot.belief = Belief::AnswerHeld {
                            resent: true,
                            refusal: false,
                        };
                    }
                }
            }
            _ => {}
        }
        if let Some((op, effect, StoreReply::Outcome(outcome))) = result {
            self.observe_result(op, effect, outcome, &answered);
        }
        for (pid, success) in answered {
            let ends = match self.slots.get_mut(&pid) {
                Some(slot) if success => {
                    slot.belief = Belief::AwaitPubrel;
                    false
                }
                Some(_) => true,
                None => false,
            };
            if ends {
                self.slots.remove(&pid);
            }
        }
        if let Some(closed) = closed {
            self.connection_ended(closed);
        }
    }

    /// The answers waiting for the connection that carried the latest
    /// PUBLISH of their exchange can no longer leave.
    fn connection_ended(&mut self, closed: ConnectionGeneration) {
        let mut ended = Vec::new();
        for (pid, slot) in &mut self.slots {
            if let Belief::AnswerHeld { refusal, .. } = slot.belief
                && slot.last_publish == closed
            {
                if refusal {
                    ended.push(*pid);
                } else {
                    slot.belief = Belief::AwaitPubrel;
                }
            }
        }
        for pid in ended {
            self.slots.remove(&pid);
        }
    }

    fn observe_result(
        &mut self,
        op: usize,
        effect: EffectId,
        outcome: &StoreOutcome,
        answered: &[(u16, bool)],
    ) {
        let pid = self.ops[op].pid;
        if self.waiting(pid) != Some(op) || !self.names(op, effect) {
            return;
        }
        let connected = self.conn.is_some();
        let frame_left = answered.iter().any(|(p, _)| *p == pid);
        let kind = self.ops[op].kind;
        match outcome {
            StoreOutcome::Committed(facts) if *facts == self.ops[op].facts => {
                self.end(op, Terminal::Committed);
                let Some(slot) = self.slots.get_mut(&pid) else {
                    return;
                };
                match kind {
                    OpKind::Admit if frame_left || !connected => slot.belief = Belief::AwaitPubrel,
                    OpKind::Admit => {
                        slot.belief = Belief::AnswerHeld {
                            resent: false,
                            refusal: false,
                        };
                    }
                    OpKind::Release => {
                        self.slots.remove(&pid);
                    }
                }
            }
            StoreOutcome::RejectedCertain(reason) => {
                self.end(op, Terminal::Rejected);
                match kind {
                    OpKind::Admit if frame_left || !connected => {
                        self.slots.remove(&pid);
                    }
                    OpKind::Admit => {
                        if let Some(slot) = self.slots.get_mut(&pid) {
                            slot.belief = Belief::AnswerHeld {
                                resent: false,
                                refusal: true,
                            };
                        }
                    }
                    OpKind::Release => {
                        if matches!(
                            reason,
                            mqttiumd_core::contract::outcome::RejectReason::Fenced
                        ) && let Some(slot) = self.slots.get_mut(&pid)
                        {
                            slot.belief = Belief::ReleaseFenced { op };
                        }
                    }
                }
            }
            StoreOutcome::PendingOrUnknown => self.ops[op].indeterminate = true,
            StoreOutcome::Committed(_) | StoreOutcome::RetiredOutcomeUnavailable => {}
        }
    }

    fn end(&mut self, op: usize, terminal: Terminal) {
        self.ops[op].terminal = Some(terminal);
        self.ended.push(op);
    }

    /// Whether `effect` is one the owner retains as an answer of `op`: its
    /// `Persist`, or one of the resolutions the documented retention
    /// keeps (the latest `RECENT_RESOLUTIONS`, and the latest
    /// `LANDMARK_RESOLUTIONS` of those whose rank is a power of two).
    pub fn names(&self, op: usize, effect: EffectId) -> bool {
        let record = &self.ops[op];
        if record.persist == effect {
            return true;
        }
        let Some(position) = record.resolutions.iter().position(|e| *e == effect) else {
            return false;
        };
        let count = record.resolutions.len();
        let rank = position + 1;
        let recent = rank + mqttiumd_core::owner::RECENT_RESOLUTIONS > count;
        let landmarks: Vec<usize> = (1..=count).filter(|r| r.is_power_of_two()).collect();
        let kept = landmarks
            .iter()
            .rev()
            .take(mqttiumd_core::owner::LANDMARK_RESOLUTIONS)
            .any(|r| *r == rank);
        recent || kept
    }
}

/// The packet identifier the registry addresses.
pub fn pid(raw: u16) -> InboundPacketId {
    InboundPacketId::new(raw).expect("non-zero")
}
