//! The shadow model: what the checker knows of the inbound QoS 2 exchanges
//! of the producer session from the inputs it supplied and the effects the
//! owner emitted, and nothing else. It never asks the owner what it decided.

use std::collections::{BTreeMap, VecDeque};

use mqttiumd_core::contract::command::Recipe;
use mqttiumd_core::contract::effects::{Effect, Input};
use mqttiumd_core::contract::ids::{
    ConnectionGeneration, ContinuationId, DeadlineToken, EffectId, ExchangeId, InboundPacketId,
    OperationId, SessionId,
};
use mqttiumd_core::contract::outcome::{CommitFacts, StoreOutcome, StoreReply};
use mqttiumd_core::contract::packet::{AckReason, InboundPacket, OutboundFrame, SharedBytes};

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
    /// Its PUBREC left, or the admission committed with no connection to send
    /// it on (`Shadow::carried`).
    AwaitPubrel,
    /// Its PUBREL was applied and no release command came of it: the
    /// release is requested and waits for the owner's wake (record 0074).
    ReleaseRequested,
    /// Its release `op` was submitted and has no terminal result.
    ReleasePending { op: usize },
    /// Its release `op` was refused as fenced: the release is kept for a
    /// new preparation.
    ReleaseFenced { op: usize },
}

/// The place an ended control request takes in `Shadow::retained`: no
/// operation of an exchange.
pub const CONTROL_RETAINED: usize = usize::MAX;

/// A SUBSCRIBE or UNSUBSCRIBE of the producer submitted to the store.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Control {
    pub operation: OperationId,
    /// The effect of its `Persist`.
    pub persist: EffectId,
    /// What a commit of it establishes: the next route revision.
    pub facts: CommitFacts,
}

/// One exchange of the producer, under one Packet Identifier.
#[derive(Clone, Debug)]
pub struct Exchange {
    pub exchange: ExchangeId,
    /// Every connection that carried a PUBLISH of the exchange.
    pub publish_conns: Vec<ConnectionGeneration>,
    /// The ingress order of its first PUBLISH on each such connection.
    pub places: Vec<(ConnectionGeneration, u64)>,
    /// The connection of its latest PUBLISH: the only one that PUBREC may
    /// leave on.
    pub last_publish: ConnectionGeneration,
    /// The connection of its latest PUBREL: the same for PUBCOMP.
    pub last_pubrel: Option<ConnectionGeneration>,
    /// The payload of the PUBLISH that created it: the one part of a message
    /// that changes in the alphabet.
    pub payload: SharedBytes,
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
    /// The operations of ended exchanges the owner still retains, the
    /// oldest first, at most `retained_operations` of them: when an
    /// exchange ends its admission then the operation that ended it, a
    /// fenced release when it is issued again, and an ended control request
    /// ([`CONTROL_RETAINED`]).
    pub retained: VecDeque<usize>,
    /// The bound of `retained` (`OwnerConfig::retained_operations`).
    pub retained_operations: usize,
    /// The Packet Identifiers at their index of the owner's slot table,
    /// whose freed places are reused last freed first and which is cleared
    /// when empty: when one step ends two exchanges, the order in which
    /// their operations are retained follows these indices.
    pub table: Vec<Option<u16>>,
    /// The freed indices of `table`, the last freed last.
    pub free: Vec<usize>,
    /// The exchanges the step being observed ends: the one its change
    /// ends, and the one whose held answer it releases.
    pub(super) ending: Vec<(u16, usize, bool)>,
    /// The release continuation the owner drew when the adapter asked for
    /// the wake of its deferred releases, until a step of it is applied
    /// (record 0074, machine `release_continuation`).
    pub continuation: Option<ContinuationId>,
    /// The slot index after the last requested release a continuation
    /// submitted: the next one serves the first requested release from
    /// there, in turn.
    pub release_cursor: usize,
    /// A lifecycle `Persist` of the producer was emitted and is not
    /// answered: every PUBLISH is held back (`publish_gate`).
    pub lifecycle_pending: bool,
    /// The control request of the producer whose store result is pending:
    /// every PUBLISH is held back while it is (`publish_gate`).
    pub control: Option<Control>,
    /// A control request of the producer committed: its subscription is a
    /// route.
    pub subscribed: bool,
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

/// The commit facts of a control request of the producer: the session's
/// subscriptions changed at the route revision after the one it read.
fn control_facts(recipe: &Recipe) -> Option<CommitFacts> {
    let update = match recipe {
        Recipe::UpdateSubscriptions(update) => update,
        Recipe::ReplaySubscriptions(replay) => &replay.update,
        Recipe::TimedReplaySubscriptions(timed) => &timed.replay.update,
        _ => return None,
    };
    (update.session == PRODUCER).then(|| CommitFacts::SubscriptionsChanged {
        session: update.session,
        route_revision: update
            .route_revision
            .checked_next()
            .expect("a route revision far from exhaustion"),
        replayed: 0,
        replayed_qos0: 0,
        replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
    })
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
            Belief::ReleaseFenced { .. }
            | Belief::AnswerHeld { .. }
            | Belief::AwaitPubrel
            | Belief::ReleaseRequested => None,
        }
    }

    /// The requested release a continuation step serves: the first in slot
    /// order from the slot after the last one served, else the first.
    pub fn requested_release(&self) -> Option<u16> {
        let requested: Vec<(usize, u16)> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.belief == Belief::ReleaseRequested)
            .filter_map(|(pid, _)| {
                self.table
                    .iter()
                    .position(|p| *p == Some(*pid))
                    .map(|index| (index, *pid))
            })
            .collect();
        requested
            .iter()
            .filter(|(index, _)| *index >= self.release_cursor)
            .min()
            .or_else(|| requested.iter().min())
            .map(|(_, pid)| *pid)
    }

    /// Whether the adapter asks for the wake: a release is requested and
    /// no continuation is outstanding (`Owner::release_wake_owed`).
    pub fn wake_owed(&self) -> bool {
        self.continuation.is_none()
            && self
                .slots
                .values()
                .any(|slot| slot.belief == Belief::ReleaseRequested)
    }

    /// Whether the owner still retains `op`: the operation its slot waits
    /// for or keeps refused, the consumed admission of a live exchange,
    /// or one of the operations of ended exchanges it retains.
    pub fn retains(&self, op: usize) -> bool {
        let record = &self.ops[op];
        let live = self.slots.get(&record.pid).is_some_and(|slot| {
            slot.exchange == record.exchange
                && match slot.belief {
                    Belief::AdmissionPending { op: waited } => waited == op,
                    Belief::ReleasePending { op: waited }
                    | Belief::ReleaseFenced { op: waited } => waited == op || slot.admission == op,
                    Belief::AnswerHeld { .. } | Belief::AwaitPubrel | Belief::ReleaseRequested => {
                        slot.admission == op
                    }
                }
        });
        live || self.retained.contains(&op)
    }

    /// The place of the exchange of `pid` on the current connection: the
    /// ingress order of the copy of its PUBLISH that placed it there.
    pub fn place(&self, pid: u16) -> Option<u64> {
        let conn = self.conn?;
        self.slots
            .get(&pid)?
            .places
            .iter()
            .find(|(origin, _)| *origin == conn)
            .map(|(_, order)| *order)
    }

    /// Whether the current connection carried the packet that the end of `op`
    /// answers: the latest PUBLISH of its exchange for an admission, the latest
    /// PUBREL for a release.
    pub fn carried(&self, op: usize) -> bool {
        let Op { pid, kind, .. } = self.ops[op];
        let packet = self.slots.get(&pid).and_then(|slot| match kind {
            OpKind::Admit => Some(slot.last_publish),
            OpKind::Release => slot.last_pubrel,
        });
        self.conn.is_some() && packet == self.conn
    }

    /// Whether the current connection carried a PUBLISH of the exchange of
    /// `pid`, or there is none (guard `connection`).
    pub fn published_here(&self, pid: u16) -> bool {
        self.slots.get(&pid).is_none_or(|slot| {
            self.conn
                .is_some_and(|conn| slot.publish_conns.contains(&conn))
        })
    }

    /// Whether a PUBLISH of `payload` on the current connection is another
    /// message under the identifier of an exchange that has not ended
    /// (record 0001, "An identifier used again").
    pub fn another_message(&self, pid: u16, payload: &[u8]) -> bool {
        self.slots.get(&pid).is_some_and(|slot| {
            let here = self.conn == Some(slot.last_publish)
                || (slot.last_pubrel.is_some() && slot.last_pubrel == self.conn);
            let ends = matches!(
                slot.belief,
                Belief::ReleaseRequested
                    | Belief::ReleasePending { .. }
                    | Belief::ReleaseFenced { .. }
            );
            !here && (ends || slot.payload.as_slice() != payload)
        })
    }

    /// Whether the exchange of `pid` has no answer yet: its admission
    /// pending or its own answer held.
    pub fn unanswered(&self, pid: u16) -> bool {
        self.slots.get(&pid).is_some_and(|slot| {
            matches!(
                slot.belief,
                Belief::AdmissionPending { .. } | Belief::AnswerHeld { .. }
            )
        })
    }

    /// Whether an answer at `order` on the current connection would
    /// overtake an exchange received before it there that has no answer
    /// yet (record 0050). `seen` replaces what the shadow says of one
    /// exchange: its place if it stays unanswered, `None` if the step
    /// answers it.
    pub fn preceded(&self, order: u64, seen: Option<(u16, Option<u64>)>) -> bool {
        if self.conn.is_none() {
            return false;
        }
        self.slots.keys().any(|pid| {
            let unanswered = match seen {
                Some((slot, place)) if slot == *pid => place,
                _ if self.unanswered(*pid) => self.place(*pid),
                _ => None,
            };
            unanswered.is_some_and(|earlier| earlier < order)
        })
    }

    /// The exchange whose held answer a step releases beside its change,
    /// if one is eligible: the oldest held answer of the session, when
    /// nothing precedes it any more (record 0050). `seen` is the
    /// exchange the step changes, with its place if it stays unanswered.
    pub fn held_release(&self, seen: Option<(u16, Option<u64>)>) -> Option<u16> {
        self.conn?;
        let place = |pid: u16| match seen {
            Some((slot, place)) if slot == pid => place,
            _ => self.place(pid),
        };
        let (order, oldest) = self
            .slots
            .iter()
            .filter(|(pid, _)| !seen.is_some_and(|(slot, place)| slot == **pid && place.is_none()))
            .filter(|(_, slot)| matches!(slot.belief, Belief::AnswerHeld { .. }))
            .map(|(pid, _)| (place(*pid), *pid))
            .min()?;
        if order.is_some_and(|order| self.preceded(order, seen)) {
            return None;
        }
        Some(oldest)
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
        // The terminal result of the pending control request ends it.
        if let (
            Some(control),
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(outcome),
            },
        ) = (self.control, input)
            && control.operation == *operation
            && control.persist == *effect
        {
            // The owner retains the ended request among the operations it
            // keeps, the oldest of them leaving.
            match outcome {
                StoreOutcome::Committed(_) => {
                    self.control = None;
                    self.subscribed = true;
                    self.retain(CONTROL_RETAINED);
                }
                StoreOutcome::RejectedCertain(_) => {
                    self.control = None;
                    self.retain(CONTROL_RETAINED);
                }
                StoreOutcome::PendingOrUnknown | StoreOutcome::RetiredOutcomeUnavailable => {}
            }
        }
        if let Some((op, effect, _)) = result
            && self.owed_answer == Some(op)
            && self.ops[op].persist == effect
        {
            self.owed_answer = None;
        }
        for (id, effect) in effects {
            match effect {
                Effect::Persist { command } => {
                    if matches!(command.recipe.get(), Recipe::SessionLifecycle(_)) {
                        self.lifecycle_pending = true;
                    }
                    if let Some(facts) = control_facts(command.recipe.get()) {
                        self.control = Some(Control {
                            operation: command.recipe.get().operation(),
                            persist: *id,
                            facts,
                        });
                        continue;
                    }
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
                            let Input::Packet {
                                connection: conn,
                                ingress_order: order,
                                packet: InboundPacket::Publish { payload, .. },
                            } = input
                            else {
                                panic!("an admission without its PUBLISH");
                            };
                            let (conn, order) = (*conn, *order);
                            match self.free.pop() {
                                Some(index) => self.table[index] = Some(pid),
                                None => self.table.push(Some(pid)),
                            }
                            self.slots.insert(
                                pid,
                                Exchange {
                                    exchange,
                                    publish_conns: vec![conn],
                                    places: vec![(conn, order)],
                                    last_publish: conn,
                                    last_pubrel: None,
                                    payload: payload.clone(),
                                    admission: op,
                                    releases: Vec::new(),
                                    belief: Belief::AdmissionPending { op },
                                },
                            );
                        }
                        OpKind::Release => {
                            let mut reissued = None;
                            if matches!(input, Input::Continue { .. })
                                && let Some(index) = self.table.iter().position(|p| *p == Some(pid))
                                && self
                                    .slots
                                    .get(&pid)
                                    .is_some_and(|slot| slot.belief == Belief::ReleaseRequested)
                            {
                                self.release_cursor = index + 1;
                            }
                            if let Some(slot) = self.slots.get_mut(&pid) {
                                if let Belief::ReleaseFenced { op: refused } = slot.belief {
                                    reissued = Some(refused);
                                }
                                slot.releases.push(op);
                                slot.belief = Belief::ReleasePending { op };
                            }
                            if let Some(refused) = reissued {
                                self.retain(refused);
                            }
                        }
                    }
                }
                Effect::Continue { continuation } if matches!(input, Input::MaintainReceipts) => {
                    self.continuation = Some(*continuation);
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
                            // It answers no exchange.
                            OutboundFrame::Pubcomp {
                                reason: AckReason::PacketIdentifierNotFound,
                                ..
                            } => {}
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
            // An applied step of the outstanding continuation consumes it.
            Input::Continue { continuation, .. } if self.continuation == Some(*continuation) => {
                self.continuation = None;
            }
            // A PUBREL served with no release command of its exchange is
            // consumed into a requested release (record 0074).
            Input::Packet {
                connection,
                packet: InboundPacket::Pubrel { packet_id },
                ..
            } => {
                let pid = packet_id.get();
                // A PUBREL that finds the admission pending is not of it.
                if let Some(slot) = self.slots.get_mut(&pid)
                    && !matches!(slot.belief, Belief::AdmissionPending { .. })
                {
                    slot.last_pubrel = Some(*connection);
                }
                let released = touched.is_some_and(|op| {
                    self.ops[op].kind == OpKind::Release && self.ops[op].pid == pid
                });
                if !released
                    && let Some(slot) = self.slots.get_mut(&pid)
                    && matches!(
                        slot.belief,
                        Belief::AwaitPubrel | Belief::AnswerHeld { resent: true, .. }
                    )
                {
                    slot.belief = Belief::ReleaseRequested;
                }
            }
            // The end of an exchange for another message, asked and not yet
            // submitted for want of room.
            Input::ReplaceExchange { packet_id, .. } => {
                let pid = packet_id.get();
                if !self.published_here(pid)
                    && let Some(slot) = self.slots.get_mut(&pid)
                    && slot.belief == Belief::AwaitPubrel
                {
                    slot.belief = Belief::ReleaseRequested;
                }
            }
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
                        // The held repetition takes the place of this copy.
                        slot.belief = Belief::AnswerHeld {
                            resent: true,
                            refusal: false,
                        };
                        slot.places.retain(|(origin, _)| origin != connection);
                        slot.places.push((*connection, *ingress_order));
                    }
                }
            }
            _ => {}
        }
        if let Some((op, effect, StoreReply::Outcome(outcome))) = result {
            self.observe_result(op, effect, outcome, &answered);
        }
        for (pid, success) in answered {
            if self.ending.iter().any(|(ended, ..)| *ended == pid) {
                continue;
            }
            let ends = match self.slots.get_mut(&pid) {
                Some(slot) if success => {
                    slot.belief = Belief::AwaitPubrel;
                    None
                }
                Some(slot) => Some(slot.admission),
                None => None,
            };
            if let Some(admission) = ends {
                self.ending.push((pid, admission, true));
            }
        }
        self.apply_ends();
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
            let admission = self.slots[&pid].admission;
            self.end_exchange(pid, admission);
        }
    }

    /// Ends the exchanges the observed step ended, in the owner's order: a
    /// released held answer that ends its exchange is applied after the
    /// change, unless the change ends an exchange whose slot comes before
    /// it in the slot table.
    fn apply_ends(&mut self) {
        let mut ending = std::mem::take(&mut self.ending);
        if let [(changed, _, false), (released, _, true)] = ending[..] {
            let index = |pid| self.table.iter().position(|p| *p == Some(pid));
            if index(released) >= index(changed) {
                ending.swap(0, 1);
            }
        }
        for (pid, finished, _) in ending {
            self.end_exchange(pid, finished);
        }
    }

    /// The exchange of `pid` ended with `finished`: its admission, then
    /// `finished`, stay visible to a late result while retained.
    fn end_exchange(&mut self, pid: u16, finished: usize) {
        let Some(slot) = self.slots.remove(&pid) else {
            return;
        };
        if let Some(index) = self.table.iter().position(|p| *p == Some(pid)) {
            self.table[index] = None;
            if self.table.iter().all(Option::is_none) {
                self.table.clear();
                self.free.clear();
            } else {
                self.free.push(index);
            }
        }
        if slot.admission != finished {
            self.retain(slot.admission);
        }
        self.retain(finished);
    }

    fn retain(&mut self, op: usize) {
        if self.retained.len() == self.retained_operations {
            self.retained.pop_front();
        }
        self.retained.push_back(op);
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
        let carried = self.carried(op);
        let frame_left = answered.iter().any(|(p, _)| *p == pid);
        let kind = self.ops[op].kind;
        match outcome {
            StoreOutcome::Committed(facts) if *facts == self.ops[op].facts => {
                self.end(op, Terminal::Committed);
                let Some(slot) = self.slots.get_mut(&pid) else {
                    return;
                };
                match kind {
                    OpKind::Admit if frame_left || !carried => slot.belief = Belief::AwaitPubrel,
                    OpKind::Admit => {
                        slot.belief = Belief::AnswerHeld {
                            resent: false,
                            refusal: false,
                        };
                    }
                    OpKind::Release => self.ending.push((pid, op, false)),
                }
            }
            StoreOutcome::RejectedCertain(reason) => {
                self.end(op, Terminal::Rejected);
                match kind {
                    OpKind::Admit if frame_left || !carried => self.ending.push((pid, op, false)),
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
