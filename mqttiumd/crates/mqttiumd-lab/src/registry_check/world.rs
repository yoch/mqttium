//! A small world around one real owner: one producer session whose
//! exchanges are checked, one filler session whose PINGREQs occupy the
//! effect box, and the inputs of the checker's alphabet.

use std::fmt;
use std::num::{NonZeroU32, NonZeroUsize};

use mqttiumd_core::contract::capacity::Resource;
use mqttiumd_core::contract::capacity::{BoundedVec, PayloadBytes, WorkUnits};
use mqttiumd_core::contract::command::StartupNonce;
use mqttiumd_core::contract::effects::{
    Effect, EffectOffer, EffectSink, Input, OwnedEffect, OwnerAuthority, RecoveredFact,
    SubmitDecision, SubmitResult,
};
use mqttiumd_core::contract::ids::{
    AccountId, ConnectionGeneration, EffectId, ExchangeGeneration, ExchangeId, LogicalDuration,
    LogicalOwnerId, LogicalTime, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_core::contract::outcome::{
    CommitFacts, EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, RejectReason,
    StoreOutcome, StoreReply,
};
use mqttiumd_core::contract::packet::{InboundPacket, Qos, SharedBytes};
use mqttiumd_core::contract::step::{StepOutcome, TurnGrant};
use mqttiumd_core::filter_hash::FilterKey;
use mqttiumd_core::owner::{Owner, OwnerConfig};

use super::shadow::{OpKind, PRODUCER, Shadow, pid};

const INCARNATION: u64 = 1;
const EPOCH: u64 = 2;
/// The connection of the filler session.
const FILLER_CONN: u64 = 90;
/// The first connection of the producer; each reconnection takes the next.
const FIRST_CONN: u64 = 11;
/// The Packet Identifier of the producer's control request: it collides
/// with no exchange of the alphabet.
pub const CONTROL_PID: u16 = 40;
/// The filter it subscribes: no PUBLISH of the alphabet matches it.
pub const CONTROL_FILTER: &[u8] = b"p1/other";
/// The largest payload the recovered limits admit.
pub const MAX_PAYLOAD: u64 = 8;
/// The bytes of the owner's account (`OwnerConfig::payload_bytes`): a PUBLISH
/// counts its topic and its payload there.
pub const ACCOUNT_BYTES: u64 = 16 + 4 * TOPIC.len() as u64;
/// The topic of a PUBLISH of the alphabet.
pub const TOPIC: &[u8] = b"p1/example";
/// The exchange table of the owner (`OwnerConfig::max_exchanges`).
pub const MAX_EXCHANGES: usize = 4;
/// The payload of a PUBLISH of the alphabet, and of an oversized one.
pub const PAYLOAD: &[u8] = b"pay";
pub const OVERSIZED: &[u8] = b"oversized";
/// The payload of another message under the same Packet Identifier.
pub const ANOTHER: &[u8] = b"new";
pub const GRANT: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(64),
};

/// The bounds and adapter promises one exploration runs under.
#[derive(Clone, Copy, Debug)]
pub struct Profile {
    pub name: &'static str,
    /// Slots of the effect box.
    pub box_slots: usize,
    pub session_qos2_exchanges: u32,
    pub retained_operations: u32,
    /// The store adapter answers every `Persist` when it accepts it
    /// (`Owner::set_persist_answered_on_accept`).
    pub answered_on_accept: bool,
    /// Receipt collection runs. Every stage 1 profile is an S0 profile:
    /// nothing is collected, no identity space is retired.
    pub receipts: bool,
}

/// The profiles of stage 1.
pub const PROFILES: [Profile; 3] = [
    Profile {
        name: "S0",
        box_slots: 6,
        session_qos2_exchanges: 2,
        retained_operations: 2,
        answered_on_accept: false,
        receipts: false,
    },
    Profile {
        name: "S0-one-exchange",
        box_slots: 6,
        session_qos2_exchanges: 1,
        retained_operations: 2,
        answered_on_accept: false,
        receipts: false,
    },
    Profile {
        name: "S0-answered-on-accept",
        box_slots: 6,
        session_qos2_exchanges: 2,
        retained_operations: 2,
        answered_on_accept: true,
        receipts: false,
    },
];

/// Which effect a result names.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum EffectChoice {
    /// The `Persist` of the operation.
    Persist,
    /// Its latest `ResolveAndFence`.
    Latest,
    /// The `Persist` of another operation.
    Foreign,
}

/// What a result reports.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum OutcomeChoice {
    Committed,
    /// Committed, with facts that are not those of the recipe.
    CommittedOtherFacts,
    /// RejectedCertain(CapacityExceeded): the refusal of an admission.
    RejectedCapacity,
    RejectedFenced,
    RejectedPrecondition,
    Unknown,
    Retired,
}

/// One input of the checker's alphabet. Operations and deadlines are named
/// by what the shadow knows, so a trace replays from a fresh owner.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Action {
    /// A QoS 2 PUBLISH of the producer on its current connection; `big`
    /// carries a payload larger than the recovered limit.
    Publish {
        pid: u16,
        big: bool,
    },
    /// The same PUBLISH with another payload: another message.
    PublishAnother {
        pid: u16,
    },
    /// The adapter asks for the end of the exchange for another message
    /// (`Input::ReplaceExchange`).
    Replace {
        pid: u16,
    },
    /// The same with the effect box full.
    ReplaceShort {
        pid: u16,
    },
    Pubrel {
        pid: u16,
    },
    /// A PUBREL stepped with the effect box full: the history that reaches
    /// a requested release (record 0074).
    PubrelShort {
        pid: u16,
    },
    /// A SUBSCRIBE of the producer on its current connection; its store
    /// result is held until [`Action::ControlResult`] (record 0074: a
    /// pending control result holds every PUBLISH back).
    Subscribe,
    /// The store commits the pending control request.
    ControlResult,
    /// The adapter asks for the wake of the deferred releases
    /// (`Input::MaintainReceipts`), as it does only while one is owed.
    Wake,
    /// The outstanding release continuation is stepped.
    Continue,
    Result {
        op: usize,
        effect: EffectChoice,
        outcome: OutcomeChoice,
    },
    /// The latest deadline armed for an operation fires.
    Deadline {
        op: usize,
    },
    /// The transport of the producer's connection closed.
    Close,
    /// The producer connects again, on a new connection.
    Reconnect,
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Publish { pid, big: false } => write!(f, "PUBLISH({pid})"),
            Self::Publish { pid, big: true } => write!(f, "PUBLISH({pid}, oversized)"),
            Self::PublishAnother { pid } => write!(f, "PUBLISH({pid}, another message)"),
            Self::Replace { pid } => write!(f, "ReplaceExchange({pid})"),
            Self::ReplaceShort { pid } => write!(f, "ReplaceExchange({pid}), the box full"),
            Self::Pubrel { pid } => write!(f, "PUBREL({pid})"),
            Self::PubrelShort { pid } => write!(f, "PUBREL({pid}), the box full"),
            Self::Subscribe => write!(f, "SUBSCRIBE({CONTROL_PID})"),
            Self::ControlResult => write!(f, "Result(SUBSCRIBE({CONTROL_PID}), Committed)"),
            Self::Wake => write!(f, "MaintainReceipts (release wake)"),
            Self::Continue => write!(f, "Continue(release continuation)"),
            Self::Result {
                op,
                effect,
                outcome,
            } => write!(f, "Result(op#{op}, {effect:?}, {outcome:?})"),
            Self::Deadline { op } => write!(f, "Deadline(op#{op})"),
            Self::Close => write!(f, "ConnectionClosed"),
            Self::Reconnect => write!(f, "CONNECT(resume)"),
        }
    }
}

/// Takes every effect.
struct Taking(Vec<(EffectId, Effect)>);

impl EffectSink for Taking {
    fn offer<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        offer.submit_with(|effect: OwnedEffect| {
            self.0.push(effect.into_parts());
            SubmitResult::Accepted
        })
    }
}

fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

fn bound(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("at least one")
}

fn authority() -> OwnerAuthority {
    let incarnation = StoreIncarnation::new(INCARNATION);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
    let command = opening
        .submit(RunEpoch::new(EPOCH - 1))
        .expect("nothing in flight");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened {
            incarnation,
            epoch: RunEpoch::new(EPOCH),
        }),
    };
    assert!(opening.observe(reply).is_ok(), "the reply of this attempt");
    let grant = opening.hand_over().expect("committed");
    OwnerAuthority::from_grant(grant, bound(1)).expect("small")
}

fn session_fact(session: u64, client_id: &[u8]) -> RecoveredFact {
    RecoveredFact::Session {
        session: SessionId::new(session),
        client_id: bytes(client_id),
        revision: Revision::new(session + 10),
        expiry: mqttiumd_core::contract::session::SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    }
}

fn connect(connection: u64, client_id: &[u8]) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet: InboundPacket::ConnectResume {
            client_id: bytes(client_id),
        },
    }
}

/// One step of the owner and what it published.
pub struct Stepped {
    pub outcome: StepOutcome,
    /// The effects the step put in the box, in order.
    pub effects: Vec<(EffectId, Effect)>,
}

/// An owner, its authority, and the checker's knowledge of it.
pub struct World {
    #[allow(dead_code)]
    authority: OwnerAuthority,
    pub owner: Owner,
    pub shadow: Shadow,
    pub profile: Profile,
    /// The ingress order of the next packet on the producer's connection.
    order: u64,
    filler_order: u64,
    /// The producer's connection whose settings the adapter reported: a
    /// control request needs them.
    settings: Option<ConnectionGeneration>,
}

impl World {
    /// The owner after recovery, with the filler and the producer
    /// connected and the box empty.
    pub fn new(profile: Profile) -> Self {
        let mut authority = authority();
        let outbox = authority
            .create_outbox(
                LogicalOwnerId::new(4),
                NonZeroUsize::new(profile.box_slots).expect("slots"),
                bound(2),
            )
            .expect("first box");
        let config = OwnerConfig {
            max_sessions: bound(3),
            max_routes: bound(2),
            max_exchanges: bound(MAX_EXCHANGES as u32),
            max_deliveries: bound(MAX_EXCHANGES as u32),
            session_qos2_exchanges: bound(profile.session_qos2_exchanges),
            account: AccountId::new(9),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(ACCOUNT_BYTES),
            resolution_delay: LogicalDuration::new(5),
            retained_operations: bound(profile.retained_operations),
            remembered_connections: bound(4),
            filter_key: FilterKey::new([7; 16]),
        };
        let mut owner = Owner::new(config, outbox).expect("large enough");
        owner.set_persist_answered_on_accept(profile.answered_on_accept);
        let facts = [
            RecoveredFact::Epoch {
                incarnation: StoreIncarnation::new(INCARNATION),
                epoch: RunEpoch::new(EPOCH),
            },
            RecoveredFact::Limits {
                max_targets_per_admission: 2,
                max_topic_bytes: 16,
                max_payload_bytes: PayloadBytes::new(MAX_PAYLOAD),
            },
            RecoveredFact::RouteTable {
                revision: Revision::new(3),
            },
            session_fact(PRODUCER.get(), b"producer"),
            session_fact(2, b"filler"),
        ];
        let mut world = Self {
            authority,
            owner,
            shadow: Shadow {
                answered_on_accept: profile.answered_on_accept,
                retained_operations: profile.retained_operations as usize,
                ..Shadow::default()
            },
            profile,
            order: 1,
            filler_order: 1,
            settings: None,
        };
        let page = Input::Recovery {
            facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
            last: true,
        };
        world.setup(page);
        world.setup(connect(FILLER_CONN, b"filler"));
        world.setup(connect(FIRST_CONN, b"producer"));
        world
    }

    fn setup(&mut self, input: Input) {
        let stepped = self.step(input);
        assert!(
            matches!(stepped.outcome, StepOutcome::Applied { .. }),
            "setup: {:?}",
            stepped.outcome
        );
        self.drain();
    }

    /// Steps `input`, lets the shadow learn from an applied step, and
    /// returns what the step published. The box is not drained.
    pub fn step(&mut self, input: Input) -> Stepped {
        let before = self.owner.outbox().len();
        let probe = self.copy_input(&input);
        let outcome = self.owner.step(input, GRANT);
        let effects: Vec<(EffectId, Effect)> = self
            .owner
            .outbox()
            .pending()
            .skip(before)
            .map(|owned| (owned.id(), owned.effect().clone()))
            .collect();
        if matches!(outcome, StepOutcome::Applied { .. })
            && let Some(input) = probe
        {
            self.shadow.observe(&input, &effects);
        }
        Stepped { outcome, effects }
    }

    /// Hands every effect in the box to an adapter that takes it.
    pub fn drain(&mut self) {
        let mut sink = Taking(Vec::new());
        let _ = self.owner.dispatch(&mut sink);
    }

    /// Fills the box with `count` PINGRESPs of the filler session.
    pub fn fill(&mut self, count: usize) {
        for _ in 0..count {
            let input = Input::Packet {
                connection: ConnectionGeneration::new(FILLER_CONN),
                ingress_order: self.filler_order,
                packet: InboundPacket::Pingreq,
            };
            self.filler_order += 1;
            let outcome = self.owner.step(input, GRANT);
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "filler: {outcome:?}"
            );
        }
    }

    /// The producer's current connection.
    pub fn connection(&self) -> Option<ConnectionGeneration> {
        self.shadow.conn
    }

    /// Builds the input of `action` against the current knowledge; `None`
    /// when the action does not apply.
    pub fn input(&self, action: &Action) -> Option<Input> {
        let shadow = &self.shadow;
        match *action {
            Action::Publish { pid: raw, .. } | Action::PublishAnother { pid: raw } => {
                let payload = payload_of(action);
                Some(Input::Packet {
                    connection: shadow.conn?,
                    ingress_order: self.order,
                    packet: InboundPacket::Publish {
                        expiry: None,
                        properties: None,
                        topic: bytes(TOPIC),
                        qos: Qos::ExactlyOnce,
                        retain: false,
                        dup: false,
                        packet_id: Some(pid(raw)),
                        payload: bytes(payload),
                    },
                })
            }
            Action::Replace { pid: raw } | Action::ReplaceShort { pid: raw } => {
                Some(Input::ReplaceExchange {
                    connection: shadow.conn?,
                    packet_id: pid(raw),
                })
            }
            Action::Pubrel { pid: raw } | Action::PubrelShort { pid: raw } => Some(Input::Packet {
                connection: shadow.conn?,
                ingress_order: self.order,
                packet: InboundPacket::Pubrel {
                    packet_id: pid(raw),
                },
            }),
            Action::Result {
                op,
                effect,
                outcome,
            } => {
                let record = shadow.ops.get(op)?;
                let effect = match effect {
                    EffectChoice::Persist => record.persist,
                    EffectChoice::Latest => *record.resolutions.last()?,
                    EffectChoice::Foreign => {
                        shadow
                            .ops
                            .iter()
                            .enumerate()
                            .rev()
                            .find(|(other, _)| *other != op)?
                            .1
                            .persist
                    }
                };
                let other_facts = match record.kind {
                    OpKind::Admit => CommitFacts::InboundReleased {
                        exchange: record.exchange,
                    },
                    OpKind::Release => CommitFacts::InboundReleased {
                        exchange: ExchangeId {
                            session: record.exchange.session,
                            generation: ExchangeGeneration::new(
                                record.exchange.generation.get() ^ (1 << 20),
                            ),
                        },
                    },
                };
                let outcome = match outcome {
                    OutcomeChoice::Committed => StoreOutcome::Committed(record.facts),
                    OutcomeChoice::CommittedOtherFacts => StoreOutcome::Committed(other_facts),
                    OutcomeChoice::RejectedCapacity => StoreOutcome::RejectedCertain(
                        RejectReason::CapacityExceeded(Resource::PayloadBytes),
                    ),
                    OutcomeChoice::RejectedFenced => {
                        StoreOutcome::RejectedCertain(RejectReason::Fenced)
                    }
                    OutcomeChoice::RejectedPrecondition => {
                        StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed)
                    }
                    OutcomeChoice::Unknown => StoreOutcome::PendingOrUnknown,
                    OutcomeChoice::Retired => StoreOutcome::RetiredOutcomeUnavailable,
                };
                Some(Input::StoreResult {
                    effect,
                    operation: record.operation,
                    reply: StoreReply::Outcome(outcome),
                })
            }
            Action::Subscribe => {
                use mqttiumd_core::contract::pubsub::{
                    FilterList, SubscriptionFilter, SubscriptionOptions,
                };
                let filters = [SubscriptionFilter {
                    filter: bytes(CONTROL_FILTER),
                    qos: Qos::AtMostOnce,
                    options: SubscriptionOptions::DEFAULT,
                    identifier: None,
                }];
                Some(Input::Packet {
                    connection: shadow.conn?,
                    ingress_order: self.order,
                    packet: InboundPacket::Subscribe {
                        packet_id: pid(CONTROL_PID),
                        filters: FilterList::copy_from(&filters).expect("one"),
                        denied: 0,
                    },
                })
            }
            Action::ControlResult => {
                let control = shadow.control?;
                Some(Input::StoreResult {
                    effect: control.persist,
                    operation: control.operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(control.facts)),
                })
            }
            Action::Wake => Some(Input::MaintainReceipts),
            Action::Continue => Some(Input::Continue {
                continuation: shadow.continuation?,
                budget: WorkUnits::new(65536),
            }),
            Action::Deadline { op } => Some(Input::Deadline {
                token: shadow.ops.get(op)?.deadline?,
                now: LogicalTime::new(100),
            }),
            Action::Close => Some(Input::ConnectionClosed {
                connection: shadow.conn?,
            }),
            Action::Reconnect => Some(connect(FIRST_CONN + shadow.connections, b"producer")),
        }
    }

    /// Applies `action`; the ingress order moves on for a packet.
    pub fn act(&mut self, action: &Action) -> Option<Stepped> {
        let input = self.input(action)?;
        if let Action::PubrelShort { .. } | Action::ReplaceShort { .. } = action {
            let free = self.owner.outbox().free_slots();
            self.fill(free);
        }
        if let (Action::Subscribe, Some(connection)) = (action, self.shadow.conn)
            && self.settings != Some(connection)
        {
            let outcome = self.owner.step(
                Input::ConnectionSettings {
                    connection,
                    receive_maximum: 8,
                    maximum_packet_size: 65536,
                },
                GRANT,
            );
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "settings: {outcome:?}"
            );
            self.settings = Some(connection);
        }
        match action {
            Action::Publish { .. }
            | Action::PublishAnother { .. }
            | Action::Pubrel { .. }
            | Action::PubrelShort { .. }
            | Action::Subscribe => {
                self.order += 1;
            }
            Action::Reconnect => self.order = 1,
            _ => {}
        }
        Some(self.step(input))
    }

    /// The same input again, rebuilt: an `Input` is never copied.
    pub fn copy_input(&self, input: &Input) -> Option<Input> {
        Some(match input {
            Input::Packet {
                connection,
                ingress_order,
                packet,
            } => Input::Packet {
                connection: *connection,
                ingress_order: *ingress_order,
                packet: match packet {
                    InboundPacket::Publish {
                        expiry,
                        properties,
                        topic,
                        qos,
                        retain,
                        dup,
                        packet_id,
                        payload,
                    } => InboundPacket::Publish {
                        expiry: *expiry,
                        properties: properties.clone(),
                        topic: topic.clone(),
                        qos: *qos,
                        retain: *retain,
                        dup: *dup,
                        packet_id: *packet_id,
                        payload: payload.clone(),
                    },
                    InboundPacket::Pubrel { packet_id } => InboundPacket::Pubrel {
                        packet_id: *packet_id,
                    },
                    InboundPacket::ConnectResume { client_id } => InboundPacket::ConnectResume {
                        client_id: client_id.clone(),
                    },
                    InboundPacket::Pingreq => InboundPacket::Pingreq,
                    InboundPacket::Subscribe { .. } => packet.clone(),
                    _ => return None,
                },
            },
            Input::StoreResult {
                effect,
                operation,
                reply,
            } => Input::StoreResult {
                effect: *effect,
                operation: *operation,
                reply: *reply,
            },
            Input::Deadline { token, now } => Input::Deadline {
                token: *token,
                now: *now,
            },
            Input::ConnectionClosed { connection } => Input::ConnectionClosed {
                connection: *connection,
            },
            Input::ReplaceExchange {
                connection,
                packet_id,
            } => Input::ReplaceExchange {
                connection: *connection,
                packet_id: *packet_id,
            },
            Input::MaintainReceipts => Input::MaintainReceipts,
            Input::Continue {
                continuation,
                budget,
            } => Input::Continue {
                continuation: *continuation,
                budget: *budget,
            },
            Input::Recovery { .. } => return None,
            _ => return None,
        })
    }
}

/// The payload of the PUBLISH of `action`.
pub fn payload_of(action: &Action) -> &'static [u8] {
    match action {
        Action::Publish { big: true, .. } => OVERSIZED,
        Action::PublishAnother { .. } => ANOTHER,
        _ => PAYLOAD,
    }
}

/// The name the catalogue gives an effect, or the variant name of one it
/// does not list.
pub fn kind_name(effect: &Effect) -> &'static str {
    use mqttiumd_core::contract::packet::{AckReason, OutboundFrame};
    match effect {
        Effect::Persist { .. } => "Persist",
        Effect::ResolveAndFence { .. } => "ResolveAndFence",
        Effect::LoadWork { .. } => "LoadWork",
        Effect::CloseConnection { .. } => "CloseConnection",
        Effect::ArmDeadline { .. } => "ArmDeadline",
        Effect::Continue { .. } => "Continue",
        Effect::EmitFrame { frame, .. } => match frame {
            OutboundFrame::Connack { .. } => "EmitConnack",
            OutboundFrame::Pubrec {
                reason: AckReason::Success,
                ..
            } => "EmitPubrec",
            OutboundFrame::Pubrec { .. } => "EmitPubrecRefusal",
            OutboundFrame::Pubcomp {
                reason: AckReason::Success,
                ..
            } => "EmitPubcomp",
            OutboundFrame::Pubcomp {
                reason: AckReason::PacketIdentifierNotFound,
                ..
            } => "EmitPubcompNotFound",
            OutboundFrame::Pubcomp { .. } => "EmitPubcompRefusal",
            OutboundFrame::Puback { .. } => "EmitPuback",
            OutboundFrame::Pingresp => "EmitPingresp",
            _ => "EmitOtherFrame",
        },
        _ => "OtherEffect",
    }
}
