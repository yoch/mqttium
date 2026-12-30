/// Used by the tests only.
impl super::Answers {
    pub(super) fn persist_id(&self) -> EffectId {
        self.persist
    }
}

mod qos0_queue;

use super::*;
use crate::contract::command::{StartupNonce, Target};
use crate::contract::effects::{EffectSink, InboundPhase, OwnerAuthority, SubmitResult};
use crate::contract::ids::LogicalTime;
use crate::contract::outcome::{
    EpochOpened, EpochOpening, Knowledge, OpenedReplays, OpeningOutcome, OpeningReply, RejectReason,
};
use crate::contract::pubsub::LiveOrigin;
use crate::contract::step::PlanStamp;

mod retained_order;
mod reused_identifier;
mod session_ends;
pub(super) mod wire;

/// A refused plan, with the work its planning spent.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Refusal {
    #[allow(dead_code)]
    stop: Stop,
    #[allow(dead_code)]
    work_used: WorkUnits,
}

/// Test-only transition plan wrapper exercising ADR 0006 `PlanStamp` checks.
#[derive(Debug)]
struct Plan {
    stamp: PlanStamp,
    draft: Draft,
    change: Change,
}

impl Owner {
    fn plan(&self, input: &Input, grant: TurnGrant) -> Result<Plan, Refusal> {
        let work = self.cost(input);
        if let Some(missing) = work.checked_sub(grant.work_limit)
            && missing > WorkUnits::ZERO
        {
            return Err(Refusal {
                stop: Stop::Need(CapacityNeed {
                    resource: Resource::Work,
                    amount: missing.get(),
                    wake: WakeCondition::TurnGranted,
                }),
                work_used: WorkUnits::ZERO,
            });
        }
        let mut draft = Draft {
            epoch: self.epoch,
            owner: self.id,
            counters: self.counters,
            effects: alloc::boxed::Box::new(Effects::empty()),
            progress: Progress::Complete,
            closed: None,
            closed_continuation: None,
            receipt_issued: None,
            next_will: None,
            receipt_consumed: None,
            released: None,
            inline_outcome: None,
            non_inline_resolved: None,
            queue_resolved: None,
            queue_planned: None,
            page_refused: false,
            changes_awaited: false,
            message_held: false,
            qos0_queues: None,
            lines: None,
            turns: alloc::vec::Vec::new(),
        };
        let change = match if self.revision.checked_next().is_ok() {
            self.plan_change(input, &mut draft)
        } else {
            Err(Stop::Exhausted(Exhaustion::IdentityCounter))
        } {
            Ok(change) => change,
            Err(stop) => {
                return Err(Refusal {
                    stop,
                    work_used: work,
                });
            }
        };
        Ok(Plan {
            stamp: PlanStamp {
                owner: self.id,
                state_revision: self.revision,
            },
            draft,
            change,
        })
    }

    fn apply(
        &mut self,
        plan: Plan,
        input: Input,
        reservation: Option<EffectReservation>,
    ) -> Result<Progress, CoreFault> {
        plan.stamp.check(self.id, self.revision)?;
        let mut draft = plan.draft;
        let mut change = plan.change;
        let mut slot = Some(input);
        let revision = self
            .revision
            .checked_next()
            .map_err(|_| CoreFault::StalePlan)?;
        let progress = self.apply_draft(
            &mut draft,
            &mut change,
            revision,
            &mut slot,
            reservation,
            false,
        )?;
        if let Some(key) = reservation {
            for slot in &mut draft.effects.items[..draft.effects.count] {
                if let Some(effect) = slot.take() {
                    self.outbox
                        .publish(key, effect)
                        .map_err(|_| CoreFault::ReservationOverrun)?;
                }
            }
        }
        Ok(progress)
    }
}

const INCARNATION: u64 = 1;
const EPOCH: u64 = 2;
/// Slots and reservation entries of the box of a world.
const CAPACITY: usize = 8;
const ENTRIES: u32 = 2;
/// The connection of the producer.
const CONN: u64 = 10;
const PRODUCER: u64 = 1;
const GRANT: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(64),
};

/// Takes every effect.
struct Taking(Vec<OwnedEffect>);

impl EffectSink for Taking {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
        self.0.push(effect);
        SubmitResult::Accepted
    })
    }
}

/// A command the owner submitted, as the store adapter sees it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Flight {
    effect: EffectId,
    operation: OperationId,
    deadline: DeadlineToken,
    /// What its commit establishes.
    facts: CommitFacts,
}

struct World {
    authority: OwnerAuthority,
    owner: Owner,
    /// The commands submitted so far, in order.
    flights: Vec<Flight>,
    /// The outputs of its connections.
    wire: wire::Wire,
}

/// Everything a refusal must leave unchanged: the state, the identity
/// counters, the account and its leases, and the content of the box.
#[derive(PartialEq, Eq, Debug)]
pub(super) struct ReceiptSnapshot {
    pub(super) enabled: bool,
    pub(super) registered: bool,
    pub(super) acknowledged: crate::contract::receipts::ReceiptClosure,
    pub(super) entries: Vec<receipts::Entry>,
    pub(super) pending: Option<receipts::Flight>,
    pub(super) sweep: bool,
}

#[derive(PartialEq, Debug)]
struct Snapshot {
    revision: Revision,
    message_now: Option<MessageTime>,
    counters: Counters,
    recovery: Option<RecoveryOrder>,
    epoch_recovered: bool,
    limits: Option<RecoveredLimits>,
    route_revision: Option<Revision>,
    routes: Vec<Route>,
    sessions: Vec<Session>,
    slots: Vec<Slot>,
    outgoing_connections: Vec<pubsub::Connection>,
    outgoing_deliveries: Vec<pubsub::Delivery>,
    volatile: (Vec<pubsub::LaneMarks>, Vec<pubsub::Volatile>),
    retained_qos0: Vec<pubsub::RetainedFlight>,
    qos0_queues: Vec<(super::qos0_queue::Source, Vec<super::qos0_queue::Entry>)>,
    continuation: (Option<crate::contract::ids::ContinuationId>, bool),
    subscriptions: Vec<ControlSnapshot>,
    leases: (Credits, Vec<crate::leases::LeaseSlotView>),
    receipts: ReceiptSnapshot,
    release_continuation: (Option<ContinuationId>, bool),
    finished: Vec<Finished>,
    closed: Vec<ConnectionGeneration>,
    waiting: Vec<EffectId>,
    free_slots: usize,
    live_reservations: bool,
}

#[derive(PartialEq, Debug)]
struct ControlSnapshot {
    session: SessionId,
    connection: ConnectionKey,
    packet_id: InboundPacketId,
    packet: InboundPacket,
    results: crate::contract::pubsub::FilterResults,
    projected: Vec<Route>,
    in_flight: InFlight,
}

fn nonzero(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("at least one")
}

fn bound(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("at least one")
}

fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

fn packet_id(raw: u16) -> InboundPacketId {
    InboundPacketId::new(raw).expect("non-zero")
}

/// An authority for `owners` owners, of the same run epoch.
fn authority_of_owners(owners: u32) -> OwnerAuthority {
    let incarnation = StoreIncarnation::new(INCARNATION);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([2; 16]));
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
    OwnerAuthority::from_grant(grant, bound(owners)).expect("small")
}

/// An authority obtained the way the product obtains it: the opening
/// of the run epoch, committed and handed over.
fn authority(incarnation: u64, epoch: u64) -> OwnerAuthority {
    let incarnation = StoreIncarnation::new(incarnation);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([1; 16]));
    let command = opening
        .submit(RunEpoch::new(epoch - 1))
        .expect("nothing in flight");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened {
            incarnation,
            epoch: RunEpoch::new(epoch),
        }),
    };
    assert!(opening.observe(reply).is_ok(), "the reply of this attempt");
    let grant = opening.hand_over().expect("committed");
    OwnerAuthority::from_grant(grant, bound(2)).expect("small")
}

/// What the topic of the publications, `p1/example`, counts beside the payload.
const TOPIC_BYTES: u64 = 10;

fn config() -> OwnerConfig {
    OwnerConfig {
        max_sessions: bound(3),
        max_routes: bound(2),
        max_exchanges: bound(2),
        max_deliveries: bound(2),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(9),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(16 + 3 * TOPIC_BYTES),
        resolution_delay: LogicalDuration::new(5),
        retained_operations: bound(4),
        remembered_connections: bound(4),
        filter_key: FilterKey::new([7; 16]),
    }
}

fn session_fact(session: u64, client_id: &[u8]) -> RecoveredFact {
    RecoveredFact::Session {
        session: SessionId::new(session),
        client_id: bytes(client_id),
        revision: Revision::new(session + 10),
        expiry: crate::contract::session::SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    }
}

fn route_fact(topic: &[u8], target: u64) -> RecoveredFact {
    RecoveredFact::Route {
        options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        topic: bytes(topic),
        target: SessionId::new(target),
        target_revision: Revision::new(target + 10),
        max_qos: Qos::AtLeastOnce,
        identifier: None,
    }
}

fn epoch_fact(epoch: u64) -> RecoveredFact {
    RecoveredFact::Epoch {
        incarnation: StoreIncarnation::new(INCARNATION),
        epoch: RunEpoch::new(epoch),
    }
}

const LIMITS: RecoveredFact = RecoveredFact::Limits {
    max_targets_per_admission: 2,
    max_topic_bytes: 16,
    max_payload_bytes: PayloadBytes::new(8),
};

/// The fixture of P1-02: three persistent sessions, one topic routed
/// to two of them.
fn fixture(epoch: u64) -> Vec<RecoveredFact> {
    vec![
        epoch_fact(epoch),
        LIMITS,
        RecoveredFact::RouteTable {
            revision: Revision::new(3),
        },
        route_fact(b"p1/example", 2),
        route_fact(b"p1/example", 3),
        session_fact(PRODUCER, b"p1-producer"),
        session_fact(2, b"p1-b"),
        session_fact(3, b"p1-c"),
    ]
}

fn page(facts: &[RecoveredFact], last: bool) -> Input {
    Input::Recovery {
        facts: BoundedVec::from_slice(facts, facts.len()).expect("fits"),
        last,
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

fn publish_with(connection: u64, raw: u16, qos: Qos, payload: &[u8]) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/example"),
            qos,
            retain: false,
            dup: false,
            packet_id: Some(packet_id(raw)),
            payload: bytes(payload),
        },
    }
}

/// What tells the message of `publish_with` from another one.
fn says(payload: &[u8]) -> MessageDigest {
    MessageDigest::new(b"p1/example", payload, false, None)
}

fn publish(raw: u16) -> Input {
    publish_with(CONN, raw, Qos::ExactlyOnce, b"payload")
}

fn pubrel(raw: u16) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Pubrel {
            packet_id: packet_id(raw),
        },
    }
}

fn result(flight: &Flight, outcome: StoreOutcome) -> Input {
    Input::StoreResult {
        effect: flight.effect,
        operation: flight.operation,
        reply: StoreReply::Outcome(outcome),
    }
}

fn committed(flight: &Flight) -> Input {
    result(flight, StoreOutcome::Committed(flight.facts))
}

fn rejected(flight: &Flight) -> Input {
    let reason = RejectReason::CapacityExceeded(Resource::PayloadBytes);
    result(flight, StoreOutcome::RejectedCertain(reason))
}

fn unknown(flight: &Flight) -> Input {
    result(flight, StoreOutcome::PendingOrUnknown)
}

fn retired(flight: &Flight) -> Input {
    result(flight, StoreOutcome::RetiredOutcomeUnavailable)
}

fn deadline(token: DeadlineToken) -> Input {
    Input::Deadline {
        token,
        now: LogicalTime::new(100),
    }
}

/// The name the catalogue of the registry gives an effect.
fn kind(effect: &Effect) -> &'static str {
    match effect {
        Effect::CollectReceipts { .. } => "CollectReceipts",
        Effect::SessionChanged { .. } => "SessionChanged",
        Effect::SessionRefused { .. } => "SessionRefused",
        Effect::Persist { .. } => "Persist",
        Effect::ResolveAndFence { .. } => "ResolveAndFence",
        Effect::LoadWork { .. } => "LoadWork",
        Effect::LoadWills { .. } => "LoadWills",
        Effect::EmitPublish { .. } => "EmitPublish",
        Effect::EmitQos0 { .. } => "EmitQos0",
        Effect::AwaitOutput { .. } => "AwaitOutput",
        Effect::GiveLive { .. } => "GiveLive",
        Effect::Qos0Dropped { .. } => "Qos0Dropped",
        Effect::SessionQueueDropped { .. } => "SessionQueueDropped",
        Effect::DeliveryDiscarded { .. } => "DeliveryDiscarded",
        Effect::CloseConnection { .. } => "CloseConnection",
        Effect::ArmDeadline { .. } => "ArmDeadline",
        Effect::Continue { .. } => "Continue",
        Effect::EmitFrame { frame, .. } => match frame {
            OutboundFrame::Suback { .. } => "EmitSuback",
            OutboundFrame::Unsuback { .. } => "EmitUnsuback",
            OutboundFrame::Puback { .. } => "EmitPuback",
            OutboundFrame::Pingresp => "EmitPingresp",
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
            OutboundFrame::Pubrel { .. } => "EmitPubrel",
        },
    }
}

fn kinds(effects: &[(EffectId, Effect)]) -> Vec<&'static str> {
    effects.iter().map(|(_, effect)| kind(effect)).collect()
}

impl World {
    /// An owner that still recovers, with an empty box.
    fn cold(epoch: u64, capacity: usize) -> Self {
        Self::with(config(), epoch, capacity)
    }

    fn with(config: OwnerConfig, epoch: u64, capacity: usize) -> Self {
        let mut authority = authority(INCARNATION, epoch);
        let outbox = authority
            .create_outbox(LogicalOwnerId::new(4), nonzero(capacity), bound(ENTRIES))
            .expect("first box");
        let owner = Owner::new(config, outbox).expect("large enough");
        Self {
            authority,
            owner,
            flights: Vec::new(),
            wire: wire::Wire::default(),
        }
    }

    /// An owner that recovered the fixture.
    fn recovered() -> Self {
        let mut world = Self::cold(EPOCH, CAPACITY);
        world.applied(page(&fixture(EPOCH), true));
        world
    }

    /// The producer resumed its session on `CONN`.
    fn connected() -> Self {
        let mut world = Self::recovered();
        world.applied(connect(CONN, b"p1-producer"));
        assert_eq!(kinds(&world.drain()), ["EmitConnack"]);
        world
    }

    /// The exchange of Packet Identifier 7 waits for its admission.
    fn admission_pending() -> Self {
        let mut world = Self::connected();
        let _ = world.submit(publish(7));
        world
    }

    /// The admission of the exchange is known committed.
    fn await_pubrel() -> Self {
        let mut world = Self::admission_pending();
        world.applied(committed(&world.flights[0]));
        assert_eq!(kinds(&world.drain()), ["EmitPubrec"]);
        world
    }

    /// The release of the exchange was submitted.
    fn release_pending() -> Self {
        let mut world = Self::await_pubrel();
        let _ = world.submit(pubrel(7));
        world
    }

    /// The exchange of Packet Identifier 7 ran to its end.
    fn ended() -> Self {
        let mut world = Self::release_pending();
        world.applied(committed(&world.flights[1]));
        assert_eq!(kinds(&world.drain()), ["EmitPubcomp"]);
        world
    }

    /// The box of the owner.
    fn held(&self) -> &Outbox {
        &self.owner.outbox
    }

    /// The box of the owner, to squeeze it in a test.
    fn outbox(&mut self) -> &mut Outbox {
        &mut self.owner.outbox
    }

    fn step(&mut self, input: Input) -> StepOutcome {
        self.owner.step_checked(input, GRANT)
    }

    /// The end of the frame of a live message is for its output: the core
    /// learns of it when it looks (`drain`).
    fn ends(&mut self, input: Input) -> Option<Input> {
        let input = self.wire.ends(input);
        self.owner.live_freed(self.wire.freed());
        input
    }

    fn applied(&mut self, input: Input) {
        let Some(input) = self.ends(input) else {
            return;
        };
        let outcome = self.step(input);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
    }

    /// Applies `input` and says what it published.
    fn sent(&mut self, input: Input) -> Vec<&'static str> {
        self.applied(input);
        kinds(&self.drain())
    }

    /// Hands every waiting effect to an adapter that takes it. The outputs that
    /// a lane waits for answer it.
    fn drain(&mut self) -> Vec<(EffectId, Effect)> {
        let mut answers = self.wire.passed();
        let mut taken = Vec::new();
        loop {
            for answer in answers.drain(..) {
                self.applied(answer);
            }
            let mut sink = Taking(Vec::new());
            let _ = self.owner.dispatch(&mut sink);
            for (id, effect) in sink.0.into_iter().map(OwnedEffect::into_parts) {
                let (effect, answer) = self.wire.given(id, effect);
                taken.extend(effect.map(|effect| (id, effect)));
                answers.extend(answer);
            }
            if answers.is_empty() {
                return taken;
            }
        }
    }

    /// Applies an input that submits a command, and records the command.
    fn submit(&mut self, input: Input) -> Flight {
        let outcome = self.step(input);
        assert_eq!(
            outcome,
            StepOutcome::Applied {
                work_used: WorkUnits::new(1),
                progress: Progress::WaitingForEffects,
            }
        );
        self.submitted()
    }

    /// Records the command just submitted: `Persist`, then the deadline of
    /// its result.
    fn submitted(&mut self) -> Flight {
        let effects = self.drain();
        assert_eq!(kinds(&effects), ["Persist", "ArmDeadline"]);
        let (effect, Effect::Persist { command }) = &effects[0] else {
            panic!("a command")
        };
        let (_, Effect::ArmDeadline { token, after }) = &effects[1] else {
            panic!("a deadline")
        };
        assert_eq!(*after, LogicalDuration::new(5));
        let facts = match command.recipe.get() {
            Recipe::ExpiringPublication(_)
            | Recipe::PreparePubrel(_)
            | Recipe::ExpireDelivery(_)
            | Recipe::ChangeSubscriptions(_)
            | Recipe::UpdateSubscriptions(_)
            | Recipe::ConsumeDelivery(_)
            | Recipe::ClaimDelivery(_)
            | Recipe::FinishDelivery(_) => panic!("pubsub command needs its own facts"),
            Recipe::WideAdmit(_) | Recipe::WideRetainedQos0(_) | Recipe::WideWill(_) => {
                panic!("the owner does not produce this command")
            }
            Recipe::SessionLifecycle(_) | Recipe::WillPublication(_) => {
                panic!("lifecycle command needs its own facts")
            }
            Recipe::RetainedQos0(_) | Recipe::ReplayPage(_) => {
                panic!("retained command needs its own facts")
            }
            Recipe::AdmitPublication(_)
            | Recipe::RetainedPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_)
            | Recipe::WithClaims(_)
            | Recipe::WithIdentifiers(_)
            | Recipe::AnnotatedPublication(_) => {
                assert!(command.payload.is_some());
                let admit = command.recipe.get().admission().expect("an admission");
                CommitFacts::PublicationAdmitted {
                    publication: admit.publication,
                    exchange: admit.source.exchange,
                }
            }
            Recipe::ReleaseInbound(release) => {
                assert!(command.payload.is_none());
                CommitFacts::InboundReleased {
                    exchange: release.exchange,
                }
            }
        };
        let flight = Flight {
            effect: *effect,
            operation: command.recipe.operation(),
            deadline: *token,
            facts,
        };
        self.flights.push(flight);
        flight
    }

    /// The certain refusal the tests deliver for a command: `Fenced`
    /// for a release, which is prepared again, and a lack of capacity
    /// for an admission.
    fn refusal_of(&self, flight: &Flight) -> StoreOutcome {
        let reason = match flight.facts {
            CommitFacts::WillPublished { .. }
            | CommitFacts::DeliveryConsumed { .. }
            | CommitFacts::SubscriptionsChanged { .. }
            | CommitFacts::ReplayPageServed { .. }
            | CommitFacts::DeliveryPubrelReady { .. }
            | CommitFacts::DeliveryExpired { .. }
            | CommitFacts::DeliveryClaimed { .. }
            | CommitFacts::DeliveryFinished { .. } => RejectReason::PreconditionFailed,
            CommitFacts::SessionLifecycle(_)
            | CommitFacts::RetainedQos0Stored { .. }
            | CommitFacts::RetainedQos0Short { .. } => RejectReason::PreconditionFailed,
            CommitFacts::InboundReleased { .. } => RejectReason::Fenced,
            CommitFacts::PublicationAdmitted { .. } => {
                RejectReason::CapacityExceeded(Resource::PayloadBytes)
            }
        };
        StoreOutcome::RejectedCertain(reason)
    }

    fn phase(&self, raw: u16) -> Option<ExchangePhase> {
        self.owner
            .exchange(SessionId::new(PRODUCER), packet_id(raw))
            .map(|(_, phase)| phase)
    }

    fn in_flight(&self, raw: u16) -> InFlight {
        let index = self
            .owner
            .slot_of(SessionId::new(PRODUCER), packet_id(raw))
            .expect("an exchange");
        self.owner.slots[index]
            .in_flight()
            .expect("an operation in flight")
            .clone()
    }

    fn snapshot(&self) -> Snapshot {
        let owner = &self.owner;
        Snapshot {
            receipts: owner.receipts.snapshot(),
            release_continuation: (
                owner.release_continuation,
                owner.release_continuations_started,
            ),
            revision: owner.revision,
            message_now: owner.message_now,
            counters: owner.counters,
            recovery: owner.recovery.clone(),
            epoch_recovered: owner.epoch_recovered,
            limits: owner.limits,
            route_revision: owner.route_revision,
            routes: owner.routes.as_slice().to_vec(),
            sessions: owner.sessions.as_slice().to_vec(),
            slots: owner.slots.to_vec(),
            outgoing_connections: owner.pubsub.connections.as_slice().to_vec(),
            outgoing_deliveries: owner.pubsub.deliveries.to_vec(),
            volatile: owner.pubsub.volatile.to_vec(),
            retained_qos0: owner.pubsub.retained.flights().cloned().collect(),
            qos0_queues: owner.qos0_queues.to_vec(),
            continuation: (
                owner.pubsub.continuation,
                owner.pubsub.continuations_started,
            ),
            subscriptions: (owner.pubsub.changes.iter())
                .map(|c| ControlSnapshot {
                    session: c.session,
                    connection: c.connection,
                    packet_id: c.packet_id,
                    packet: c.packet.clone(),
                    results: c.results,
                    projected: owner
                        .project_routes(c.session, c.session_revision, c.changes.as_slice())
                        .map(|r| r.as_slice().to_vec())
                        .unwrap_or_default(),
                    in_flight: c.in_flight.clone(),
                })
                .collect(),
            leases: owner.slots.leases.snapshot(),
            finished: owner.finished.iter().cloned().collect(),
            closed: owner.closed.iter().copied().collect(),
            waiting: self.held().pending().map(OwnedEffect::id).collect(),
            free_slots: self.held().free_slots(),
            live_reservations: self.held().has_live_reservations(),
        }
    }
}

/// The reception of a transition at each boundary of capacity (P1-19,
/// MU-25): the work limit, the effect slots, the reservation table.
/// The same input comes back and nothing changed: state, identity
/// counters, account, reservations held, content of the box. `slots`
/// is what the transition publishes; one that publishes nothing meets
/// the work limit only.
fn handed_back(build: fn() -> World, input: &dyn Fn(&World) -> Input, slots: usize) {
    // The work limit.
    let mut world = build();
    let before = world.snapshot();
    let short = TurnGrant {
        work_limit: WorkUnits::ZERO,
    };
    let outcome = world.owner.step(input(&world), short);
    assert_eq!(
        outcome,
        StepOutcome::NeedCapacity {
            input: input(&world),
            need: CapacityNeed {
                resource: Resource::Work,
                amount: 1,
                wake: WakeCondition::TurnGranted,
            },
            work_used: WorkUnits::ZERO,
        }
    );
    assert_eq!(world.snapshot(), before);
    if slots == 0 {
        // Nothing to reserve: a full box does not refuse it.
        let mut world = build();
        let all = nonzero(world.outbox().free_slots());
        let _held = world.outbox().reserve(all).expect("free");
        world.applied(input(&world));
        return;
    }

    // The effect slots: one is missing. A twin world is squeezed the
    // same way and not stepped.
    let mut world = build();
    let mut twin = build();
    let hold = nonzero(world.outbox().free_slots() - (slots - 1));
    let held = world.outbox().reserve(hold).expect("free");
    let twin_held = twin.outbox().reserve(hold).expect("free");
    let before = world.snapshot();
    let outcome = world.step(input(&world));
    assert_eq!(
        outcome,
        StepOutcome::NeedCapacity {
            input: input(&world),
            need: CapacityNeed {
                resource: Resource::EffectSlots,
                amount: 1,
                wake: WakeCondition::EffectAcceptedOrResourceReleased,
            },
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(world.snapshot(), before);
    // No entry of the reservation table was taken and given back: the
    // next reservation is the one the twin gets.
    assert_eq!(world.outbox().release(held), Ok(hold.get()));
    assert_eq!(twin.outbox().release(twin_held), Ok(hold.get()));
    let next = world.outbox().reserve(nonzero(1)).expect("free");
    assert_eq!(Ok(next), twin.outbox().reserve(nonzero(1)));
    assert_eq!(world.outbox().release(next), Ok(1));
    // With room, the input that came back is applied.
    world.applied(input(&world));

    // The reservation table: every entry is held.
    let mut world = build();
    for _ in 0..ENTRIES {
        let _held = world.outbox().reserve(nonzero(1)).expect("free");
    }
    let before = world.snapshot();
    let outcome = world.step(input(&world));
    let StepOutcome::NeedCapacity {
        input: back,
        need,
        work_used,
    } = outcome
    else {
        panic!("{outcome:?}")
    };
    assert_eq!(back, input(&world));
    assert_eq!(need.resource, Resource::Reservations);
    assert_eq!(need.wake, WakeCondition::ResourceReleased);
    assert_eq!(work_used, WorkUnits::new(1));
    assert_eq!(world.snapshot(), before);
}

/// An input that is absorbed: applied, nothing published, and nothing
/// changed but the revision.
fn absorbed(world: &mut World, input: Input) {
    let mut before = world.snapshot();
    assert_eq!(
        world.step(input),
        StepOutcome::Applied {
            work_used: WorkUnits::new(1),
            progress: Progress::Complete,
        }
    );
    before.revision = before.revision.checked_next().expect("far from the end");
    assert_eq!(world.snapshot(), before);
}

impl Owner {
    /// Applies a plan with the box the owner holds, as `step` does.
    fn apply_held(
        &mut self,
        plan: Plan,
        input: Input,
        reservation: Option<EffectReservation>,
    ) -> Result<Progress, CoreFault> {
        self.apply(plan, input, reservation)
    }
}

// ----- Construction and the box of a step -----

// ADR 0006, amendment: the constructor refuses a box smaller than the
// largest reservation of a transition.
#[test]
fn the_constructor_refuses_a_box_smaller_than_the_largest_reservation() {
    let mut authority = authority(INCARNATION, EPOCH);
    let small = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            nonzero(MAX_TRANSITION_SLOTS - 1),
            bound(1),
        )
        .expect("first box");
    let serial = small.id().serial();
    let refused = Owner::new(config(), small).expect_err("too small");
    assert_eq!(
        refused.reason,
        OwnerRefusal::BoxTooSmall {
            capacity: 1,
            needed: 2,
        }
    );
    // The box comes back, and it can still be retired.
    assert_eq!(refused.outbox.id().serial(), serial);
    assert_eq!(authority.retire(refused.outbox).map_err(|_| ()), Ok(()));
    let exact = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            nonzero(MAX_TRANSITION_SLOTS),
            bound(1),
        )
        .expect("a box for the same owner, once the first is retired");
    let owner = Owner::new(config(), exact).expect("large enough");
    assert_eq!(owner.id(), LogicalOwnerId::new(4));
    assert!(owner.is_recovering());
}

// The largest reservation is really made: an admission publishes that
// many effects into a box of exactly that size.
#[test]
fn a_box_of_the_largest_reservation_holds_every_transition() {
    let mut world = World::cold(EPOCH, MAX_TRANSITION_SLOTS);
    world.applied(page(&fixture(EPOCH), true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    let _ = world.submit(publish(7));
    assert_eq!(world.outbox().capacity(), MAX_TRANSITION_SLOTS);
}

#[test]
fn a_box_is_renewed_only_under_the_authority_of_its_owner_and_with_room() {
    let mut world = World::connected();
    let before = world.snapshot();
    let mut later = authority(INCARNATION, EPOCH + 1);
    assert_eq!(
        world
            .owner
            .renew_box(&mut later, nonzero(CAPACITY), bound(ENTRIES)),
        Err(RenewRefused::ForeignAuthority)
    );
    assert_eq!(
        world.owner.renew_box(
            &mut world.authority,
            nonzero(MAX_TRANSITION_SLOTS - 1),
            bound(ENTRIES)
        ),
        Err(RenewRefused::BoxTooSmall {
            capacity: 1,
            needed: 2,
        })
    );
    assert_eq!(world.snapshot(), before);
    // A box that holds a waiting effect or a live reservation is kept.
    let _ = world.submit(publish(7));
    let key = world.outbox().reserve(nonzero(1)).expect("free");
    let serial = world.held().id().serial();
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(CAPACITY), bound(ENTRIES)),
        Err(RenewRefused::Retire(RetireRefusal::LiveReservations))
    );
    assert_eq!(world.held().id().serial(), serial);
    assert_eq!(world.outbox().release(key), Ok(1));
}

// ADR 0009, audit F4: replacing the box of an owner resets none of its
// counters and none of its state.
#[test]
fn replacing_the_box_resets_no_counter_of_the_owner() {
    let mut world = World::connected();
    let first = world.submit(publish(7));
    let mut before = world.snapshot();
    let serial = world.held().id().serial();
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(CAPACITY), bound(ENTRIES)),
        Ok(())
    );
    assert_ne!(world.held().id().serial(), serial);
    assert_eq!(world.held().id().owner(), LogicalOwnerId::new(4));
    // Nothing but the box changed.
    let after = world.snapshot();
    before.free_slots = after.free_slots;
    assert_eq!(after, before);

    world.applied(committed(&first));
    world.applied(publish(8));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPubrec", "Persist", "ArmDeadline"]);
    // The sequences of `EffectId` and `OperationId` continue.
    let sequences: Vec<u64> = effects.iter().map(|(id, _)| id.sequence.get()).collect();
    let last = first.effect.sequence.get() + 1;
    assert_eq!(sequences, [last + 1, last + 2, last + 3]);
    let (_, Effect::Persist { command }) = &effects[1] else {
        panic!("a command")
    };
    assert_eq!(
        command.recipe.operation().sequence().get(),
        first.operation.sequence().get() + 1
    );
}

// ----- The plan of ADR 0006 -----

#[test]
fn planning_changes_nothing() {
    for build in [
        World::connected,
        World::admission_pending,
        World::await_pubrel,
        World::release_pending,
    ] {
        let world = build();
        let before = world.snapshot();
        for input in [
            publish(7),
            publish(8),
            pubrel(7),
            connect(11, b"p1-producer"),
        ] {
            let _ = world.owner.plan(&input, GRANT);
        }
        for flight in &world.flights {
            for input in [committed(flight), rejected(flight), unknown(flight)] {
                let _ = world.owner.plan(&input, GRANT);
            }
            let _ = world.owner.plan(&deadline(flight.deadline), GRANT);
        }
        assert_eq!(world.snapshot(), before);
    }
}

// A plan is taken by value: the compiler refuses a second application
// of the same value. Two plans of one input computed against one state
// are the same plan twice, and the second is refused.
#[test]
fn a_plan_is_not_applied_twice_or_after_the_state_moved() {
    let mut world = World::connected();
    let first = world.owner.plan(&publish(7), GRANT).expect("a plan");
    let second = world.owner.plan(&publish(7), GRANT).expect("the same plan");
    let other = world.owner.plan(&pubrel(9), GRANT).expect("another plan");
    let key = world.outbox().reserve(nonzero(2)).expect("free");
    assert_eq!(
        world.owner.apply_held(first, publish(7), Some(key)),
        Ok(Progress::WaitingForEffects)
    );
    let before = world.snapshot();
    let key = world.outbox().reserve(nonzero(2)).expect("free");
    assert_eq!(
        world.owner.apply_held(second, publish(7), Some(key)),
        Err(CoreFault::StalePlan)
    );
    assert_eq!(world.outbox().release(key), Ok(2));
    let key = world.outbox().reserve(nonzero(1)).expect("free");
    assert_eq!(
        world.owner.apply_held(other, pubrel(9), Some(key)),
        Err(CoreFault::StalePlan)
    );
    assert_eq!(world.outbox().release(key), Ok(1));
    assert_eq!(world.snapshot(), before);
}

#[test]
fn a_plan_is_not_applied_to_another_owner() {
    let world = World::connected();
    let plan = world.owner.plan(&publish(7), GRANT).expect("a plan");
    // Another owner at the same revision, with its own box.
    let mut authority = authority(INCARNATION, EPOCH);
    let outbox = authority
        .create_outbox(LogicalOwnerId::new(5), nonzero(CAPACITY), bound(ENTRIES))
        .expect("first box");
    let mut owner = Owner::new(config(), outbox).expect("large enough");
    for input in [page(&fixture(EPOCH), true), connect(CONN, b"p1-producer")] {
        let outcome = owner.step(input, GRANT);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
    }
    assert_eq!(owner.revision(), world.owner.revision());
    let key = owner.outbox.reserve(nonzero(2)).expect("free");
    assert_eq!(
        owner.apply_held(plan, publish(7), Some(key)),
        Err(CoreFault::StalePlan)
    );
    assert_eq!(owner.exchange(SessionId::new(PRODUCER), packet_id(7)), None);
}

// The reservation handed to an application is the one of its plan.
#[test]
fn a_plan_is_not_applied_on_a_reservation_that_is_not_its_own() {
    let mut world = World::connected();
    let before = world.snapshot();
    for wrong in [1, 3] {
        let plan = world.owner.plan(&publish(7), GRANT).expect("a plan");
        let key = world.outbox().reserve(nonzero(wrong)).expect("free");
        assert_eq!(
            world.owner.apply_held(plan, publish(7), Some(key)),
            Err(CoreFault::ReservationOverrun)
        );
        assert_eq!(world.outbox().release(key), Ok(wrong));
    }
    let plan = world.owner.plan(&publish(7), GRANT).expect("a plan");
    assert_eq!(
        world.owner.apply_held(plan, publish(7), None),
        Err(CoreFault::ReservationOverrun)
    );
    assert_eq!(world.snapshot(), before);
}

// ----- Exhaustion -----

#[test]
fn an_exhausted_identity_counter_hands_the_input_back_without_a_wake_up() {
    let exhaust: [fn(&mut Counters); 7] = [
        |counters| counters.operation = None,
        |counters| counters.request = None,
        |counters| counters.publication = None,
        |counters| counters.payload = None,
        |counters| counters.effect = None,
        |counters| counters.deadline = None,
        |counters| counters.generation = None,
    ];
    for one in exhaust {
        let mut world = World::connected();
        one(&mut world.owner.counters);
        let before = world.snapshot();
        assert_eq!(
            world.step(publish(7)),
            StepOutcome::Exhausted {
                input: publish(7),
                exhaustion: Exhaustion::IdentityCounter,
                work_used: WorkUnits::new(1),
            }
        );
        assert_eq!(world.snapshot(), before);
    }
}

#[test]
fn the_last_value_of_a_counter_is_issued_and_none_after_it() {
    let mut world = World::connected();
    world.owner.counters.operation = Some(OperationSeq::new(u64::MAX));
    let flight = world.submit(publish(7));
    assert_eq!(flight.operation.sequence(), OperationSeq::new(u64::MAX));
    assert_eq!(world.owner.counters.operation, None);
    let before = world.snapshot();
    assert_eq!(
        world.step(publish(8)),
        StepOutcome::Exhausted {
            input: publish(8),
            exhaustion: Exhaustion::IdentityCounter,
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(world.snapshot(), before);
}

// The generation of an exchange carries its run epoch, so that no
// exchange of a later epoch repeats it.
#[test]
fn an_exchange_generation_names_its_run_epoch_and_ends_with_it() {
    let mut world = World::connected();
    let _ = world.submit(publish(7));
    let (exchange, _) = world
        .owner
        .exchange(SessionId::new(PRODUCER), packet_id(7))
        .expect("an exchange");
    assert_eq!(exchange.generation.get(), (EPOCH << 32) | 1);
    assert_eq!(
        world.owner.counters.generation,
        Some(ExchangeGeneration::new((EPOCH << 32) | 2))
    );

    let last = ExchangeGeneration::new((EPOCH << 32) | u64::from(u32::MAX));
    assert_eq!(next_generation(last), Err(Exhausted));
    world.owner.counters.generation = Some(last);
    let _ = world.submit(publish(8));
    assert_eq!(world.owner.counters.generation, None);

    // An epoch that does not fit above the count issues no exchange.
    assert_eq!(Counters::new(RunEpoch::new(1 << 32)).generation, None);
    assert_eq!(
        Counters::new(RunEpoch::new((1 << 32) - 1)).generation,
        Some(ExchangeGeneration::new(u64::MAX - u64::from(u32::MAX) + 1))
    );
}

// ----- Recovery -----

#[test]
fn the_inventory_is_read_page_by_page_and_closed_by_its_last_page() {
    let facts = fixture(EPOCH);
    let mut whole = World::cold(EPOCH, CAPACITY);
    assert_eq!(
        whole.step(page(&facts, true)),
        StepOutcome::Applied {
            work_used: WorkUnits::new(FIXTURE_WORK),
            progress: Progress::Complete,
        }
    );
    assert!(!whole.owner.is_recovering());
    for cut in 0..=facts.len() {
        let mut world = World::cold(EPOCH, CAPACITY);
        world.applied(page(&facts[..cut], false));
        assert!(world.owner.is_recovering());
        world.applied(page(&facts[cut..], true));
        let mut expected = whole.snapshot();
        expected.revision = Revision::new(2);
        assert_eq!(world.snapshot(), expected, "cut at {cut}");
        assert!(world.outbox().is_empty());
    }
}

#[test]
fn nothing_but_a_recovery_page_is_accepted_before_the_inventory_is_closed() {
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), false));
    let before = world.snapshot();
    for input in [
        connect(CONN, b"p1-producer"),
        publish(7),
        deadline(DeadlineToken::new(1)),
        Input::WorkAvailable {
            session: SessionId::new(PRODUCER),
        },
    ] {
        assert_eq!(
            world.step(input),
            StepOutcome::Fatal(CoreFault::ImpossibleInput)
        );
    }
    assert_eq!(world.snapshot(), before);
    world.applied(page(&[], true));
    // And no page after the one that closed it.
    assert_eq!(
        world.step(page(&[], true)),
        StepOutcome::Fatal(CoreFault::ImpossibleInput)
    );
}

fn exchange_fact(session: u64, raw: u16, generation: u64) -> RecoveredFact {
    RecoveredFact::InboundExchange {
        exchange: ExchangeId {
            session: SessionId::new(session),
            generation: ExchangeGeneration::new(generation),
        },
        packet_id: packet_id(raw),
        publication: PublicationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            PublicationSeq::new(u64::from(raw)),
        ),
        phase: InboundPhase::AwaitPubrel,
        digest: says(b"payload"),
    }
}

fn operation_fact(epoch: u64) -> RecoveredFact {
    RecoveredFact::Operation {
        operation: OperationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(epoch),
            LogicalOwnerId::new(4),
            OperationSeq::new(1),
        ),
        knowledge: Knowledge::Unknown,
    }
}

#[test]
fn a_page_the_owner_cannot_hold_or_trust_is_a_fault_and_changes_nothing() {
    let base = fixture(EPOCH);
    let with = |extra: &[RecoveredFact]| {
        let mut facts = base.clone();
        facts.extend_from_slice(extra);
        facts
    };
    let without = |rank: usize| {
        let mut facts = base.clone();
        let _ = facts.remove(rank);
        facts
    };
    let cases: Vec<(&str, Vec<RecoveredFact>)> = vec![
        ("out of order", {
            let mut facts = base.clone();
            facts.swap(0, 1);
            facts
        }),
        ("another run epoch", {
            let mut facts = base.clone();
            facts[0] = epoch_fact(EPOCH + 1);
            facts
        }),
        ("no run epoch", without(0)),
        ("no limits", without(1)),
        ("no route table", {
            let mut facts = base.clone();
            let _ = facts.drain(2..5);
            facts
        }),
        ("a route without its table", without(2)),
        ("more routes than the table holds", {
            let mut facts = base.clone();
            facts.insert(5, route_fact(b"p1/other", 2));
            facts
        }),
        (
            "more sessions than the table holds",
            with(&[session_fact(8, b"p1-d")]),
        ),
        ("a route twice", {
            let mut facts = base.clone();
            facts[4] = route_fact(b"p1/example", 2);
            facts
        }),
        ("a route to no session", {
            let mut facts = base.clone();
            facts[4] = route_fact(b"p1/example", 8);
            facts
        }),
        ("a session twice", {
            let mut facts = without(7);
            facts.push(session_fact(2, b"p1-other"));
            facts
        }),
        ("a client identifier twice", {
            let mut facts = without(7);
            facts.push(session_fact(8, b"p1-b"));
            facts
        }),
        ("an exchange of no session", with(&[exchange_fact(8, 7, 1)])),
        (
            "a Packet Identifier twice",
            with(&[exchange_fact(1, 7, 1), exchange_fact(1, 7, 2)]),
        ),
        (
            "an exchange twice",
            with(&[exchange_fact(1, 7, 1), exchange_fact(1, 8, 1)]),
        ),
        (
            "more exchanges than the table holds",
            with(&[
                exchange_fact(1, 7, 1),
                exchange_fact(1, 8, 2),
                exchange_fact(1, 9, 3),
            ]),
        ),
        (
            "an exchange of this run epoch",
            with(&[exchange_fact(1, 7, EPOCH << 32)]),
        ),
        (
            "an operation of this run epoch",
            with(&[operation_fact(EPOCH)]),
        ),
    ];
    for (case, facts) in cases {
        let mut world = World::cold(EPOCH, CAPACITY);
        let before = world.snapshot();
        assert_eq!(
            world.step(page(&facts, true)),
            StepOutcome::Fatal(CoreFault::ImpossibleInput),
            "{case}"
        );
        assert_eq!(world.snapshot(), before, "{case}");
    }
    // A route without its table is refused on a page that does not
    // close the inventory, before the inventory could miss the table.
    let mut world = World::cold(EPOCH, CAPACITY);
    let before = world.snapshot();
    assert_eq!(
        world.step(page(&without(2)[..3], false)),
        StepOutcome::Fatal(CoreFault::ImpossibleInput)
    );
    assert_eq!(world.snapshot(), before);
    // The same checks hold across pages.
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&with(&[exchange_fact(1, 7, 1)]), false));
    for (case, fact) in [
        ("a Packet Identifier twice", exchange_fact(1, 7, 2)),
        ("an exchange twice", exchange_fact(1, 8, 1)),
        ("out of order", session_fact(8, b"p1-d")),
    ] {
        assert_eq!(
            world.step(page(&[fact], true)),
            StepOutcome::Fatal(CoreFault::ImpossibleInput),
            "{case}"
        );
    }
    // What is accepted: an exchange and an operation of an older epoch.
    world.applied(page(
        &[exchange_fact(1, 8, 2), operation_fact(EPOCH - 1)],
        true,
    ));
}

// Record 0010: one lease per durable row, restored once.
#[test]
fn a_recovered_exchange_awaits_its_pubrel_and_holds_one_lease() {
    let mut facts = fixture(EPOCH);
    facts.extend([
        exchange_fact(1, 7, 1),
        exchange_fact(3, 7, 1),
        operation_fact(1),
    ]);
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&facts, true));
    assert_eq!(world.phase(7), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(world.owner.slots.leases.held(), 2);
    assert_eq!(
        world.owner.slots.leases.account().used(),
        Credits::new(PayloadBytes::ZERO, ExchangeSlots::new(2))
    );
    let leases: Vec<LeaseKey> = world.owner.slots.values().map(|s| s.lease).collect();
    assert!(
        leases
            .iter()
            .all(|lease| world.owner.slots.leases.holds(*lease))
    );
    assert_ne!(leases[0], leases[1]);
    // The table is full: a new exchange waits for one to end.
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    assert_eq!(
        world.step(publish(8)),
        StepOutcome::NeedCapacity {
            input: publish(8),
            need: CapacityNeed {
                resource: Resource::ExchangeSlots,
                amount: 1,
                wake: WakeCondition::ResourceReleased,
            },
            work_used: WorkUnits::new(1),
        }
    );
    // The recovered exchange ends through the one release function.
    let release = world.submit(pubrel(7));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    assert_eq!(world.owner.slots.leases.held(), 1);
    assert!(!world.owner.slots.leases.holds(leases[0]));
    let _ = world.submit(publish(8));
}

// ----- Session resume -----

#[test]
fn a_resumed_session_is_answered_with_session_present() {
    let mut world = World::recovered();
    world.applied(connect(CONN, b"p1-producer"));
    let effects = world.drain();
    assert_eq!(
        effects[0].1,
        Effect::EmitFrame {
            connection: ConnectionKey {
                session: SessionId::new(PRODUCER),
                generation: ConnectionGeneration::new(CONN),
            },
            frame: OutboundFrame::Connack {
                session_present: true,
            },
            publish_order: None,
            pubrel: None,
        }
    );
    assert_eq!(effects.len(), 1);
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(CONN))
    );
}

#[test]
fn resuming_a_session_is_handed_back_at_each_boundary_of_capacity() {
    handed_back(World::recovered, &|_| connect(CONN, b"p1-producer"), 1);
    // A take-over closes the previous connection in the same transition.
    handed_back(World::connected, &|_| connect(11, b"p1-producer"), 2);
}

#[test]
fn a_newer_connection_takes_the_session_over() {
    let mut world = World::connected();
    world.applied(connect(11, b"p1-producer"));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["CloseConnection", "EmitConnack"]);
    assert_eq!(
        effects[0].1,
        Effect::CloseConnection {
            connection: ConnectionGeneration::new(CONN),
            reason: CloseReason::SessionTakenOver,
        }
    );
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(11))
    );
    // The connection that was replaced is closed: what it still
    // carries is absorbed.
    absorbed(&mut world, publish(7));
    assert_eq!(world.phase(7), None);
}

#[test]
fn a_packet_outside_the_subset_closes_its_connection() {
    let close = |connection: u64| Effect::CloseConnection {
        connection: ConnectionGeneration::new(connection),
        reason: CloseReason::ProtocolError,
    };
    // An unknown client, and a packet before CONNECT.
    let mut world = World::recovered();
    let pubrel_on = |connection: u64| Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet: InboundPacket::Pubrel {
            packet_id: packet_id(7),
        },
    };
    for (connection, input) in [
        (CONN, connect(CONN, b"stranger")),
        (12, publish_with(12, 7, Qos::ExactlyOnce, b"payload")),
        (13, pubrel_on(13)),
    ] {
        world.applied(input);
        assert_eq!(world.drain()[0].1, close(connection));
    }
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    // A second CONNECT, QoS 0, a retained message: the session
    // loses its connection and keeps everything else.
    let retained = || Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/example"),
            qos: Qos::ExactlyOnce,
            retain: true,
            dup: false,
            packet_id: Some(packet_id(7)),
            payload: bytes(b"payload"),
        },
    };
    for input in [
        connect(CONN, b"p1-producer"),
        connect(CONN, b"p1-b"),
        publish_with(CONN, 7, Qos::AtMostOnce, b"payload"),
        retained(),
    ] {
        let mut world = World::connected();
        world.applied(input);
        let effects = world.drain();
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].1, close(CONN));
        assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
        assert_eq!(world.phase(7), None);
    }
}

#[test]
fn a_failed_frame_leaves_the_end_of_its_connection_to_the_close() {
    let frame = |session: u64, generation: u64, progress| Input::FrameResult {
        effect: EffectId {
            epoch: RunEpoch::new(EPOCH),
            owner: LogicalOwnerId::new(4),
            sequence: EffectSeq::new(1),
        },
        connection: ConnectionKey {
            session: SessionId::new(session),
            generation: ConnectionGeneration::new(generation),
        },
        progress,
    };
    let written = FrameProgress::Written {
        confirmed: 4,
        total: 4,
    };
    let mut world = World::connected();
    for stale in [
        frame(PRODUCER, CONN, written),
        frame(PRODUCER, 9, FrameProgress::Failed),
        frame(2, CONN, FrameProgress::Failed),
    ] {
        absorbed(&mut world, stale);
    }
    // A failed write is terminal for its frame only: the connection ends
    // when its transport's close is applied.
    absorbed(&mut world, frame(PRODUCER, CONN, FrameProgress::Failed));
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(CONN))
    );
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    assert!(world.outbox().is_empty());
    // The connection is gone: what it still carries is absorbed.
    absorbed(&mut world, publish(7));
    absorbed(&mut world, connect(CONN, b"p1-producer"));
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
}

// ----- Product session facts and transport lifecycle -----

fn empty_recovered() -> World {
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(
        &[
            epoch_fact(EPOCH),
            LIMITS,
            RecoveredFact::RouteTable {
                revision: Revision::new(0),
            },
        ],
        true,
    ));
    world
}

fn established(
    connection: Option<u64>,
    session: u64,
    client_id: &[u8],
    revision: u64,
    session_present: bool,
) -> Input {
    Input::SessionEstablished {
        connection: connection.map(ConnectionGeneration::new),
        session: SessionId::new(session),
        client_id: bytes(client_id),
        revision: Revision::new(revision),
        session_present,
    }
}

fn transport_closed(connection: u64) -> Input {
    Input::ConnectionClosed {
        connection: ConnectionGeneration::new(connection),
    }
}

fn ping(connection: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet: InboundPacket::Pingreq,
    }
}

#[test]
fn product_confirmed_creation_binds_and_answers_without_session_present() {
    let mut world = empty_recovered();
    world.applied(established(Some(CONN), PRODUCER, b"new-client", 1, false));
    assert_eq!(
        world.drain()[0].1,
        Effect::EmitFrame {
            connection: ConnectionKey {
                session: SessionId::new(PRODUCER),
                generation: ConnectionGeneration::new(CONN),
            },
            frame: OutboundFrame::Connack {
                session_present: false,
            },
            publish_order: None,
            pubrel: None,
        }
    );
    assert_eq!(world.owner.sessions.len(), 1);
    assert_eq!(
        world.owner.sessions.as_slice()[0].revision,
        Revision::new(1)
    );
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(CONN))
    );
    absorbed(
        &mut world,
        established(Some(CONN), PRODUCER, b"new-client", 1, false),
    );
}

#[test]
fn product_confirmed_existing_session_resumes_and_can_take_over() {
    let mut world = World::recovered();
    world.applied(established(
        Some(CONN),
        PRODUCER,
        b"p1-producer",
        PRODUCER + 10,
        true,
    ));
    assert_eq!(
        world.drain()[0].1,
        frame_to(
            CONN,
            OutboundFrame::Connack {
                session_present: true,
            }
        )
    );
    assert_eq!(
        world.sent(established(
            Some(11),
            PRODUCER,
            b"p1-producer",
            PRODUCER + 10,
            true
        )),
        ["CloseConnection", "EmitConnack"]
    );
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(11))
    );
    absorbed(
        &mut world,
        established(Some(11), PRODUCER, b"p1-producer", PRODUCER + 10, true),
    );
}

#[test]
fn product_late_creation_installs_knowledge_without_binding_or_acknowledging() {
    let mut world = empty_recovered();
    assert!(
        world
            .sent(established(None, PRODUCER, b"new-client", 1, false))
            .is_empty()
    );
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    assert_eq!(world.owner.sessions.len(), 1);
    world.applied(connect(11, b"new-client"));
    let effects = world.drain();
    assert_eq!(
        effects[0].1,
        frame_to(
            11,
            OutboundFrame::Connack {
                session_present: true,
            }
        )
    );
    absorbed(
        &mut world,
        established(None, PRODUCER, b"new-client", 1, false),
    );
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(11))
    );
}

#[test]
fn product_closed_generation_cannot_receive_a_late_creation_acknowledgement() {
    let mut world = empty_recovered();
    assert!(world.sent(transport_closed(CONN)).is_empty());
    assert!(
        !world.owner.last_step_absorbed(),
        "the first close is remembered: not absorbed"
    );
    assert!(world.sent(transport_closed(CONN)).is_empty());
    assert!(world.owner.last_step_absorbed(), "its duplicate is");
    assert!(
        world
            .sent(established(Some(CONN), PRODUCER, b"new-client", 1, false))
            .is_empty()
    );
    assert_eq!(world.owner.sessions.len(), 1);
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    absorbed(&mut world, connect(CONN, b"new-client"));
    assert_eq!(world.sent(connect(11, b"new-client")), ["EmitConnack"]);
}

#[test]
fn product_session_identity_contradictions_are_fatal_without_mutation() {
    let cases = [
        established(Some(CONN), PRODUCER, b"another-name", PRODUCER + 10, true),
        established(Some(CONN), 99, b"p1-producer", PRODUCER + 10, true),
        established(Some(CONN), PRODUCER, b"p1-producer", 99, true),
        established(Some(CONN), PRODUCER, b"p1-producer", PRODUCER + 10, false),
        established(Some(CONN), 4, b"new-client", 1, false),
    ];
    for input in cases {
        let mut world = World::recovered();
        faulted(&mut world, input, CoreFault::ImpossibleInput);
    }
    // A writer result cannot change which session an already bound
    // generation denotes.
    let mut world = World::connected();
    faulted(
        &mut world,
        established(Some(CONN), 2, b"p1-b", 12, true),
        CoreFault::ImpossibleInput,
    );
}

#[test]
fn product_lifecycle_facts_do_not_bypass_incomplete_recovery() {
    for input in [
        established(Some(CONN), PRODUCER, b"new-client", 1, false),
        established(None, PRODUCER, b"new-client", 1, false),
        transport_closed(CONN),
        ping(CONN),
    ] {
        let mut world = World::cold(EPOCH, CAPACITY);
        faulted(&mut world, input, CoreFault::ImpossibleInput);
    }
}

#[test]
fn product_registration_obeys_work_effect_and_reservation_boundaries() {
    handed_back(
        empty_recovered,
        &|_| established(Some(CONN), PRODUCER, b"new-client", 1, false),
        1,
    );
    handed_back(
        World::connected,
        &|_| established(Some(11), PRODUCER, b"p1-producer", PRODUCER + 10, true),
        2,
    );
    handed_back(
        empty_recovered,
        &|_| established(None, PRODUCER, b"new-client", 1, false),
        0,
    );
}

#[test]
fn product_transport_close_unbinds_but_keeps_an_inflight_operation() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    assert!(world.sent(transport_closed(CONN)).is_empty());
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    assert_eq!(world.phase(7), Some(ExchangePhase::AdmissionPending));
    assert_eq!(world.owner.slots.leases.held(), 1);
    assert!(world.sent(committed(&admission)).is_empty());
    assert_eq!(world.phase(7), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(world.sent(connect(11, b"p1-producer")), ["EmitConnack"]);
    assert_eq!(
        world.sent(publish_with(11, 7, Qos::ExactlyOnce, b"payload")),
        ["EmitPubrec"]
    );
}

#[test]
fn product_old_transport_close_does_not_unbind_a_new_connection() {
    let mut world = World::connected();
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    absorbed(&mut world, transport_closed(CONN));
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(11))
    );
}

#[test]
fn product_transport_close_needs_no_outbox_slot() {
    handed_back(World::connected, &|_| transport_closed(CONN), 0);
}

#[test]
fn product_ping_is_answered_only_on_a_bound_live_connection() {
    let mut world = World::connected();
    world.applied(ping(CONN));
    assert_eq!(world.drain()[0].1, frame_to(CONN, OutboundFrame::Pingresp));
    world.applied(transport_closed(CONN));
    absorbed(&mut world, ping(CONN));
    let mut world = World::recovered();
    assert_eq!(world.sent(ping(13)), ["CloseConnection"]);
    absorbed(&mut world, ping(13));
    handed_back(World::connected, &|_| ping(CONN), 1);
}

#[test]
fn product_new_session_reuses_a_completed_packet_identifier_for_a_new_exchange() {
    let mut world = empty_recovered();
    assert_eq!(
        world.sent(established(Some(CONN), PRODUCER, b"new-client", 1, false)),
        ["EmitConnack"]
    );
    let first = world.submit(publish(7));
    assert_eq!(world.sent(committed(&first)), ["EmitPubrec"]);
    let release = world.submit(pubrel(7));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    assert_eq!(world.phase(7), None);
    let next = world.submit(publish(7));
    assert_ne!(next.operation, first.operation);
    assert_ne!(next.facts, first.facts);
}

// ----- Incoming QoS 1 uses the same command and bounded owner path -----

#[test]
fn qos1_admission_is_durable_without_a_pubrel_slot() {
    let mut world = World::connected();
    world.applied(publish_with(CONN, 7, Qos::AtLeastOnce, b"qos1"));
    let effects = world.drain();
    assert_eq!(
        kinds(&effects),
        ["Persist", "ArmDeadline"],
        "valid QoS 1 must submit its admission, with no positive acknowledgement yet"
    );
    let (_, Effect::Persist { command }) = &effects[0] else {
        panic!("the existing store admission path")
    };
    let Recipe::AdmitPublication(admit) = command.recipe.get() else {
        panic!("an admission, never ReleaseInbound for QoS 1")
    };
    assert_eq!(admit.qos, Qos::AtLeastOnce);
    assert_eq!(admit.costs.exchange_slots, ExchangeSlots::ZERO);
    assert!(
        admit
            .targets
            .as_slice()
            .iter()
            .all(|target| target.effective_qos <= Qos::AtLeastOnce)
    );
    assert_eq!(
        used(&world),
        (14, 1),
        "pending operations still cost volatile credits"
    );
    assert_eq!(world.phase(7), PENDING);
}

#[test]
fn qos1_unknown_admission_uses_the_same_operation_and_emits_no_ack() {
    let mut world = World::connected();
    let flight = world.submit(publish_with(CONN, 7, Qos::AtLeastOnce, b"qos1"));
    assert!(world.sent(unknown(&flight)).is_empty());
    assert!(
        world
            .sent(publish_with(CONN, 7, Qos::AtLeastOnce, b"qos1"))
            .is_empty()
    );
    assert_eq!(world.in_flight(7).operation, flight.operation);
    world.applied(deadline(flight.deadline));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["ResolveAndFence", "ArmDeadline"]);
    assert_eq!(
        effects[0].1,
        Effect::ResolveAndFence {
            operation: flight.operation
        }
    );
    assert_eq!(used(&world), (14, 1));
    assert_eq!(
        world.flights.len(),
        1,
        "a replay cannot get a new identity to erase uncertainty"
    );
}

fn qos1_publish(raw: u16, order: u64, dup: bool) -> Input {
    let Input::Packet {
        connection,
        mut packet,
        ..
    } = publish_with(CONN, raw, Qos::AtLeastOnce, b"same")
    else {
        panic!("a packet")
    };
    let InboundPacket::Publish { dup: value, .. } = &mut packet else {
        panic!("a PUBLISH")
    };
    *value = dup;
    Input::Packet {
        connection,
        ingress_order: order,
        packet,
    }
}

fn frame_progress(frame: &(EffectId, Effect), progress: FrameProgress) -> Input {
    let Effect::EmitFrame { connection, .. } = frame.1 else {
        panic!("a frame")
    };
    Input::FrameResult {
        effect: frame.0,
        connection,
        progress,
    }
}

fn written(frame: &(EffectId, Effect)) -> Input {
    frame_progress(
        frame,
        FrameProgress::Written {
            confirmed: 4,
            total: 4,
        },
    )
}

fn qos1_commit(world: &mut World, flight: &Flight, order: u64) -> (EffectId, Effect) {
    world.applied(committed(flight));
    let mut effects = world.drain();
    assert_eq!(effects.len(), 1);
    assert_eq!(
        effects[0].1,
        Effect::EmitFrame {
            connection: ConnectionKey {
                session: SessionId::new(PRODUCER),
                generation: ConnectionGeneration::new(CONN),
            },
            frame: OutboundFrame::Puback {
                packet_id: packet_id(7),
                reason: PubackReason::Success
            },
            publish_order: Some(order),
            pubrel: None,
        }
    );
    effects.remove(0)
}

#[test]
fn qos1_reused_identifier_precedes_the_old_puback_write_receipt() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 11, false));
    let old_ack = qos1_commit(&mut world, &first, 11);
    assert_eq!(used(&world), (0, 1));
    assert_eq!(
        world.phase(7),
        None,
        "an ACK-pending record no longer excludes reuse"
    );

    // The client has received the first PUBACK; the adapter's write
    // receipt is deliberately withheld while the new PUBLISH arrives.
    let second = world.submit(qos1_publish(7, 12, true));
    assert_ne!(first.operation, second.operation);
    assert_ne!(
        first.facts, second.facts,
        "equal bytes and DUP still form a new publication"
    );
    assert_eq!(used(&world), (14, 2));
    world.applied(written(&old_ack));
    assert_eq!(
        used(&world),
        (14, 1),
        "only the old occurrence released its lease"
    );
    assert_eq!(world.in_flight(7).operation, second.operation);
    absorbed(&mut world, written(&old_ack));
    let new_ack = qos1_commit(&mut world, &second, 12);
    assert_ne!(old_ack.0, new_ack.0);
    absorbed(&mut world, written(&old_ack));
    assert_eq!(used(&world), (0, 1));
    world.applied(written(&new_ack));
    assert_eq!(used(&world), (0, 0));
    assert!(world.owner.slots.is_empty());
}

/// The frames that leave, each with its connection.
fn frames(world: &mut World) -> Vec<(&'static str, u64)> {
    let effects = world.drain();
    let frames = effects.iter().filter_map(|(_, effect)| match effect {
        Effect::EmitFrame { connection, .. } => Some((kind(effect), connection.generation.get())),
        _ => None,
    });
    frames.collect()
}

/// `input`, a packet, received on `connection`.
fn on(connection: u64, mut input: Input) -> Input {
    let Input::Packet { connection: on, .. } = &mut input else {
        panic!("a packet")
    };
    *on = ConnectionGeneration::new(connection);
    input
}

/// The client comes back before its message is stored: the PUBACK goes to no
/// connection but that of the PUBLISH. On the next one it would free the
/// identifier for a second message, which would pass for one more copy of the
/// first, be acknowledged and be lost.
#[test]
fn a_puback_goes_only_to_the_connection_of_its_publish() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 11, false));
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    assert!(world.sent(committed(&first)).is_empty());
    // The copy is a new publication, and has the only PUBACK.
    let copy = world.submit(on(11, qos1_publish(7, 0, true)));
    world.applied(committed(&copy));
    assert_eq!(frames(&mut world), [("EmitPuback", 11)]);
    // The identifier is free: the next message is no copy.
    let second = world.submit(on(11, qos1_publish(7, 1, false)));
    assert_ne!(copy.facts, second.facts);
    world.applied(committed(&second));
    assert_eq!(frames(&mut world), [("EmitPuback", 11)]);
}

/// The same for a PUBREC, that of a refusal too. The exchange that a message
/// has once stored waits for its copy.
#[test]
fn a_pubrec_goes_only_to_the_connection_of_its_publish() {
    let mut world = World::admission_pending();
    world.sent(connect(11, b"p1-producer"));
    assert!(world.sent(committed(&world.flights[0].clone())).is_empty());
    assert_eq!(world.phase(7), AWAIT);
    world.applied(on(11, publish(7)));
    assert_eq!(frames(&mut world), [("EmitPubrec", 11)]);
    assert_eq!(world.flights.len(), 1, "the message is stored once");

    let mut world = World::admission_pending();
    world.sent(connect(11, b"p1-producer"));
    assert!(world.sent(rejected(&world.flights[0].clone())).is_empty());
    assert_eq!(world.phase(7), None);
    let _ = world.submit(on(11, publish(7)));
}

/// The copy of a PUBLISH at QoS 2 that finds its command under way joins it, and
/// takes the answer to its own connection.
#[test]
fn the_copy_of_a_publish_takes_the_answer_with_it() {
    let mut world = World::admission_pending();
    world.sent(connect(11, b"p1-producer"));
    assert!(world.sent(on(11, publish(7))).is_empty());
    world.applied(committed(&world.flights[0].clone()));
    assert_eq!(frames(&mut world), [("EmitPubrec", 11)]);
}

/// An exchange with the PUBREL of its client, received on `connection`, in each
/// state of the release that it asks for. The last operation is that release, if
/// there is one.
fn releases(connection: u64) -> [(&'static str, World); 3] {
    let awaiting = || {
        let mut world = World::await_pubrel();
        if connection != CONN {
            world.sent(connect(connection, b"p1-producer"));
        }
        world
    };
    let pubrel = || on(connection, pubrel(7));
    let mut requested = awaiting();
    let hold = nonzero(requested.outbox().free_slots() - 1);
    let held = requested.outbox().reserve(hold).expect("free");
    requested.applied(pubrel());
    assert_eq!(requested.outbox().release(held), Ok(hold.get()));
    assert_eq!(requested.phase(7), Some(ExchangePhase::ReleaseRequested));
    let mut pending = awaiting();
    let _ = pending.submit(pubrel());
    let mut fenced_once = awaiting();
    let release = fenced_once.submit(pubrel());
    fenced_once.applied(fenced(&release));
    fenced_once.drain();
    [
        ("requested", requested),
        ("pending", pending),
        ("fenced", fenced_once),
    ]
}

/// Goes through the release of the exchange, whatever its state.
fn released(world: &mut World, state: &str) {
    match state {
        "requested" => {
            world.applied(Input::MaintainReceipts);
            let [(_, Effect::Continue { continuation })] = world.drain()[..] else {
                panic!("a wake")
            };
            let _ = world.submit(Input::Continue {
                continuation,
                budget: WorkUnits::new(64),
            });
        }
        "fenced" => {
            let _ = world.submit(deadline(world.in_flight(7).deadline));
        }
        _ => {}
    }
    let release = *world.flights.last().expect("a release");
    world.applied(committed(&release));
}

/// A PUBCOMP goes to the connection of the PUBREL, the last one received if
/// the client has come back: a copy of the PUBREL takes the answer with it,
/// and without one no connection has it.
#[test]
fn a_pubcomp_goes_only_to_the_connection_of_the_last_pubrel() {
    // The PUBLISH came on the connection before: only the PUBREL counts.
    for (state, mut world) in releases(11) {
        released(&mut world, state);
        assert_eq!(frames(&mut world), [("EmitPubcomp", 11)], "{state}");
    }
    for copied in [false, true] {
        for (state, mut world) in releases(CONN) {
            world.sent(connect(11, b"p1-producer"));
            if copied {
                assert!(world.sent(on(11, pubrel(7))).is_empty(), "{state}");
                // Received again there, it changes nothing.
                absorbed(&mut world, on(11, pubrel(7)));
            }
            released(&mut world, state);
            let answer: &[_] = if copied { &[("EmitPubcomp", 11)] } else { &[] };
            assert_eq!(frames(&mut world), answer, "{state}, copied: {copied}");
            assert_eq!(world.phase(7), None, "{state}");
            if !copied {
                // The copy finds no exchange, and is answered there.
                assert_eq!(world.sent(on(11, pubrel(7))), ["EmitPubcompNotFound"]);
            }
        }
    }
}

/// An answer held behind an earlier one ends with its connection, whatever ends
/// the wait: the next one does not have it (record 0050).
#[test]
fn a_held_answer_goes_only_to_the_connection_of_its_publish() {
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = World::connected();
        let earlier = world.submit(ordered(CONN, 7, qos, 1));
        let later = world.submit(ordered(CONN, 8, qos, 2));
        assert!(world.sent(committed(&later)).is_empty());
        world.sent(connect(11, b"p1-producer"));
        world.applied(committed(&earlier));
        assert_eq!(frames(&mut world), [], "{qos:?}");
    }
}

#[test]
fn qos1_complete_write_releases_once_partial_or_wrong_receipt_never_does() {
    let mut world = World::connected();
    let admission = world.submit(qos1_publish(7, 1, false));
    let ack = qos1_commit(&mut world, &admission, 1);
    absorbed(
        &mut world,
        frame_progress(
            &ack,
            FrameProgress::Written {
                confirmed: 1,
                total: 4,
            },
        ),
    );
    let mut wrong = written(&ack);
    if let Input::FrameResult { effect, .. } = &mut wrong {
        *effect = admission.effect; // An issued Persist is not this frame.
    }
    absorbed(&mut world, wrong);
    let mut wrong = written(&ack);
    if let Input::FrameResult { connection, .. } = &mut wrong {
        connection.generation = ConnectionGeneration::new(11);
    }
    absorbed(&mut world, wrong);
    assert_eq!(used(&world), (0, 1));
    world.applied(written(&ack));
    assert_eq!(used(&world), (0, 0));
    absorbed(&mut world, written(&ack));
    every_result_is_absorbed(&mut world, &admission, true);
    faulted(
        &mut world,
        rejected(&admission),
        CoreFault::ContradictoryOutcome {
            operation: admission.operation,
        },
    );
}

#[test]
fn qos1_refusal_uses_a_puback_reason_and_retains_its_credit_until_terminal() {
    for (rejection, reason) in [
        (
            RejectReason::CapacityExceeded(Resource::ReceiptSlots),
            PubackReason::QuotaExceeded,
        ),
        (
            RejectReason::Fenced,
            PubackReason::ImplementationSpecificError,
        ),
    ] {
        let mut world = World::connected();
        let admission = world.submit(qos1_publish(7, 1, false));
        world.applied(result(&admission, StoreOutcome::RejectedCertain(rejection)));
        let effects = world.drain();
        assert_eq!(effects.len(), 1);
        assert_eq!(
            effects[0].1,
            Effect::EmitFrame {
                connection: ConnectionKey {
                    session: SessionId::new(PRODUCER),
                    generation: ConnectionGeneration::new(CONN)
                },
                frame: OutboundFrame::Puback {
                    packet_id: packet_id(7),
                    reason
                },
                publish_order: Some(1),
                pubrel: None,
            }
        );
        assert_eq!(used(&world), (0, 1));
        world.applied(written(&effects[0]));
        assert_eq!(used(&world), (0, 0));
        let next = world.submit(qos1_publish(7, 2, true));
        assert_ne!(admission.operation, next.operation);
    }
}

/// Two messages are given to the client CONN, one after the other: the end of
/// the last one is reported, for both.
fn two_messages_given(world: &mut World) {
    let session = SessionId::new(1);
    world.applied(product_settings(CONN, 8));
    assert!(world.drain().is_empty());
    let mut reported = Vec::new();
    for (index, length) in [(0, 12 << 10), (1, 24 << 10)] {
        let publication = PublicationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(EPOCH),
            LogicalOwnerId::new(4),
            PublicationSeq::new(1),
        );
        let claim = PlannedClaim {
            delivery: DeliveryId { publication, index },
            target: session,
            target_revision: Revision::new(11),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(
                StoreIncarnation::new(INCARNATION),
                RunEpoch::new(EPOCH),
                LogicalOwnerId::new(4),
                OperationSeq::new(1_000 + u64::from(index)),
            ),
            packet_id: OutboundPacketId::new(1 + u16::try_from(index).unwrap()).unwrap(),
            generation: ConnectionGeneration::new(CONN),
        };
        let payload = SharedBytes::copy_from(&vec![0; length], length).unwrap();
        let topic = bytes(b"p1/example");
        world.owner.seed_claim(claim, topic, payload);
        for (_, effect) in world.drain() {
            let Effect::EmitPublish { report, .. } = effect else {
                panic!("a message: {effect:?}");
            };
            reported.push(report);
        }
    }
    assert_eq!(reported, [false, true]);
}

/// The report of the last of two messages is that of both. The answer
/// written behind them has its own: that of a PUBACK ends the exchange, which
/// a PUBCOMP finds ended with its release. As the answer was written behind
/// the messages, their contents go too.
#[test]
fn the_report_of_an_answer_is_not_that_of_a_message() {
    let publish: fn() -> Input = || qos1_publish(7, 1, false);
    let release: fn() -> Input = || pubrel(7);
    for (mut world, packet, answer, exchanges) in [
        (World::connected(), publish, "EmitPuback", 1),
        (World::await_pubrel(), release, "EmitPubcomp", 0),
    ] {
        two_messages_given(&mut world);
        world.applied(packet());
        let flight = world.submitted();
        world.applied(committed(&flight));
        let last = world.drain();
        assert_eq!(kinds(&last), [answer]);
        assert_eq!(world.owner.slots.len(), exchanges, "{answer}");
        assert!(world.owner.pubsub.loaded_bytes() > 0, "{answer}");
        world.applied(written(&last[0]));
        assert_eq!(world.owner.slots.len(), 0, "{answer}");
        assert_eq!(world.owner.pubsub.loaded_bytes(), 0, "{answer}");
    }
}

#[test]
fn qos1_ack_slots_are_bounded_and_a_matching_receipt_reclaims_exactly_one() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 1, false));
    let first_ack = qos1_commit(&mut world, &first, 1);
    let second = world.submit(qos1_publish(7, 2, false));
    let second_ack = qos1_commit(&mut world, &second, 2);
    let before = world.snapshot();
    assert!(matches!(
        world.step(qos1_publish(7, 3, false)),
        StepOutcome::NeedCapacity { .. }
    ));
    assert_eq!(world.snapshot(), before);
    world.applied(written(&first_ack));
    assert_eq!(used(&world), (0, 1));
    let third = world.submit(qos1_publish(7, 3, false));
    assert_ne!(second.operation, third.operation);
    absorbed(&mut world, written(&first_ack));
    assert_eq!(used(&world), (14, 2));
    world.applied(written(&second_ack));
    assert_eq!(used(&world), (14, 1));
    assert_eq!(world.in_flight(7).operation, third.operation);
}

#[test]
fn qos1_closed_generation_finishes_unaccepted_ack_but_keeps_unknown_admission() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 1, false));
    world.applied(committed(&first)); // Leave PUBACK retained in Outbox.
    let retained: Vec<_> = world.held().pending().map(OwnedEffect::id).collect();
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert_eq!(used(&world), (0, 0));
    assert!(world.owner.slots.is_empty());
    assert_eq!(
        world
            .held()
            .pending()
            .map(OwnedEffect::id)
            .collect::<Vec<_>>(),
        retained,
        "closure does not discard Outbox effects"
    );
    let old = world.drain().remove(0);
    absorbed(&mut world, written(&old));
    every_result_is_absorbed(&mut world, &first, true);

    let mut world = World::connected();
    let unknown_admission = world.submit(qos1_publish(7, 1, false));
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert_eq!(used(&world), (14, 1));
    assert_eq!(world.in_flight(7).operation, unknown_admission.operation);
    assert!(world.sent(committed(&unknown_admission)).is_empty());
    assert_eq!(
        used(&world),
        (0, 0),
        "late commit reconciled without emitting on a closed generation"
    );
    every_result_is_absorbed(&mut world, &unknown_admission, true);
}

#[test]
fn qos1_takeover_releases_old_ack_but_not_a_new_generation_occurrence() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 1, false));
    let old_ack = qos1_commit(&mut world, &first, 1);
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    assert_eq!(used(&world), (0, 0));
    let second = world.submit(publish_with(11, 7, Qos::AtLeastOnce, b"same"));
    assert_ne!(first.operation, second.operation);
    absorbed(&mut world, written(&old_ack));
    assert_eq!(world.in_flight(7).operation, second.operation);
    assert_eq!(used(&world), (14, 1));
}

#[test]
fn qos1_and_qos2_share_active_packet_identifiers_but_not_old_frame_receipts() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 1, false));
    let old_ack = qos1_commit(&mut world, &first, 1);
    let second = world.submit(publish(7));
    world.applied(written(&old_ack));
    assert_eq!(world.in_flight(7).operation, second.operation);
    assert_eq!(used(&world), (17, 1));
    assert_eq!(world.sent(committed(&second)), ["EmitPubrec"]);
    absorbed(&mut world, written(&old_ack));
    assert_eq!(world.phase(7), AWAIT);
    // Committed and acknowledged: the exchange holds no payload.
    assert_eq!(used(&world), (0, 1));

    let mut world = World::release_pending();
    let release = world.flights[1];
    world.applied(committed(&release));
    let old_comp = world.drain().remove(0);
    let qos1 = world.submit(qos1_publish(7, 20, false));
    let new_ack = qos1_commit(&mut world, &qos1, 20);
    absorbed(&mut world, written(&old_comp));
    assert_eq!(used(&world), (0, 1));
    world.applied(written(&new_ack));
    assert_eq!(used(&world), (0, 0));
}

#[test]
fn qos1_cannot_change_the_qos_of_an_active_identifier_or_accept_pubrel() {
    for (first, second) in [
        (Qos::AtLeastOnce, Qos::ExactlyOnce),
        (Qos::ExactlyOnce, Qos::AtLeastOnce),
    ] {
        let mut world = World::connected();
        let admission = world.submit(publish_with(CONN, 7, first, b"same"));
        assert_eq!(
            world.sent(publish_with(CONN, 7, second, b"same")),
            ["CloseConnection"]
        );
        assert_eq!(world.in_flight(7).operation, admission.operation);
        assert_eq!(
            used(&world),
            (14, 1),
            "uncertain work survives transport rejection"
        );
    }
    let mut world = World::connected();
    let admission = world.submit(qos1_publish(7, 1, false));
    assert_eq!(world.sent(pubrel(7)), ["CloseConnection"]);
    assert_eq!(world.in_flight(7).operation, admission.operation);
}

#[test]
fn qos1_retained_puback_keeps_its_frozen_publish_occurrence_after_pi_reuse() {
    let mut world = World::connected();
    let first = world.submit(qos1_publish(7, 1, false));
    world.applied(committed(&first));
    let old_ack = world.held().pending().next().expect("ACK retained").id();
    world.applied(qos1_publish(7, 2, true));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPuback", "Persist", "ArmDeadline"]);
    assert_eq!(effects[0].0, old_ack);
    let Effect::EmitFrame { publish_order, .. } = effects[0].1 else {
        panic!("the retained ACK")
    };
    assert_eq!(
        publish_order,
        Some(1),
        "late adapter acceptance cannot infer the reused PI's new order"
    );
    assert_eq!(world.owner.slots.len(), 2);
    assert_eq!(used(&world), (14, 2));
}

fn qos1_pending_world() -> World {
    let mut world = World::connected();
    let _ = world.submit(qos1_publish(7, 1, false));
    world
}

fn qos1_ack_pending_world() -> World {
    let mut world = qos1_pending_world();
    let flight = world.flights[0];
    let _ = qos1_commit(&mut world, &flight, 1);
    world
}

#[test]
fn qos1_new_transitions_reserve_before_mutating() {
    handed_back(World::connected, &|_| qos1_publish(7, 1, false), 2);
    handed_back(qos1_pending_world, &|world| committed(&world.flights[0]), 1);
    handed_back(qos1_pending_world, &|world| rejected(&world.flights[0]), 1);
    handed_back(
        qos1_ack_pending_world,
        &|world| {
            let SlotState::AckPending { effect, connection } = world.owner.slots[0].state else {
                panic!("an ACK pending")
            };
            Input::FrameResult {
                effect,
                connection,
                progress: FrameProgress::Written {
                    confirmed: 4,
                    total: 4,
                },
            }
        },
        0,
    );
}

#[test]
fn qos1_closed_ack_scan_requires_its_bounded_work_before_cleanup() {
    let mut world = qos1_ack_pending_world();
    let before = world.snapshot();
    let input = Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    };
    let expected = Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    };
    assert_eq!(
        world.owner.step(
            input,
            TurnGrant {
                work_limit: WorkUnits::new(1)
            }
        ),
        StepOutcome::NeedCapacity {
            input: expected,
            need: CapacityNeed {
                resource: Resource::Work,
                amount: 9,
                wake: WakeCondition::TurnGranted
            },
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(
        world.snapshot(),
        before,
        "the live binding, ACK and lease remain intact"
    );
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert_eq!(used(&world), (0, 0));
}

// ----- The machine `inbound_qos2`: one test per rule, named after it -----

const PENDING: Option<ExchangePhase> = Some(ExchangePhase::AdmissionPending);
const AWAIT: Option<ExchangePhase> = Some(ExchangePhase::AwaitPubrel);
const RELEASING: Option<ExchangePhase> = Some(ExchangePhase::ReleasePending);

fn used(world: &World) -> (u64, u64) {
    let used = world.owner.slots.leases.account().used();
    (used.bytes.get(), used.slots.get())
}

fn frame_to(connection: u64, frame: OutboundFrame) -> Effect {
    let publish_order = match frame {
        OutboundFrame::Pubrec { .. } | OutboundFrame::Pubcomp { .. } => Some(0),
        _ => None,
    };
    Effect::EmitFrame {
        connection: ConnectionKey {
            session: SessionId::new(PRODUCER),
            generation: ConnectionGeneration::new(connection),
        },
        frame,
        publish_order,
        pubrel: None,
    }
}

fn pubrec(reason: AckReason) -> OutboundFrame {
    OutboundFrame::Pubrec {
        packet_id: packet_id(7),
        reason,
    }
}

/// The results of an operation no exchange waits for that agree with
/// what is known of it are absorbed: an unknown or retired answer, and
/// the repetition of its terminal result. A contradiction is a fault:
/// see `a_late_result_that_contradicts_an_operation_that_ended_is_a_fault`.
fn every_result_is_absorbed(world: &mut World, flight: &Flight, committed_known: bool) {
    let repeated = if committed_known {
        committed(flight)
    } else {
        result(flight, world.refusal_of(flight))
    };
    for input in [repeated, unknown(flight), retired(flight)] {
        absorbed(world, input);
    }
}

fn fenced(flight: &Flight) -> Input {
    result(flight, StoreOutcome::RejectedCertain(RejectReason::Fenced))
}

fn mismatch(flight: &Flight) -> Input {
    Input::StoreResult {
        effect: flight.effect,
        operation: flight.operation,
        reply: StoreReply::Violation(StoreViolation::RecipeMismatch),
    }
}

/// A fault stops the owner and changes nothing.
fn faulted(world: &mut World, input: Input, fault: CoreFault) {
    let before = world.snapshot();
    assert_eq!(world.step(input), StepOutcome::Fatal(fault));
    assert_eq!(world.snapshot(), before);
}

/// A world whose first admission was certainly refused: Packet
/// Identifier 7 holds no exchange and `flights[0]` is stale.
fn refused() -> World {
    let mut world = World::admission_pending();
    assert_eq!(
        world.sent(rejected(&world.flights[0])),
        ["EmitPubrecRefusal"]
    );
    world
}

#[test]
fn rule_inbound_qos2_absent_publish_admit() {
    let mut world = World::connected();
    let flight = world.submit(publish(7));
    assert_eq!(world.phase(7), PENDING);
    assert_eq!(
        world.in_flight(7),
        InFlight {
            operation: flight.operation,
            phase: CommandPhase::Submitted,
            deadline: flight.deadline,
            answers: Answers::new(flight.effect),
            store_answered: false,
        }
    );
    // The exchange is charged to the account of the owner.
    assert_eq!(used(&world), (17, 1));
}

#[test]
fn rule_inbound_qos2_absent_publish_defer() {
    handed_back(World::connected, &|_| publish(7), 2);
}

#[test]
fn rule_inbound_qos2_admission_pending_publish_replay_after_reconnect() {
    let mut world = World::admission_pending();
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    let mut before = world.snapshot();
    world.applied(publish_with(11, 7, Qos::ExactlyOnce, b"payload"));
    assert!(world.drain().is_empty());
    before.revision = before.revision.checked_next().expect("not exhausted");
    before.slots[0].publish_origin = Some((ConnectionGeneration::new(11), 0));
    before.slots[0].place_origin = Some((ConnectionGeneration::new(11), 0));
    assert_eq!(
        world.snapshot(),
        before,
        "only the PUBLISH correlation and its place changed"
    );
    assert_eq!(world.flights.len(), 1);
    // PUBREC goes to the connection of the copy.
    world.applied(committed(&world.flights[0]));
    assert_eq!(world.drain()[0].1, frame_to(11, pubrec(AckReason::Success)));
}

#[test]
fn rule_inbound_qos2_admission_pending_publish_repeat_on_live_connection() {
    let mut world = World::admission_pending();
    absorbed(&mut world, publish(7));
    // Whatever the repeated packet carries: the exchange owns its
    // admission and its recipe.
    absorbed(
        &mut world,
        publish_with(CONN, 7, Qos::ExactlyOnce, b"other"),
    );
    assert_eq!(world.in_flight(7).operation, world.flights[0].operation);
}

#[test]
fn rule_inbound_qos2_admission_pending_committed_authorize() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    world.applied(committed(&admission));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPubrec"]);
    assert_eq!(effects[0].1, frame_to(CONN, pubrec(AckReason::Success)));
    assert_eq!(world.phase(7), AWAIT);
    // The exchange keeps a lease: its place until the PUBREL. The
    // payload is committed and left this process: its bytes return
    // (record 0061).
    assert_eq!(used(&world), (0, 1));
    assert_eq!(world.owner.slots.leases.held(), 1);
}

#[test]
fn rule_inbound_qos2_admission_pending_committed_defer() {
    handed_back(World::admission_pending, &|w| committed(&w.flights[0]), 1);
}

#[test]
fn rule_inbound_qos2_await_pubrel_publish_replay() {
    let mut world = World::await_pubrel();
    let counters = world.owner.counters.operation;
    world.applied(publish(7));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPubrec"]);
    assert_eq!(effects[0].1, frame_to(CONN, pubrec(AckReason::Success)));
    assert_eq!(world.phase(7), AWAIT);
    assert_eq!(world.owner.counters.operation, counters);
}

#[test]
fn rule_inbound_qos2_await_pubrel_publish_defer() {
    handed_back(World::await_pubrel, &|_| publish(7), 1);
}

#[test]
fn rule_inbound_qos2_await_pubrel_pubrel_release() {
    let mut world = World::await_pubrel();
    let (exchange, _) = world
        .owner
        .exchange(SessionId::new(PRODUCER), packet_id(7))
        .expect("an exchange");
    let release = world.submit(pubrel(7));
    assert_eq!(release.facts, CommitFacts::InboundReleased { exchange });
    assert_ne!(release.operation, world.flights[0].operation);
    assert_eq!(world.phase(7), RELEASING);
    assert_eq!(world.in_flight(7).operation, release.operation);
}

#[test]
fn rule_inbound_qos2_await_pubrel_pubrel_request() {
    // A refused work grant hands the PUBREL back whole.
    let mut world = World::await_pubrel();
    let before = world.snapshot();
    let outcome = world.owner.step(
        pubrel(7),
        TurnGrant {
            work_limit: WorkUnits::ZERO,
        },
    );
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(input, pubrel(7));
    assert_eq!(need.resource, Resource::Work);
    assert_eq!(world.snapshot(), before);
    // One effect slot short: the request is recorded, with no effect.
    let mut world = World::await_pubrel();
    let hold = nonzero(world.outbox().free_slots() - 1);
    let held = world.outbox().reserve(hold).expect("free");
    let counters = world.owner.counters;
    world.applied(pubrel(7));
    assert_eq!(world.phase(7), Some(ExchangePhase::ReleaseRequested));
    assert_eq!(world.owner.counters, counters);
    assert_eq!(world.outbox().release(held), Ok(hold.get()));
    assert!(world.drain().is_empty());
}

#[test]
fn rule_inbound_qos2_await_pubrel_late_unknown_ignore() {
    let mut world = World::await_pubrel();
    let admission = world.flights[0];
    absorbed(&mut world, unknown(&admission));
    assert_eq!(world.phase(7), AWAIT);
}

#[test]
fn rule_inbound_qos2_release_pending_committed_complete() {
    let mut world = World::release_pending();
    world.applied(committed(&world.flights[1]));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPubcomp"]);
    let frame = OutboundFrame::Pubcomp {
        packet_id: packet_id(7),
        reason: AckReason::Success,
    };
    assert_eq!(effects[0].1, frame_to(CONN, frame));
    assert_eq!(world.phase(7), None);
    // The exchange gave its lease back.
    assert_eq!(used(&world), (0, 0));
    assert_eq!(world.owner.slots.leases.held(), 0);
}

#[test]
fn rule_inbound_qos2_release_pending_committed_defer() {
    handed_back(World::release_pending, &|w| committed(&w.flights[1]), 1);
}

#[test]
fn rule_inbound_qos2_absent_pubrel_not_found() {
    let mut world = World::connected();
    assert_eq!(world.sent(pubrel(7)), ["EmitPubcompNotFound"]);
    assert_eq!(world.phase(7), None);
    assert_eq!(used(&world), (0, 0));
}

#[test]
fn rule_inbound_qos2_absent_pubrel_defer() {
    handed_back(World::connected, &|_| pubrel(7), 1);
}

#[test]
fn rule_inbound_qos2_absent_admission_result_stale() {
    let mut world = World::ended();
    let admission = world.flights[0];
    every_result_is_absorbed(&mut world, &admission, true);
    let mut world = refused();
    let admission = world.flights[0];
    every_result_is_absorbed(&mut world, &admission, false);
}

// Unreachable: a Packet Identifier with no exchange has no operation a
// result could belong to. Whatever is delivered is stale, also under
// the identities of the exchange that ended, and creates nothing.
#[test]
fn rule_inbound_qos2_absent_admission_result_current() {
    let mut world = refused();
    assert_eq!(world.phase(7), None);
    assert!(world.owner.slots.is_empty());
    let admission = world.flights[0];
    every_result_is_absorbed(&mut world, &admission, false);
    assert_eq!(world.phase(7), None);
}

#[test]
fn rule_inbound_qos2_absent_release_result_stale() {
    let mut world = World::ended();
    let release = world.flights[1];
    every_result_is_absorbed(&mut world, &release, true);
}

// Unreachable, for the same reason as the admission result.
#[test]
fn rule_inbound_qos2_absent_release_result_current() {
    let mut world = World::ended();
    assert_eq!(world.phase(7), None);
    assert!(world.owner.slots.is_empty());
    let release = world.flights[1];
    every_result_is_absorbed(&mut world, &release, true);
    assert_eq!(world.phase(7), None);
}

#[test]
fn rule_inbound_qos2_admission_pending_pubrel_close() {
    let mut world = World::admission_pending();
    let in_flight = world.in_flight(7);
    world.applied(pubrel(7));
    assert_eq!(
        world.drain()[0].1,
        Effect::CloseConnection {
            connection: ConnectionGeneration::new(CONN),
            reason: CloseReason::ProtocolError,
        }
    );
    // The admission keeps its operation and its resolution continues.
    assert_eq!(world.phase(7), PENDING);
    assert_eq!(world.in_flight(7), in_flight);
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
}

#[test]
fn rule_inbound_qos2_admission_pending_pubrel_defer() {
    handed_back(World::admission_pending, &|_| pubrel(7), 1);
}

#[test]
fn rule_inbound_qos2_admission_pending_rejected_refuse() {
    let reasons = [
        (
            RejectReason::CapacityExceeded(Resource::PayloadBytes),
            AckReason::QuotaExceeded,
        ),
        (RejectReason::Fenced, AckReason::ImplementationSpecificError),
    ];
    for (rejection, reason) in reasons {
        let mut world = World::admission_pending();
        let admission = world.flights[0];
        world.applied(result(&admission, StoreOutcome::RejectedCertain(rejection)));
        let effects = world.drain();
        assert_eq!(kinds(&effects), ["EmitPubrecRefusal"]);
        assert_eq!(effects[0].1, frame_to(CONN, pubrec(reason)));
        // Nothing was admitted: the Packet Identifier is free again and
        // the lease is given back.
        assert_eq!(world.phase(7), None);
        assert_eq!(used(&world), (0, 0));
    }
}

#[test]
fn rule_inbound_qos2_admission_pending_rejected_defer() {
    handed_back(World::admission_pending, &|w| rejected(&w.flights[0]), 1);
}

#[test]
fn rule_inbound_qos2_admission_pending_unknown_keep() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    world.applied(unknown(&admission));
    assert!(world.outbox().is_empty());
    assert_eq!(world.phase(7), PENDING);
    assert_eq!(
        world.in_flight(7),
        InFlight {
            operation: admission.operation,
            phase: CommandPhase::Indeterminate,
            deadline: admission.deadline,
            answers: Answers::new(admission.effect),
            store_answered: true,
        }
    );
}

// Unreachable in S0, which retires no identity space: the owner stops.
#[test]
fn rule_inbound_qos2_admission_pending_retired_unreachable() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    faulted(&mut world, retired(&admission), CoreFault::ImpossibleInput);
}

#[test]
fn rule_inbound_qos2_admission_pending_admission_result_stale() {
    let mut world = refused();
    let current = world.submit(publish(7));
    let stale = world.flights[0];
    every_result_is_absorbed(&mut world, &stale, false);
    assert_eq!(world.in_flight(7).operation, current.operation);
}

#[test]
fn rule_inbound_qos2_admission_pending_release_result_stale() {
    let mut world = World::ended();
    let current = world.submit(publish(7));
    let stale = world.flights[1];
    every_result_is_absorbed(&mut world, &stale, true);
    assert_eq!(world.in_flight(7).operation, current.operation);
}

// Unreachable: an exchange whose admission is pending submitted no
// release. A commit that claims a release under the operation of the
// admission contradicts its recipe.
#[test]
fn rule_inbound_qos2_admission_pending_release_result_current() {
    let mut world = World::admission_pending();
    assert_eq!(world.flights.len(), 1);
    let admission = world.flights[0];
    let CommitFacts::PublicationAdmitted { exchange, .. } = admission.facts else {
        panic!("an admission")
    };
    let claim = StoreOutcome::Committed(CommitFacts::InboundReleased { exchange });
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, result(&admission, claim), fault);
}

#[test]
fn rule_inbound_qos2_await_pubrel_release_result_stale() {
    let mut world = World::ended();
    let current = world.submit(publish(7));
    assert_eq!(world.sent(committed(&current)), ["EmitPubrec"]);
    let stale = world.flights[1];
    every_result_is_absorbed(&mut world, &stale, true);
    assert_eq!(world.phase(7), AWAIT);
}

// Unreachable: an exchange that awaits its PUBREL has no operation in
// flight, so no release result is current.
#[test]
fn rule_inbound_qos2_await_pubrel_release_result_current() {
    let mut world = World::await_pubrel();
    assert_eq!(world.owner.slots.len(), 1);
    assert_eq!(world.owner.slots[0].in_flight(), None);
    let admission = world.flights[0];
    let CommitFacts::PublicationAdmitted { exchange, .. } = admission.facts else {
        panic!("an admission")
    };
    // A release claimed under the operation of the admission
    // contradicts what that operation committed.
    let claim = StoreOutcome::Committed(CommitFacts::InboundReleased { exchange });
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, result(&admission, claim), fault);
    assert_eq!(world.phase(7), AWAIT);
}

#[test]
fn rule_inbound_qos2_await_pubrel_admission_result_repeat() {
    let mut world = World::await_pubrel();
    let admission = world.flights[0];
    absorbed(&mut world, committed(&admission));
    absorbed(&mut world, retired(&admission));
    assert_eq!(world.phase(7), AWAIT);
}

#[test]
fn rule_inbound_qos2_await_pubrel_admission_result_rejected_stale() {
    let mut world = refused();
    let current = world.submit(publish(7));
    assert_eq!(world.sent(committed(&current)), ["EmitPubrec"]);
    let stale = world.flights[0];
    absorbed(&mut world, rejected(&stale));
    assert_eq!(world.phase(7), AWAIT);
}

#[test]
fn rule_inbound_qos2_await_pubrel_admission_result_contradiction() {
    let mut world = World::await_pubrel();
    let admission = world.flights[0];
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, rejected(&admission), fault);
}

#[test]
fn rule_inbound_qos2_release_pending_publish_close() {
    let mut world = World::release_pending();
    let in_flight = world.in_flight(7);
    world.applied(publish(7));
    assert_eq!(
        world.drain()[0].1,
        Effect::CloseConnection {
            connection: ConnectionGeneration::new(CONN),
            reason: CloseReason::ProtocolError,
        }
    );
    // The release continues.
    assert_eq!(world.phase(7), RELEASING);
    assert_eq!(world.in_flight(7), in_flight);
    assert_eq!(world.flights.len(), 2);
}

#[test]
fn rule_inbound_qos2_release_pending_publish_defer() {
    handed_back(World::release_pending, &|_| publish(7), 1);
}

#[test]
fn rule_inbound_qos2_release_pending_pubrel_replay() {
    let mut world = World::release_pending();
    absorbed(&mut world, pubrel(7));
    assert_eq!(world.in_flight(7).operation, world.flights[1].operation);
}

#[test]
fn rule_inbound_qos2_release_pending_admission_result_repeat() {
    let mut world = World::release_pending();
    let admission = world.flights[0];
    for input in [
        committed(&admission),
        unknown(&admission),
        retired(&admission),
    ] {
        absorbed(&mut world, input);
    }
    assert_eq!(world.phase(7), RELEASING);
}

#[test]
fn rule_inbound_qos2_release_pending_admission_result_rejected_stale() {
    let mut world = refused();
    let current = world.submit(publish(7));
    assert_eq!(world.sent(committed(&current)), ["EmitPubrec"]);
    let _ = world.submit(pubrel(7));
    let stale = world.flights[0];
    absorbed(&mut world, rejected(&stale));
    assert_eq!(world.phase(7), RELEASING);
}

#[test]
fn rule_inbound_qos2_release_pending_admission_result_contradiction() {
    let mut world = World::release_pending();
    let admission = world.flights[0];
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, rejected(&admission), fault);
}

#[test]
fn rule_inbound_qos2_release_pending_rejected_prepare_again() {
    let mut world = World::release_pending();
    let refused = world.flights[1];
    // The fence keeps the release; its deadline, a resolution delay
    // later, issues it again (ADR 0071, section 4).
    world.applied(fenced(&refused));
    let kept = world.drain();
    assert_eq!(kinds(&kept), ["ArmDeadline"]);
    let (_, Effect::ArmDeadline { token, after }) = &kept[0] else {
        panic!("a deadline")
    };
    assert_eq!(*after, LogicalDuration::new(5));
    let again = world.submit(deadline(*token));
    // Another operation for the same exchange.
    assert_ne!(again.operation, refused.operation);
    assert_eq!(again.facts, refused.facts);
    assert_eq!(world.phase(7), RELEASING);
    assert_eq!(world.in_flight(7).operation, again.operation);
    assert_eq!(used(&world), (0, 1));
    assert_eq!(world.sent(committed(&again)), ["EmitPubcomp"]);
}

#[test]
fn rule_inbound_qos2_release_pending_rejected_defer() {
    // The fence arms the deadline of the release's reissue: one slot.
    handed_back(World::release_pending, &|w| fenced(&w.flights[1]), 1);
}

#[test]
fn rule_inbound_qos2_release_pending_unknown_keep() {
    let mut world = World::release_pending();
    let release = world.flights[1];
    world.applied(unknown(&release));
    assert!(world.outbox().is_empty());
    assert_eq!(world.phase(7), RELEASING);
    assert_eq!(
        world.in_flight(7),
        InFlight {
            operation: release.operation,
            phase: CommandPhase::Indeterminate,
            deadline: release.deadline,
            answers: Answers::new(release.effect),
            store_answered: true,
        }
    );
}

// Unreachable in S0, which retires no identity space: the owner stops.
#[test]
fn rule_inbound_qos2_release_pending_retired_unreachable() {
    let mut world = World::release_pending();
    let release = world.flights[1];
    faulted(&mut world, retired(&release), CoreFault::ImpossibleInput);
}

#[test]
fn rule_inbound_qos2_release_pending_release_result_stale() {
    let mut world = World::release_pending();
    let stale = world.flights[1];
    world.applied(fenced(&stale));
    let kept = world.drain();
    assert_eq!(kinds(&kept), ["ArmDeadline"]);
    let (_, Effect::ArmDeadline { token, after }) = &kept[0] else {
        panic!("a deadline")
    };
    assert_eq!(*after, LogicalDuration::new(5));
    let current = world.submit(deadline(*token));
    every_result_is_absorbed(&mut world, &stale, false);
    assert_eq!(world.in_flight(7).operation, current.operation);
}

// ----- The unknown outcome on a live process (ADR 0001) -----

#[test]
fn a_deadline_starts_a_resolution_and_arms_the_next_deadline() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    assert_eq!(
        world.step(deadline(admission.deadline)),
        StepOutcome::Applied {
            work_used: WorkUnits::new(1),
            progress: Progress::WaitingForEffects,
        }
    );
    let first = world.drain();
    assert_eq!(kinds(&first), ["ResolveAndFence", "ArmDeadline"]);
    assert_eq!(
        first[0].1,
        Effect::ResolveAndFence {
            operation: admission.operation,
        }
    );
    let Effect::ArmDeadline { token, .. } = first[1].1 else {
        panic!("a deadline")
    };
    assert_ne!(token, admission.deadline);
    assert_eq!(
        world.in_flight(7),
        InFlight {
            operation: admission.operation,
            phase: CommandPhase::Indeterminate,
            deadline: token,
            answers: Answers::new(admission.effect).with(first[0].0),
            store_answered: false,
        }
    );
    // The deadline that was replaced is stale.
    absorbed(&mut world, deadline(admission.deadline));
    // The next one starts another resolution, under a new effect
    // identity, and arms a third.
    world.applied(deadline(token));
    let second = world.drain();
    assert_eq!(kinds(&second), ["ResolveAndFence", "ArmDeadline"]);
    assert_eq!(second[0].1, first[0].1);
    assert_ne!(second[0].0, first[0].0);
    assert_ne!(second[1].1, first[1].1);
}

// command.prepared.submit.defer: a submission whose slots are missing
// is handed back before the command exists.
#[test]
fn rule_command_prepared_submit_defer() {
    handed_back(World::connected, &|_| publish(7), 2);
}

// command.submitted.timeout.defer
#[test]
fn rule_command_submitted_timeout_defer() {
    handed_back(
        World::admission_pending,
        &|w| deadline(w.flights[0].deadline),
        2,
    );
    handed_back(
        World::release_pending,
        &|w| deadline(w.flights[1].deadline),
        2,
    );
}

// command.indeterminate.timeout.defer
#[test]
fn rule_command_indeterminate_timeout_defer() {
    let indeterminate = || {
        let mut world = World::admission_pending();
        world.applied(unknown(&world.flights[0]));
        world
    };
    handed_back(indeterminate, &|w| deadline(w.flights[0].deadline), 2);
}

#[test]
fn a_deadline_of_a_resolved_operation_is_stale() {
    let mut world = World::await_pubrel();
    let admission = world.flights[0];
    absorbed(&mut world, deadline(admission.deadline));
    let mut world = World::ended();
    for flight in world.flights.clone() {
        absorbed(&mut world, deadline(flight.deadline));
    }
}

#[test]
fn a_deadline_that_was_never_armed_is_a_fault() {
    let mut world = World::admission_pending();
    let next = world.owner.counters.deadline.expect("far from the end");
    faulted(&mut world, deadline(next), CoreFault::ImpossibleInput);
}

// P1-02b: the result is lost and the process lives. The second
// resolution finds the commit, and the unknown answer of the first,
// delivered afterwards, replaces nothing (DEM-MU-05).
#[test]
fn p1_02b_an_unknown_outcome_is_resolved_without_a_crash() {
    let mut world = World::connected();
    let admission = world.submit(publish(7));
    // The first deadline fires; the answer of its resolution is held.
    world.applied(deadline(admission.deadline));
    let first = world.drain();
    let held = Input::StoreResult {
        effect: first[0].0,
        operation: admission.operation,
        reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
    };
    let Effect::ArmDeadline { token: second, .. } = first[1].1 else {
        panic!("a deadline")
    };
    // The command commits and its result is dropped. The second
    // deadline fires and its resolution reports the commit.
    world.applied(deadline(second));
    let resolution = world.drain();
    assert_eq!(kinds(&resolution), ["ResolveAndFence", "ArmDeadline"]);
    world.applied(Input::StoreResult {
        effect: resolution[0].0,
        operation: admission.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
    });
    let answer = world.drain();
    assert_eq!(kinds(&answer), ["EmitPubrec"]);
    assert_eq!(answer[0].1, frame_to(CONN, pubrec(AckReason::Success)));
    assert_eq!(world.phase(7), AWAIT);
    // The held answer arrives: knowledge stays committed, no effect
    // and no frame follow. The third deadline is stale.
    absorbed(&mut world, held);
    let Effect::ArmDeadline { token: third, .. } = resolution[1].1 else {
        panic!("a deadline")
    };
    absorbed(&mut world, deadline(third));
    // PUBREL, release, PUBCOMP.
    let release = world.submit(pubrel(7));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    assert_eq!(world.phase(7), None);
    assert_eq!(world.flights.len(), 2, "one admission, one release");
}

// P1-02: the admission commits, its result is lost and the broker
// crashes. The next run finds the exchange in the durable data,
// answers the replayed PUBLISH with PUBREC without a second
// admission, and terminates the exchange.
#[test]
fn p1_02_an_admission_whose_result_was_lost_is_found_after_a_crash() {
    let mut before = World::connected();
    let admission = before.submit(publish(7));
    // No PUBREC before the crash: the commit was never reported.
    assert!(before.outbox().is_empty());
    assert_eq!(before.phase(7), PENDING);
    let CommitFacts::PublicationAdmitted {
        publication,
        exchange,
    } = admission.facts
    else {
        panic!("an admission")
    };

    // The next run epoch reads what the store kept.
    let mut facts = fixture(EPOCH + 1);
    facts.push(RecoveredFact::InboundExchange {
        exchange,
        packet_id: packet_id(7),
        publication,
        phase: InboundPhase::AwaitPubrel,
        digest: says(b"payload"),
    });
    facts.push(RecoveredFact::Operation {
        operation: admission.operation,
        knowledge: Knowledge::Committed(admission.facts),
    });
    let mut world = World::cold(EPOCH + 1, CAPACITY);
    world.applied(page(&facts, true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    assert_eq!(world.phase(7), AWAIT);
    assert_eq!(
        world.owner.exchange(SessionId::new(PRODUCER), packet_id(7)),
        Some((exchange, ExchangePhase::AwaitPubrel))
    );

    // The client resumes the exchange: PUBREC, and no admission.
    world.applied(publish(7));
    let answer = world.drain();
    assert_eq!(kinds(&answer), ["EmitPubrec"]);
    assert_eq!(answer[0].1, frame_to(CONN, pubrec(AckReason::Success)));
    let release = world.submit(pubrel(7));
    assert_eq!(release.facts, CommitFacts::InboundReleased { exchange });
    assert_eq!(release.operation.epoch(), RunEpoch::new(EPOCH + 1));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    assert_eq!(world.phase(7), None);
    assert_eq!(world.flights, [release], "no admission in the second run");
    // A new exchange of the session never repeats the generation.
    let _ = world.submit(publish(7));
    let (next, _) = world
        .owner
        .exchange(SessionId::new(PRODUCER), packet_id(7))
        .expect("an exchange");
    assert!(next.generation > exchange.generation);
}

// ----- Admission: recipe, limits and credits -----

#[test]
fn an_admission_freezes_a_recipe_from_the_recovered_routes_and_limits() {
    let mut world = World::connected();
    world.applied(publish(7));
    let effects = world.drain();
    let (_, Effect::Persist { command }) = &effects[0] else {
        panic!("a command")
    };
    let incarnation = StoreIncarnation::new(INCARNATION);
    let epoch = RunEpoch::new(EPOCH);
    let owner = LogicalOwnerId::new(4);
    let publication = PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(1));
    let target = |session: u64, index: u32| Target {
        session: SessionId::new(session),
        session_revision: Revision::new(session + 10),
        delivery: DeliveryId { publication, index },
        effective_qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
    };
    let expected = Recipe::AdmitPublication(AdmitPublication {
        operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(1)),
        request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(1)),
        publication,
        source: Source {
            session: SessionId::new(PRODUCER),
            session_revision: Revision::new(11),
            packet_id: packet_id(7),
            exchange: ExchangeId {
                session: SessionId::new(PRODUCER),
                generation: ExchangeGeneration::new((EPOCH << 32) | 1),
            },
        },
        route_revision: Revision::new(3),
        qos: Qos::ExactlyOnce,
        retain: false,
        topic: bytes(b"p1/example"),
        payload: PayloadRef {
            id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(1)),
            length: PayloadBytes::new(7),
        },
        costs: Costs {
            payload_bytes: PayloadBytes::new(7),
            references: References::new(2),
            exchange_slots: ExchangeSlots::new(1),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: crate::contract::command::TargetVec::from_slice(&[target(2, 0), target(3, 1)], 2)
            .expect("fits"),
    });
    assert_eq!(command.recipe.get(), &expected);
    assert_eq!(command.payload, Some(bytes(b"payload")));
    assert_eq!(command.digest, Some(says(b"payload")));
}

/// A PUBLISH of the producer with its place in the order of its
/// connection.
fn ordered(connection: u64, raw: u16, qos: Qos, order: u64) -> Input {
    let Input::Packet { packet, .. } = publish_with(connection, raw, qos, b"payload") else {
        panic!("a packet")
    };
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: order,
        packet,
    }
}

/// The acknowledgements among `effects`, in the order they were made
/// eligible: their kind, their Packet Identifier and their connection.
fn answered(effects: &[(EffectId, Effect)]) -> Vec<(&'static str, u16, u64)> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Puback { packet_id, .. },
                ..
            } => Some(("PUBACK", packet_id.get(), connection.generation.get())),
            Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Pubrec { packet_id, reason },
                ..
            } => Some((
                if *reason == AckReason::Success {
                    "PUBREC"
                } else {
                    "PUBREC refusal"
                },
                packet_id.get(),
                connection.generation.get(),
            )),
            _ => None,
        })
        .collect()
}

const fn answer_of(qos: Qos) -> &'static str {
    match qos {
        Qos::AtLeastOnce => "PUBACK",
        _ => "PUBREC",
    }
}

/// Record 0050: the acknowledgement of a publication waits for those
/// of the publications its connection sent before it. Here the result
/// of the later admission is applied first: nothing leaves, and the
/// result of the earlier one releases both, in the order of reception.
#[test]
fn an_acknowledgement_waits_for_those_of_earlier_publications_of_its_connection() {
    use Qos::{AtLeastOnce, ExactlyOnce};
    for (first, second) in [
        (ExactlyOnce, ExactlyOnce),
        (AtLeastOnce, AtLeastOnce),
        (ExactlyOnce, AtLeastOnce),
        (AtLeastOnce, ExactlyOnce),
    ] {
        let mut world = World::connected();
        let earlier = world.submit(ordered(CONN, 7, first, 1));
        let later = world.submit(ordered(CONN, 8, second, 2));
        assert!(
            world.sent(committed(&later)).is_empty(),
            "{first:?} then {second:?}: an acknowledgement overtook an earlier publication"
        );
        if second == ExactlyOnce {
            assert_eq!(
                world.phase(8),
                Some(ExchangePhase::AnswerHeld),
                "{first:?} then {second:?}"
            );
        }
        world.applied(committed(&earlier));
        assert_eq!(
            answered(&world.drain()),
            [(answer_of(first), 7, CONN), (answer_of(second), 8, CONN)],
            "{first:?} then {second:?}"
        );
        if second == ExactlyOnce {
            assert_eq!(world.phase(8), AWAIT, "{first:?} then {second:?}");
            let release = world.submit(pubrel(8));
            assert_eq!(
                world.sent(committed(&release)),
                ["EmitPubcomp"],
                "{first:?} then {second:?}"
            );
        }
    }
}

/// The transitions of a held answer are applied entirely or handed
/// back intact, like every other: the one that holds publishes
/// nothing, the one that releases publishes two frames.
#[test]
fn holding_and_releasing_an_answer_reserve_before_mutating() {
    fn two_pending() -> World {
        let mut world = World::connected();
        let _ = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
        let _ = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
        world
    }
    fn later_held() -> World {
        let mut world = two_pending();
        let later = world.flights[1];
        assert!(world.sent(committed(&later)).is_empty());
        world
    }
    handed_back(two_pending, &|world| committed(&world.flights[1]), 0);
    handed_back(later_held, &|world| committed(&world.flights[0]), 2);
}

/// One held answer leaves with each transition: the result of the
/// earliest admission releases the next, and the receipt of each
/// acknowledgement written releases the one after it.
#[test]
fn held_acknowledgements_leave_one_after_the_other_with_the_receipts() {
    for qos in [Qos::ExactlyOnce, Qos::AtLeastOnce] {
        // Three exchanges at once: one more than the fixture allows.
        let roomy = OwnerConfig {
            max_exchanges: bound(3),
            max_deliveries: bound(3),
            session_qos2_exchanges: NonZeroU32::MAX,
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(32 + 3 * TOPIC_BYTES),
            ..config()
        };
        let mut world = World::with(roomy, EPOCH, CAPACITY);
        world.applied(page(&fixture(EPOCH), true));
        assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
        let first = world.submit(ordered(CONN, 7, qos, 1));
        let second = world.submit(ordered(CONN, 8, qos, 2));
        let third = world.submit(ordered(CONN, 9, qos, 3));
        assert!(world.sent(committed(&third)).is_empty(), "{qos:?}");
        assert!(world.sent(committed(&second)).is_empty(), "{qos:?}");
        world.applied(committed(&first));
        let effects = world.drain();
        let kind = answer_of(qos);
        assert_eq!(
            answered(&effects),
            [(kind, 7, CONN), (kind, 8, CONN)],
            "{qos:?}"
        );
        world.applied(written(&effects[0]));
        assert_eq!(answered(&world.drain()), [(kind, 9, CONN)], "{qos:?}");
    }
}

/// A refusal waits like an acceptance, and then ends its exchange.
#[test]
fn a_held_refusal_leaves_in_its_turn_and_ends_its_exchange() {
    let mut world = World::connected();
    let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(rejected(&later)).is_empty());
    world.applied(committed(&earlier));
    assert_eq!(
        answered(&world.drain()),
        [("PUBREC", 7, CONN), ("PUBREC refusal", 8, CONN)]
    );
    assert_eq!(world.phase(8), None, "the refused exchange is over");
    assert_eq!(world.phase(7), AWAIT);
    // The same with the refusal in front: it holds the acceptance.
    let mut world = World::connected();
    let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    world.applied(rejected(&earlier));
    assert_eq!(
        answered(&world.drain()),
        [("PUBREC refusal", 7, CONN), ("PUBREC", 8, CONN)]
    );
    assert_eq!((world.phase(7), world.phase(8)), (None, AWAIT));
}

/// A refusal that lets another one go ends two exchanges in one step. Whichever
/// comes first, the larger index goes first: the next exchange takes the smaller
/// one, and the operations are remembered in that order (`Released::first`).
#[test]
fn two_refusals_in_one_step_end_the_larger_index_first() {
    let indexes = |world: &World| {
        [7, 8].map(|raw| {
            let session = SessionId::new(PRODUCER);
            (world.owner.slot_of(session, packet_id(raw))).expect("an exchange")
        })
    };
    let wide = OwnerConfig {
        max_exchanges: bound(4),
        max_deliveries: bound(4),
        session_qos2_exchanges: bound(4),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(4 * (64 + TOPIC_BYTES)),
        ..config()
    };
    for swapped in [false, true] {
        let mut world = World::with(wide, EPOCH, CAPACITY);
        world.applied(page(&fixture(EPOCH), true));
        world.applied(connect(CONN, b"p1-producer"));
        let _ = world.drain();
        let [first, second] = [5, 6].map(|raw| {
            let order = u64::from(raw);
            world.submit(ordered(CONN, raw, Qos::ExactlyOnce, order))
        });
        // It stays, so that the places given back are remembered.
        let _stays = world.submit(ordered(CONN, 9, Qos::ExactlyOnce, 20));
        // The place given back last is taken first.
        let (one, two) = if swapped {
            (first, second)
        } else {
            (second, first)
        };
        for flight in [&one, &two] {
            world.applied(rejected(flight));
        }
        let _ = world.drain();
        let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 7));
        let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 8));
        let [of_earlier, of_later] = indexes(&world);
        assert_eq!(of_earlier > of_later, swapped);
        assert!(world.sent(rejected(&later)).is_empty());
        world.applied(rejected(&earlier));
        assert_eq!(
            answered(&world.drain()),
            [("PUBREC refusal", 7, CONN), ("PUBREC refusal", 8, CONN)]
        );
        let finished = world.snapshot().finished;
        let last: Vec<_> = (finished.iter().rev().take(2))
            .map(|done| done.operation)
            .collect();
        let [smaller, larger] = if swapped {
            [&later, &earlier]
        } else {
            [&earlier, &later]
        };
        assert_eq!(last, [smaller, larger].map(|flight| flight.operation));
        let _ = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 30));
        let index = world.owner.slot_of(SessionId::new(PRODUCER), packet_id(7));
        assert_eq!(index, Some(of_earlier.min(of_later)), "the smaller place");
    }
}

/// A held answer does not outlive its connection: a held PUBREC that
/// accepts leaves the exchange waiting for PUBREL, a held PUBACK ends
/// its exchange, as a result applied without a connection does.
#[test]
fn a_held_acknowledgement_ends_with_its_connection() {
    let mut world = World::connected();
    let _earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    world.applied(transport_closed(CONN));
    assert!(answered(&world.drain()).is_empty());
    assert_eq!(world.phase(8), AWAIT);
    assert_eq!(world.phase(7), Some(ExchangePhase::AdmissionPending));

    let mut world = World::connected();
    let _earlier = world.submit(ordered(CONN, 7, Qos::AtLeastOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::AtLeastOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    let before = world.owner.slots.len();
    world.applied(transport_closed(CONN));
    assert!(answered(&world.drain()).is_empty());
    assert_eq!(world.owner.slots.len(), before - 1, "the held PUBACK ended");
}

/// Record 0061: one session holds a bounded number of exchanges,
/// across its connections. At the bound, a new publication waits while
/// the owner itself is ending one of them; when every one awaits a
/// PUBREL, only the client can end one and its connection is closed.
/// A PUBLISH received again, another session and a PUBREL are served.
#[test]
fn a_session_holds_a_bounded_number_of_exchanges_across_its_connections() {
    let pubrel_on = |connection: u64, raw: u16| Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 9,
        packet: InboundPacket::Pubrel {
            packet_id: packet_id(raw),
        },
    };
    let bounded = OwnerConfig {
        max_exchanges: bound(8),
        max_deliveries: bound(8),
        session_qos2_exchanges: bound(2),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(64 + 8 * TOPIC_BYTES),
        ..config()
    };
    let mut world = World::with(bounded, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);

    // A first connection leaves one exchange at PUBREC.
    let first = world.submit(ordered(CONN, 1, Qos::ExactlyOnce, 1));
    assert_eq!(world.sent(committed(&first)), ["EmitPubrec"]);
    assert!(world.sent(transport_closed(CONN)).is_empty());
    assert_eq!(world.sent(connect(11, b"p1-producer")), ["EmitConnack"]);

    // The second exchange is being admitted: a third waits for it and
    // is handed back intact.
    let second = world.submit(ordered(11, 2, Qos::ExactlyOnce, 1));
    let before = world.snapshot();
    let outcome = world.step(ordered(11, 3, Qos::ExactlyOnce, 2));
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(input, ordered(11, 3, Qos::ExactlyOnce, 2));
    assert_eq!(
        need,
        CapacityNeed {
            resource: Resource::ExchangeSlots,
            amount: 1,
            wake: WakeCondition::ResourceReleased,
        }
    );
    assert_eq!(world.snapshot(), before);
    assert_eq!(world.sent(committed(&second)), ["EmitPubrec"]);
    assert_eq!(used(&world), (0, 2));

    // A QoS 1 exchange ends by the owner's own PUBACK: it is not
    // counted, and is admitted while the session holds its bound.
    let at_least_once = world.submit(ordered(11, 4, Qos::AtLeastOnce, 2));
    world.applied(committed(&at_least_once));
    let puback = world.drain();
    assert_eq!(kinds(&puback), ["EmitPuback"]);
    assert_eq!(world.owner.slots.leases.held(), 3);
    world.applied(written(&puback[0]));
    assert_eq!(
        world.owner.slots.leases.held(),
        2,
        "the QoS 1 exchange ended"
    );

    // Both await their PUBREL. A PUBLISH received again is answered;
    // another session is admitted: the table has room.
    assert_eq!(
        world.sent(ordered(11, 1, Qos::ExactlyOnce, 3)),
        ["EmitPubrec"]
    );
    assert_eq!(world.sent(connect(12, b"p1-b")), ["EmitConnack"]);
    let other = world.submit(ordered(12, 1, Qos::ExactlyOnce, 1));
    assert_eq!(world.sent(committed(&other)), ["EmitPubrec"]);

    // A new publication of the session that holds its bound: only the
    // client can make room, and the connection is closed. Nothing of
    // the session is lost.
    let effects = {
        world.applied(ordered(11, 3, Qos::ExactlyOnce, 4));
        world.drain()
    };
    assert_eq!(kinds(&effects), ["CloseConnection"]);
    assert_eq!(
        effects[0].1,
        Effect::CloseConnection {
            connection: ConnectionGeneration::new(11),
            reason: CloseReason::CapacityExceeded,
        }
    );
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    assert_eq!(world.owner.slots.leases.held(), 3);
    assert_eq!(world.phase(3), None);

    // The client comes back and completes one exchange: it publishes
    // again.
    assert_eq!(world.sent(connect(13, b"p1-producer")), ["EmitConnack"]);
    let release = world.submit(pubrel_on(13, 1));
    // While the release is in flight the publication waits.
    assert!(matches!(
        world.step(ordered(13, 3, Qos::ExactlyOnce, 10)),
        StepOutcome::NeedCapacity { .. }
    ));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    let again = world.submit(ordered(13, 3, Qos::ExactlyOnce, 10));
    assert_eq!(world.sent(committed(&again)), ["EmitPubrec"]);
    assert_eq!(used(&world), (0, 3));
}

/// Record 0061: an exchange holds the bytes of its payload until the store
/// has answered; an answer sent again changes nothing of its lease.
#[test]
fn an_exchange_that_awaits_its_pubrel_holds_no_payload() {
    // Its answer was held behind an earlier one, then left.
    let mut world = World::connected();
    let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert_eq!(used(&world), (34, 2));
    assert!(world.sent(committed(&later)).is_empty());
    assert_eq!(used(&world), (17, 2), "a held answer holds no payload");
    world.applied(committed(&earlier));
    assert_eq!(
        answered(&world.drain()),
        [("PUBREC", 7, CONN), ("PUBREC", 8, CONN)]
    );
    assert_eq!(used(&world), (0, 2));
    let leases: Vec<LeaseKey> = world.owner.slots.values().map(|s| s.lease).collect();
    // The PUBREC sent again: the same leases.
    assert_eq!(
        world.sent(ordered(CONN, 7, Qos::ExactlyOnce, 3)),
        ["EmitPubrec"]
    );
    let after: Vec<LeaseKey> = world.owner.slots.values().map(|s| s.lease).collect();
    assert_eq!(after, leases);
    assert!(
        leases
            .iter()
            .all(|lease| world.owner.slots.leases.holds(*lease))
    );

    // Its held answer ended with its connection.
    let mut world = World::connected();
    let _earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    world.applied(transport_closed(CONN));
    assert_eq!(world.phase(8), AWAIT);
    // The admission still pending keeps its seven bytes.
    assert_eq!(used(&world), (17, 2));
}

/// The PUBACK of a publication, accepted or refused, may wait for a client
/// that reads nothing: its exchange holds a place then, and no payload.
#[test]
fn an_exchange_whose_puback_is_not_written_holds_no_payload() {
    for answer in [committed, rejected] {
        let mut world = World::connected();
        let flight = world.submit(ordered(CONN, 7, Qos::AtLeastOnce, 1));
        assert_eq!(used(&world), (17, 1));
        world.applied(answer(&flight));
        let puback = world.drain();
        assert_eq!(kinds(&puback), ["EmitPuback"]);
        assert_eq!(used(&world), (0, 1));
        world.applied(written(&puback[0]));
        assert_eq!(used(&world), (0, 0));
    }
}

/// Only publications of the same connection precede one another: an
/// admission still pending from a connection that was replaced does
/// not hold the acknowledgements of the new one.
#[test]
fn a_publication_of_a_replaced_connection_holds_no_acknowledgement() {
    let mut world = World::connected();
    let _old = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 5));
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    let new = world.submit(ordered(11, 8, Qos::ExactlyOnce, 1));
    world.applied(committed(&new));
    assert_eq!(answered(&world.drain()), [("PUBREC", 8, 11)]);
}

/// A PUBLISH received again on the same connection keeps the place of its
/// first reception: the answers it preceded still wait for it.
#[test]
fn a_publish_received_again_keeps_the_place_of_its_first_reception() {
    let mut world = World::connected();
    let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    world.applied(ordered(CONN, 7, Qos::ExactlyOnce, 3));
    assert!(answered(&world.drain()).is_empty());
    world.applied(committed(&earlier));
    assert_eq!(
        answered(&world.drain()),
        [("PUBREC", 7, CONN), ("PUBREC", 8, CONN)]
    );
}

/// A session that resumes sends its unacknowledged publications again,
/// in order. The PUBREC of one whose admission is already committed
/// waits for the answer of the one sent again before it.
#[test]
fn a_pubrec_sent_again_waits_for_the_publications_sent_again_before_it() {
    let resumed = || {
        let mut world = World::connected();
        let earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
        let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
        assert!(world.sent(committed(&later)).is_empty());
        assert_eq!(
            world.sent(connect(11, b"p1-producer")),
            ["CloseConnection", "EmitConnack"]
        );
        assert_eq!(world.phase(8), AWAIT);
        assert!(world.sent(ordered(11, 7, Qos::ExactlyOnce, 1)).is_empty());
        assert!(
            world.sent(ordered(11, 8, Qos::ExactlyOnce, 2)).is_empty(),
            "the PUBREC sent again overtook an earlier publication"
        );
        (world, earlier)
    };
    let (mut world, earlier) = resumed();
    world.applied(committed(&earlier));
    assert_eq!(
        answered(&world.drain()),
        [("PUBREC", 7, 11), ("PUBREC", 8, 11)]
    );
    // The client may hold a PUBREC of an earlier copy: its PUBREL is
    // served while the PUBREC sent again is held, which then never
    // leaves.
    let (mut world, earlier) = resumed();
    let release = world.submit(Input::Packet {
        connection: ConnectionGeneration::new(11),
        ingress_order: 3,
        packet: InboundPacket::Pubrel {
            packet_id: packet_id(8),
        },
    });
    world.applied(committed(&earlier));
    assert_eq!(answered(&world.drain()), [("PUBREC", 7, 11)]);
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
}

/// A PUBREL for an exchange whose first PUBREC is held answers nothing
/// the client can have received: it is the protocol error it is while
/// the admission is pending.
#[test]
fn a_pubrel_for_a_held_first_pubrec_is_a_protocol_error() {
    let mut world = World::connected();
    let _earlier = world.submit(ordered(CONN, 7, Qos::ExactlyOnce, 1));
    let later = world.submit(ordered(CONN, 8, Qos::ExactlyOnce, 2));
    assert!(world.sent(committed(&later)).is_empty());
    assert_eq!(world.sent(pubrel(8)), ["CloseConnection"]);
}

/// A PUBLISH of the producer on a topic no subscription matches.
fn unmatched(raw: u16, qos: Qos, retain: bool) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/exampl"),
            qos,
            retain,
            dup: false,
            packet_id: Some(packet_id(raw)),
            payload: bytes(b"payload"),
        },
    }
}

/// Record 0049: the PUBACK of a publication the broker accepted and
/// gave to no subscriber says "No matching subscribers". One with a
/// target keeps the plain success (every other test of this module),
/// and so does a PUBREC, with or without a target, at the commit and
/// when it is sent again: the reference broker sends no other.
///
/// The PUBACK waits for the store only if the message is retained.
#[test]
fn an_admitted_publication_without_a_target_is_acknowledged_as_matching_no_subscription() {
    let mut world = World::connected();
    let admission = world.submit(unmatched(7, Qos::ExactlyOnce, false));
    world.applied(committed(&admission));
    let plain_pubrec = frame_to(CONN, pubrec(AckReason::Success));
    assert_eq!(world.drain()[0].1, plain_pubrec);
    assert_eq!(world.phase(7), AWAIT);
    world.applied(unmatched(7, Qos::ExactlyOnce, false));
    assert_eq!(world.drain()[0].1, plain_pubrec);
    let release = world.submit(pubrel(7));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);

    for retained in [false, true] {
        let mut world = World::connected();
        world.owner.lifecycle_enabled = true;
        let message = unmatched(8, Qos::AtLeastOnce, retained);
        if retained {
            world.applied(message);
            let admission = world.submitted();
            world.applied(committed(&admission));
        } else {
            world.applied(message);
        }
        let effects = world.drain();
        let Effect::EmitFrame { frame, .. } = effects[0].1 else {
            panic!("a frame")
        };
        assert_eq!(
            frame,
            OutboundFrame::Puback {
                packet_id: packet_id(8),
                reason: PubackReason::NoMatchingSubscribers
            }
        );
    }
}

/// A refusal stays a refusal whatever the targets: the reason of a
/// rejected admission without a target is that of its rejection.
#[test]
fn a_refused_publication_without_a_target_keeps_the_reason_of_its_rejection() {
    let mut world = World::connected();
    let admission = world.submit(unmatched(7, Qos::ExactlyOnce, false));
    world.applied(rejected(&admission));
    assert_eq!(
        world.drain()[0].1,
        frame_to(CONN, pubrec(AckReason::QuotaExceeded))
    );
}

#[test]
fn a_topic_without_a_route_is_admitted_with_no_target() {
    let mut world = World::connected();
    world.applied(Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/exampl"),
            qos: Qos::ExactlyOnce,
            retain: false,
            dup: true,
            packet_id: Some(packet_id(7)),
            payload: bytes(b""),
        },
    });
    let effects = world.drain();
    let (_, Effect::Persist { command }) = &effects[0] else {
        panic!("a command")
    };
    let Recipe::AdmitPublication(admit) = command.recipe.get() else {
        panic!("an admission")
    };
    assert!(admit.targets.is_empty());
    assert_eq!(admit.costs.references, References::ZERO);
    assert_eq!(admit.costs.payload_bytes, PayloadBytes::ZERO);
    assert_eq!(used(&world), (9, 1), "its topic");
}

#[test]
fn an_admission_waits_for_the_credits_of_its_owner() {
    let need = |resource, amount| CapacityNeed {
        resource,
        amount,
        wake: WakeCondition::ResourceReleased,
    };
    // Bytes: 46 for the owner, 17 for each exchange, its topic included.
    let mut world = World::connected();
    let first = world.submit(publish(7));
    let _ = world.submit(publish_with(CONN, 8, Qos::ExactlyOnce, b"abc"));
    let before = world.snapshot();
    assert_eq!(
        world.step(publish(9)),
        StepOutcome::NeedCapacity {
            input: publish(9),
            need: need(Resource::PayloadBytes, 1),
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(world.snapshot(), before);
    // Exchange slots: two for the owner.
    let small = || publish_with(CONN, 9, Qos::ExactlyOnce, b"a");
    assert_eq!(
        world.step(small()),
        StepOutcome::NeedCapacity {
            input: small(),
            need: need(Resource::ExchangeSlots, 1),
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(world.snapshot(), before);
    // The end of an exchange is the release that was waited for.
    assert_eq!(world.sent(rejected(&first)), ["EmitPubrecRefusal"]);
    let _ = world.submit(publish(9));
    assert_eq!(used(&world), (30, 2));
}

/// A publication holds all that its packet carries while the store has not
/// answered: one byte of payload with a topic and 60 KiB of properties counts
/// them, at QoS 1 and 2 in the account of the publications, retained at QoS 0
/// in the room of the list. The third finds no room, and enters once an answer
/// gives it. What the store counts for each is its payload.
#[test]
fn a_publication_counts_its_topic_and_its_properties() {
    use crate::contract::properties::{PublishProperties, UserProperties};
    let pair = (&b"name"[..], &[b'v'; 60 << 10][..]);
    let properties = PublishProperties {
        user_properties: UserProperties::from_pairs([pair]).expect("short"),
        ..PublishProperties::default()
    };
    let one = TOPIC_BYTES + 1 + properties.wire_len() as u64;
    let publication = |order: u16, qos| {
        let mut input = ordered(CONN, order, qos, u64::from(order));
        if let Input::Packet {
            packet:
                InboundPacket::Publish {
                    properties: to,
                    payload,
                    retain,
                    packet_id,
                    ..
                },
            ..
        } = &mut input
        {
            *to = Some(properties.clone().into());
            *payload = bytes(b"x");
            if qos == Qos::AtMostOnce {
                (*retain, *packet_id) = (true, None);
            }
        }
        input
    };
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let roomy = OwnerConfig {
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            payload_bytes: PayloadBytes::new(2 * one + 1),
            ..config()
        };
        let mut world = World::with(roomy, EPOCH, CAPACITY);
        world.applied(page(&fixture(EPOCH), true));
        assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
        assert!(world.sent(product_settings(CONN, 8)).is_empty());
        world.owner.lifecycle_enabled = true;
        let mut commands = Vec::new();
        for order in [1, 2] {
            world.applied(publication(order, qos));
            commands.extend(world.drain().into_iter().filter_map(|(id, effect)| {
                let Effect::Persist { command } = effect else {
                    return None;
                };
                Some((id, command.recipe.operation()))
            }));
        }
        assert_eq!(commands.len(), 2, "{qos:?}");
        let StepOutcome::NeedCapacity { input, .. } = world.step(publication(3, qos)) else {
            panic!("{qos:?}: it takes room that is not there")
        };
        assert_eq!(input, publication(3, qos), "{qos:?}");
        let (effect, operation) = commands[0];
        let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
        world.applied(Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(refused),
        });
        world.applied(input);
    }
}

#[test]
fn a_publish_no_credit_can_ever_cover_closes_its_connection() {
    let never = Effect::CloseConnection {
        connection: ConnectionGeneration::new(CONN),
        reason: CloseReason::CapacityExceeded,
    };
    let topic = |topic: &[u8]| Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(topic),
            qos: Qos::ExactlyOnce,
            retain: false,
            dup: false,
            packet_id: Some(packet_id(7)),
            payload: bytes(b"payload"),
        },
    };
    let cases: [(&str, OwnerConfig, Input); 3] = [
        (
            "a payload above the limit of the store",
            config(),
            publish_with(CONN, 7, Qos::ExactlyOnce, b"123456789"),
        ),
        (
            "a topic above the limit of the store",
            config(),
            topic(b"p1/example/longer"),
        ),
        (
            "a publication above the account of the owner",
            OwnerConfig {
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(6 + TOPIC_BYTES),
                ..config()
            },
            publish(7),
        ),
    ];
    for (case, config, input) in cases {
        let mut world = World::with(config, EPOCH, CAPACITY);
        world.applied(page(&fixture(EPOCH), true));
        assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
        world.applied(input);
        let effects = world.drain();
        assert_eq!(effects.len(), 1, "{case}");
        assert_eq!(effects[0].1, never, "{case}");
        assert_eq!(world.phase(7), None, "{case}");
        assert_eq!(used(&world), (0, 0), "{case}");
        assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
    }
    // The limits themselves are admitted.
    let mut world = World::connected();
    let _ = world.submit(publish_with(CONN, 7, Qos::ExactlyOnce, b"12345678"));
    // More targets than an admission may have.
    let mut facts = fixture(EPOCH);
    facts[1] = RecoveredFact::Limits {
        max_targets_per_admission: 1,
        max_topic_bytes: 16,
        max_payload_bytes: PayloadBytes::new(8),
    };
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&facts, true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    world.applied(publish(7));
    assert_eq!(world.drain()[0].1, never);
}

// ----- Results the store cannot give -----

#[test]
fn a_commit_with_the_facts_of_another_exchange_is_a_fault() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let CommitFacts::PublicationAdmitted {
        publication,
        exchange,
    } = admission.facts
    else {
        panic!("an admission")
    };
    let other = ExchangeId {
        session: exchange.session,
        generation: exchange
            .generation
            .checked_next()
            .expect("far from the end"),
    };
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    let claim = CommitFacts::PublicationAdmitted {
        publication,
        exchange: other,
    };
    faulted(
        &mut world,
        result(&admission, StoreOutcome::Committed(claim)),
        fault,
    );
    let mut world = World::release_pending();
    let release = world.flights[1];
    let fault = CoreFault::ContradictoryOutcome {
        operation: release.operation,
    };
    let claim = CommitFacts::InboundReleased { exchange: other };
    faulted(
        &mut world,
        result(&release, StoreOutcome::Committed(claim)),
        fault,
    );
    faulted(
        &mut world,
        result(&release, StoreOutcome::Committed(admission.facts)),
        fault,
    );
}

// MU-03: one identity, one recipe.
#[test]
fn a_recipe_mismatch_reported_by_the_store_is_a_fault() {
    let fault = |flight: &Flight| CoreFault::RecipeMismatch {
        operation: flight.operation,
    };
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    faulted(&mut world, mismatch(&admission), fault(&admission));
    // Also for the consumed admission of a live exchange.
    let mut world = World::release_pending();
    faulted(&mut world, mismatch(&admission), fault(&admission));
    let release = world.flights[1];
    faulted(&mut world, mismatch(&release), fault(&release));
    // Also for an operation that ended, while the owner retains it.
    let mut world = World::ended();
    faulted(&mut world, mismatch(&release), fault(&release));
}

#[test]
fn a_result_of_an_effect_the_owner_never_emitted_is_a_fault() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let next = world.owner.counters.effect.expect("far from the end");
    let with = |effect: EffectId| Input::StoreResult {
        effect,
        operation: admission.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
    };
    for effect in [
        EffectId {
            sequence: next,
            ..admission.effect
        },
        EffectId {
            epoch: RunEpoch::new(EPOCH - 1),
            ..admission.effect
        },
        EffectId {
            owner: LogicalOwnerId::new(5),
            ..admission.effect
        },
    ] {
        faulted(&mut world, with(effect), CoreFault::ImpossibleInput);
    }
    assert_eq!(world.sent(with(admission.effect)), ["EmitPubrec"]);
}

// ADR 0001: the commit is reconciled even when no connection is
// current, and the answer follows the replay after the reconnect.
#[test]
fn a_commit_without_a_connection_is_reconciled_and_answered_after_the_reconnect() {
    let mut world = World::admission_pending();
    assert_eq!(world.sent(pubrel(7)), ["CloseConnection"]);
    let admission = world.flights[0];
    world.applied(committed(&admission));
    assert!(world.outbox().is_empty());
    assert_eq!(world.phase(7), AWAIT);
    assert_eq!(world.sent(connect(11, b"p1-producer")), ["EmitConnack"]);
    world.applied(publish_with(11, 7, Qos::ExactlyOnce, b"payload"));
    assert_eq!(world.drain()[0].1, frame_to(11, pubrec(AckReason::Success)));
    // The same without a connection at the end of the exchange.
    let mut world = World::release_pending();
    assert_eq!(world.sent(publish(7)), ["CloseConnection"]);
    world.applied(committed(&world.flights[1]));
    assert!(world.outbox().is_empty());
    assert_eq!(world.phase(7), None);
    assert_eq!(used(&world), (0, 0));
}

#[test]
fn a_wake_up_creates_nothing_and_no_continuation_exists() {
    let mut world = World::admission_pending();
    absorbed(
        &mut world,
        Input::WorkAvailable {
            session: SessionId::new(PRODUCER),
        },
    );
    let resume = Input::Continue {
        continuation: crate::contract::ids::ContinuationId::new(1),
        budget: WorkUnits::new(1),
    };
    faulted(&mut world, resume, CoreFault::ImpossibleInput);
}

#[test]
fn a_recovery_page_larger_than_the_work_limit_is_handed_back() {
    let mut world = World::cold(EPOCH, CAPACITY);
    let before = world.snapshot();
    let short = TurnGrant {
        work_limit: WorkUnits::new(FIXTURE_WORK - 1),
    };
    assert_eq!(
        world.owner.step(page(&fixture(EPOCH), true), short),
        StepOutcome::NeedCapacity {
            input: page(&fixture(EPOCH), true),
            need: CapacityNeed {
                resource: Resource::Work,
                amount: 1,
                wake: WakeCondition::TurnGranted,
            },
            work_used: WorkUnits::ZERO,
        }
    );
    assert_eq!(world.snapshot(), before);
    let exact = TurnGrant {
        work_limit: WorkUnits::new(FIXTURE_WORK),
    };
    let outcome = world.owner.step(page(&fixture(EPOCH), true), exact);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
}

// ----- Review of the core at fe26568 -----

/// The work of the fixture page: three facts of one unit, two routes
/// that each compare with the route table, three sessions that each
/// compare with the session table, and the check that closes the
/// inventory, every route against every session (config: 2 routes,
/// 3 sessions, 2 exchanges).
const FIXTURE_WORK: u64 = 3 + 2 * (1 + 2) + 3 * (1 + 3) + (1 + 2 * 3);

// Finding 7: the work counted for a page bounds the comparisons its
// checks make, which grow with the tables, not only with the page.
#[test]
fn the_work_of_a_recovery_page_bounds_every_comparison_it_makes() {
    let mut world = World::cold(EPOCH, CAPACITY);
    let mut facts = fixture(EPOCH);
    facts.push(exchange_fact(1, 7, 1));
    facts.push(operation_fact(1));
    assert_eq!(
        world.step(page(&facts, true)),
        StepOutcome::Applied {
            // An exchange compares with the sessions and the exchanges.
            work_used: WorkUnits::new(FIXTURE_WORK + (1 + 3 + 2) + 1),
            progress: Progress::Complete,
        }
    );
    // A page that does not close the inventory does not pay for the
    // check that closes it.
    let mut world = World::cold(EPOCH, CAPACITY);
    assert_eq!(
        world.step(page(&fixture(EPOCH), false)),
        StepOutcome::Applied {
            work_used: WorkUnits::new(FIXTURE_WORK - (1 + 2 * 3)),
            progress: Progress::Complete,
        }
    );
}

// inbound_qos2.release_pending.rejected.definitive.stop: a release
// refused for a reason that a new preparation cannot change is not
// prepared again; the owner stops, publishes nothing and changes
// nothing (finding 1 of the review of the core).
#[test]
fn rule_inbound_qos2_release_pending_rejected_definitive_stop() {
    for reason in [
        RejectReason::PreconditionFailed,
        RejectReason::EpochClosed,
        RejectReason::CapacityExceeded(Resource::ExchangeSlots),
    ] {
        let mut world = World::release_pending();
        let release = world.flights[1];
        let refusal = result(&release, StoreOutcome::RejectedCertain(reason));
        let fault = CoreFault::ReleaseRefused {
            operation: release.operation,
            reason,
        };
        faulted(&mut world, refusal, fault);
    }
}

/// inbound_qos2.release_pending.rejected.prepare_again, without a bound:
/// a fenced release is kept and issued again one resolution delay later,
/// as often as it is fenced. No fence stops the owner, none publishes a
/// PUBCOMP, a result of a fenced operation is absorbed, and the commit
/// that follows answers once (ADR 0071, section 4; ADR 0013, line 4 as
/// amended).
#[test]
fn rule_inbound_qos2_release_pending_rejected_fenced_is_issued_again_without_bound() {
    let mut world = World::release_pending();
    let mut release = world.flights[1];
    for _ in 0..8 {
        world.applied(fenced(&release));
        let kept = world.drain();
        assert_eq!(kinds(&kept), ["ArmDeadline"]);
        let (_, Effect::ArmDeadline { token, after }) = &kept[0] else {
            panic!("a deadline")
        };
        assert_eq!(*after, LogicalDuration::new(5));
        assert_eq!(world.phase(7), RELEASING);
        // The kept operation answers nothing again.
        absorbed(&mut world, fenced(&release));
        absorbed(&mut world, unknown(&release));
        let again = world.submit(deadline(*token));
        assert_ne!(again.operation, release.operation);
        assert_eq!(again.facts, release.facts);
        release = again;
    }
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
}

// Finding 2: a terminal result that contradicts an operation which no
// exchange holds any more is a fault, not a stale answer.
#[test]
fn a_late_result_that_contradicts_an_operation_that_ended_is_a_fault() {
    let contradiction = |flight: &Flight| CoreFault::ContradictoryOutcome {
        operation: flight.operation,
    };
    let recipe = |flight: &Flight| CoreFault::RecipeMismatch {
        operation: flight.operation,
    };
    // An admission refused, then reported committed: a publication the
    // client was refused is in fact admitted.
    let mut world = refused();
    let admission = world.flights[0];
    faulted(&mut world, committed(&admission), contradiction(&admission));
    faulted(&mut world, mismatch(&admission), recipe(&admission));
    // An exchange that ended, then its admission or release refused.
    let mut world = World::ended();
    for flight in world.flights.clone() {
        faulted(&mut world, rejected(&flight), contradiction(&flight));
        faulted(&mut world, mismatch(&flight), recipe(&flight));
    }
    // A release refused and prepared again, then reported committed.
    let mut world = World::release_pending();
    let first = world.flights[1];
    world.applied(fenced(&first));
    let kept = world.drain();
    assert_eq!(kinds(&kept), ["ArmDeadline"]);
    let (_, Effect::ArmDeadline { token, after }) = &kept[0] else {
        panic!("a deadline")
    };
    assert_eq!(*after, LogicalDuration::new(5));
    let _again = world.submit(deadline(*token));
    faulted(&mut world, committed(&first), contradiction(&first));
}
#[test]
/// A fenced release kept for its reissue is judged by the phase and the
/// answers its slot still holds, after the finished history evicted it: a
/// correlated contradictory commit is a fault. The doc follows the
/// attribute and no blank line surrounds the test: the text between the
/// tests of this file is part of a reviewed conformance witness's digest.
fn a_kept_fenced_release_judges_a_contradictory_commit_after_history_eviction() {
    let mut world = World::release_pending();
    let release = world.flights[1];
    world.applied(fenced(&release));
    assert_eq!(kinds(&world.drain()), ["ArmDeadline"]);
    assert_eq!(world.phase(7), RELEASING);
    assert!(
        world
            .owner
            .finished
            .iter()
            .any(|item| item.operation == release.operation),
        "the fence is in the finished history"
    );
    let mut filled = 0;
    while world
        .owner
        .finished
        .iter()
        .any(|item| item.operation == release.operation)
        || filled < world.owner.finished.capacity()
    {
        let flight = gc_admit(&mut world, 8, Qos::AtLeastOnce);
        gc_complete_qos1(&mut world, &flight);
        filled += 1;
        assert!(
            filled <= 4096,
            "the finished history never evicted the fence"
        );
    }
    assert_eq!(world.phase(7), RELEASING, "the fence is still kept");
    faulted(
        &mut world,
        committed(&release),
        CoreFault::ContradictoryOutcome {
            operation: release.operation,
        },
    );
}
// Finding 3: a result is matched by the effect the owner emitted for
// the operation, not by the operation alone.
#[test]
fn a_result_is_matched_to_its_operation_by_the_effect_that_asked_for_it() {
    let mut world = World::connected();
    let admission = world.submit(publish(7));
    let effect = |sequence: u64| EffectId {
        sequence: EffectSeq::new(sequence),
        ..admission.effect
    };
    // The CONNACK of the session and the deadline of the admission.
    let connack = effect(1);
    let arm = effect(admission.effect.sequence.get() + 1);
    for answer in [connack, arm] {
        let input = Input::StoreResult {
            effect: answer,
            operation: admission.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
        };
        absorbed(&mut world, input);
        assert_eq!(world.phase(7), PENDING);
    }
    assert_eq!(world.sent(committed(&admission)), ["EmitPubrec"]);
}

// Finding 4: a connection the owner ordered closed resumes nothing.
#[test]
fn a_connection_the_owner_closed_resumes_nothing() {
    let mut world = World::connected();
    assert_eq!(
        world.sent(connect(11, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    absorbed(&mut world, connect(CONN, b"p1-producer"));
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(11))
    );
    // Closed for a protocol error.
    let mut world = World::connected();
    assert_eq!(
        world.sent(connect(CONN, b"p1-producer")),
        ["CloseConnection"]
    );
    absorbed(&mut world, connect(CONN, b"p1-producer"));
    assert_eq!(world.owner.connection_of(SessionId::new(PRODUCER)), None);
}

// Finding 6: an allocation that fails while planning stops the owner;
// no wake-up gives memory back.
#[test]
fn a_failed_allocation_while_planning_is_a_fault() {
    assert_eq!(
        Stop::from(AllocationFailed),
        Stop::Fatal(CoreFault::AllocationFailed)
    );
}

// The limits of the windows, stated: the owner retains the latest
// resolutions of an operation, the latest operations that ended and
// the latest connections it closed, and nothing before them.

#[test]
fn an_answer_to_a_resolution_the_owner_no_longer_retains_is_not_matched() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let mut token = admission.deadline;
    let mut resolutions = Vec::new();
    for _ in 0..5 {
        world.applied(deadline(token));
        let effects = world.drain();
        let Effect::ArmDeadline { token: next, .. } = effects[1].1 else {
            panic!("a deadline")
        };
        resolutions.push(effects[0].0);
        token = next;
    }
    let answer = |effect: EffectId| Input::StoreResult {
        effect,
        operation: admission.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
    };
    // Ranks 1 to 5: the command, the two latest (4, 5) and the
    // landmarks (1, 2, 4) are retained; rank 3 is not.
    let retained = world.in_flight(7).answers;
    assert!(retained.names(admission.effect));
    for (rank, effect) in (1..).zip(&resolutions) {
        assert_eq!(retained.names(*effect), rank != 3, "rank {rank}");
    }
    // Its answer is absorbed, and a retained one answers.
    absorbed(&mut world, answer(resolutions[2]));
    assert_eq!(world.phase(7), PENDING);
    assert_eq!(world.sent(answer(resolutions[0])), ["EmitPubrec"]);
}

// F3, the bound: an operation never retains more than the command, the
// recent resolutions and the landmarks, and the landmarks are the
// latest resolutions whose rank is a power of two.
#[test]
fn an_operation_retains_a_bounded_number_of_answers() {
    let effect = |sequence: u64| EffectId {
        epoch: RunEpoch::new(EPOCH),
        owner: LogicalOwnerId::new(4),
        sequence: EffectSeq::new(sequence),
    };
    let mut answers = Answers::new(effect(0));
    for rank in 1..=1000u64 {
        answers = answers.with(effect(rank));
        let held = (1..=rank).filter(|r| answers.names(effect(*r))).count();
        assert!(
            held <= RECENT_RESOLUTIONS + LANDMARK_RESOLUTIONS,
            "rank {rank}"
        );
        assert!(answers.names(effect(0)));
        assert!(answers.names(effect(rank)));
        let powers: Vec<u64> = (0..64)
            .map(|bit| 1u64 << bit)
            .filter(|power| *power <= rank)
            .collect();
        for (index, power) in powers.iter().rev().enumerate() {
            let recent = rank - *power < u64::try_from(RECENT_RESOLUTIONS).expect("small");
            assert_eq!(
                answers.names(effect(*power)),
                index < LANDMARK_RESOLUTIONS || recent,
                "rank {rank}, landmark {power}"
            );
        }
    }
}

#[test]
fn an_operation_that_ended_before_the_retained_ones_is_no_longer_seen() {
    let config = OwnerConfig {
        retained_operations: bound(1),
        ..config()
    };
    let mut world = World::with(config, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    let admission = world.submit(publish(7));
    assert_eq!(world.sent(committed(&admission)), ["EmitPubrec"]);
    let release = world.submit(pubrel(7));
    assert_eq!(world.sent(committed(&release)), ["EmitPubcomp"]);
    // The release ended last and is the one retained; the admission
    // before it is no longer seen.
    let fault = CoreFault::ContradictoryOutcome {
        operation: release.operation,
    };
    faulted(&mut world, rejected(&release), fault);
    absorbed(&mut world, rejected(&admission));
}

#[test]
fn a_connection_closed_before_the_remembered_ones_is_no_longer_known_as_closed() {
    let config = OwnerConfig {
        remembered_connections: bound(1),
        ..config()
    };
    let mut world = World::with(config, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    for next in [11, 12] {
        assert_eq!(
            world.sent(connect(next, b"p1-producer")),
            ["CloseConnection", "EmitConnack"]
        );
    }
    absorbed(&mut world, connect(11, b"p1-producer"));
    // The connection closed first is forgotten: the adapter must not
    // deliver what it carries after the owner closed it this long ago.
    assert_eq!(
        world.sent(connect(CONN, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
}

// Finding 3, for an operation that ended: only its own effects answer
// it, so a result naming another effect is not a contradiction.
#[test]
fn a_late_result_is_matched_to_its_operation_by_the_effect_that_asked_for_it() {
    let mut world = refused();
    let admission = world.flights[0];
    let foreign = Input::StoreResult {
        effect: EffectId {
            sequence: EffectSeq::new(1),
            ..admission.effect
        },
        operation: admission.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
    };
    absorbed(&mut world, foreign);
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, committed(&admission), fault);
}

// Finding 5, across pages: a route read on an earlier page counts.
#[test]
fn a_route_read_twice_across_pages_is_a_fault() {
    let facts = fixture(EPOCH);
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&facts[..4], false));
    let before = world.snapshot();
    assert_eq!(
        world.step(page(&[route_fact(b"p1/example", 2)], false)),
        StepOutcome::Fatal(CoreFault::ImpossibleInput)
    );
    assert_eq!(world.snapshot(), before);
    world.applied(page(&facts[4..], true));
}

// Finding 7: the facts a check compares with are those of one kind,
// the run they form on the page, and nothing of a later kind.
#[test]
fn the_facts_of_one_kind_are_the_run_they_form_on_a_page() {
    let mut facts = fixture(EPOCH);
    facts.push(exchange_fact(1, 7, 1));
    let mut starts = [None; 10];
    for (position, fact) in facts.iter().enumerate() {
        let start = &mut starts[fact.rank() as usize];
        if start.is_none() {
            *start = Some(position);
        }
    }
    let end = facts.len();
    assert_eq!(
        super::recovery_reference::run(&facts, &starts, FactRank::Route, end),
        &facts[3..5]
    );
    assert_eq!(
        super::recovery_reference::run(&facts, &starts, FactRank::Session, end),
        &facts[5..8]
    );
    assert_eq!(
        super::recovery_reference::run(&facts, &starts, FactRank::Session, 6),
        &facts[5..6]
    );
    assert_eq!(
        super::recovery_reference::run(&facts, &starts, FactRank::InboundExchange, end),
        &facts[8..]
    );
    assert!(super::recovery_reference::run(&facts, &starts, FactRank::Operation, end).is_empty());
}

// ----- Audit of the first wave -----

// F4: no path builds two owners of one identity. Two owners of one
// identity would issue the same identities from fresh counters, so two
// different publications could receive the same `OperationId`. An
// owner takes its box, and the authority creates no second box for an
// identity that is active, also once the first box was dropped without
// being retired (ADR 0009).
#[test]
fn two_owners_of_one_identity_never_issue_one_operation_id() {
    let mut authority = authority(INCARNATION, EPOCH);
    let create = |authority: &mut OwnerAuthority, owner: u64| {
        authority.create_outbox(
            LogicalOwnerId::new(owner),
            nonzero(CAPACITY),
            bound(ENTRIES),
        )
    };
    let outbox = create(&mut authority, 4).expect("first box");
    let first = Owner::new(config(), outbox).expect("large enough");
    assert_eq!(
        create(&mut authority, 4).err(),
        Some(CreateRefused::OwnerAlreadyActive)
    );
    drop(first);
    assert_eq!(
        create(&mut authority, 4).err(),
        Some(CreateRefused::OwnerAlreadyActive),
        "a box dropped without retirement leaves its owner active"
    );
    // Owners of two identities issue two identity spaces.
    let mut authority = authority_of_owners(2);
    let mut operations = Vec::new();
    for (raw, payload) in [(5, &b"one"[..]), (6, &b"two"[..])] {
        let outbox = create(&mut authority, raw).expect("a box");
        let mut owner = Owner::new(config(), outbox).expect("large enough");
        for input in [
            page(&fixture(EPOCH), true),
            connect(CONN, b"p1-producer"),
            publish_with(CONN, 7, Qos::ExactlyOnce, payload),
        ] {
            let outcome = owner.step(input, GRANT);
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "{outcome:?}"
            );
        }
        let mut sink = Taking(Vec::new());
        let _ = owner.dispatch(&mut sink);
        for effect in sink.0 {
            if let (_, Effect::Persist { command }) = effect.into_parts() {
                operations.push(command.recipe.operation());
            }
        }
    }
    assert_eq!(operations.len(), 2);
    assert_ne!(operations[0], operations[1], "one identity, two recipes");
}

/// Drives one admission whose first `Persist` committed and whose
/// result was lost. Each deadline emits one resolution, every
/// resolution answers Committed, and the answer of a resolution is
/// delivered once `lag` newer resolutions were emitted, in order. The
/// answers whose rank is in `lost` are never delivered, those in
/// `doubled` are delivered twice. Returns the number of resolutions
/// emitted when PUBREC was published, or `None` after `limit`.
fn resolve_with_lag(lag: usize, lost: &[usize], doubled: &[usize], limit: usize) -> Option<usize> {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let mut token = admission.deadline;
    let mut pending: std::collections::VecDeque<(usize, EffectId)> = Default::default();
    for emitted in 1..=limit {
        world.applied(deadline(token));
        let effects = world.drain();
        assert_eq!(kinds(&effects), ["ResolveAndFence", "ArmDeadline"]);
        let Effect::ArmDeadline { token: next, .. } = effects[1].1 else {
            panic!("a deadline")
        };
        token = next;
        pending.push_back((emitted, effects[0].0));
        while pending.len() > lag {
            let (rank, effect) = pending.pop_front().expect("one");
            if lost.contains(&rank) {
                continue;
            }
            let times = if doubled.contains(&rank) { 2 } else { 1 };
            for _ in 0..times {
                world.applied(Input::StoreResult {
                    effect,
                    operation: admission.operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
                });
                let answer = world.drain();
                if world.phase(7) == AWAIT {
                    assert_eq!(kinds(&answer), ["EmitPubrec"]);
                    return Some(emitted);
                }
                assert!(answer.is_empty());
            }
        }
        assert_eq!(world.phase(7), PENDING);
    }
    None
}

// F3, the counterexample of the audit: every answer arrives after four
// newer resolutions. The exchange must leave AdmissionPending.
#[test]
fn resolutions_whose_answers_arrive_after_four_newer_ones_still_commit() {
    assert!(resolve_with_lag(4, &[], &[], 24).is_some());
}

// F3: progress under any finite lag, with losses and duplicates.
#[test]
fn resolutions_progress_under_a_finite_lag_with_losses_and_duplicates() {
    for lag in [0, 1, 3, 4, 5, 7, 20, 100] {
        assert!(
            resolve_with_lag(lag, &[], &[], 4 * (lag + 2)).is_some(),
            "lag {lag}"
        );
        let lost: Vec<usize> = (1..=lag.max(2) + 2).collect();
        assert!(
            resolve_with_lag(lag, &lost, &[1, 2, 3], 8 * (lag + 4)).is_some(),
            "lag {lag}, losses {lost:?}"
        );
    }
}

// F3: a resolution answers only its own operation. The answer of a
// resolution of another exchange, named with this operation, is not
// applied to it.
#[test]
fn a_resolution_of_another_operation_does_not_answer_this_one() {
    let mut world = World::connected();
    let first = world.submit(publish(7));
    let second = world.submit(publish_with(CONN, 8, Qos::ExactlyOnce, b"abc"));
    world.applied(deadline(second.deadline));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["ResolveAndFence", "ArmDeadline"]);
    let foreign = Input::StoreResult {
        effect: effects[0].0,
        operation: first.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(first.facts)),
    };
    absorbed(&mut world, foreign);
    assert_eq!(world.phase(7), PENDING);
    assert_eq!(world.sent(committed(&first)), ["EmitPubrec"]);
}

// F3, I3: the answer of the first landmark p >= k is lost; the next
// landmark, 2p, makes the exchange progress. With a lag of 4 and every
// answer below rank 8 lost, the landmark 8 answers by rank 12; with
// every answer below rank 16 lost, the landmark 16 answers by rank 20.
#[test]
fn the_next_landmark_progresses_when_the_answer_of_one_is_lost() {
    let below = |rank: usize| (1..rank).collect::<Vec<_>>();
    assert_eq!(resolve_with_lag(4, &below(8), &[], 64), Some(12));
    assert_eq!(resolve_with_lag(4, &below(16), &[], 64), Some(20));
    // And with the lag of the counterexample, nothing lost, the first
    // landmark answers as soon as its answer arrives.
    assert_eq!(resolve_with_lag(4, &[], &[], 24), Some(5));
}

/// Like `resolve_with_lag`, with every answer delivered, but in an
/// order that is not the order of the resolutions: once more than `lag`
/// answers wait, one of the older half of them, chosen by `seed`, is
/// delivered. The answers delivered are rarely among the latest, so the
/// recent resolutions alone do not make progress.
fn resolve_out_of_order(lag: usize, seed: u64, limit: usize) -> Option<usize> {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let mut token = admission.deadline;
    let mut waiting: Vec<EffectId> = Vec::new();
    let mut state = seed;
    for emitted in 1..=limit {
        world.applied(deadline(token));
        let effects = world.drain();
        let Effect::ArmDeadline { token: next, .. } = effects[1].1 else {
            panic!("a deadline")
        };
        token = next;
        waiting.push(effects[0].0);
        while waiting.len() > lag {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let older = waiting.len().div_ceil(2);
            let pick = usize::try_from(state >> 33).expect("small") % older;
            let effect = waiting.remove(pick);
            world.applied(Input::StoreResult {
                effect,
                operation: admission.operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
            });
            if world.phase(7) == AWAIT {
                assert_eq!(kinds(&world.drain()), ["EmitPubrec"]);
                return Some(emitted);
            }
            assert!(world.drain().is_empty());
        }
    }
    None
}

// F3: every answer arrives, out of order, each after a finite number of
// newer resolutions.
#[test]
fn resolutions_progress_when_their_answers_arrive_out_of_order() {
    for lag in [1, 4, 7, 20] {
        for seed in 0..16 {
            assert!(
                resolve_out_of_order(lag, seed, 8 * (lag + 2)).is_some(),
                "lag {lag}, seed {seed}"
            );
        }
    }
}

// F3, I4: a resolution answers RejectedCertain(Fenced), the admission
// ends refused, then an earlier resolution still retained answers
// Committed. Two terminal results disagree: the owner stops.
#[test]
fn a_late_commit_after_a_refusal_of_one_admission_is_a_fault() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let mut token = admission.deadline;
    let mut resolutions = Vec::new();
    for _ in 0..2 {
        world.applied(deadline(token));
        let effects = world.drain();
        let Effect::ArmDeadline { token: next, .. } = effects[1].1 else {
            panic!("a deadline")
        };
        resolutions.push(effects[0].0);
        token = next;
    }
    let answer = |effect: EffectId, outcome: StoreOutcome| Input::StoreResult {
        effect,
        operation: admission.operation,
        reply: StoreReply::Outcome(outcome),
    };
    let fenced = StoreOutcome::RejectedCertain(RejectReason::Fenced);
    assert_eq!(
        world.sent(answer(resolutions[1], fenced)),
        ["EmitPubrecRefusal"]
    );
    assert_eq!(world.phase(7), None);
    let late = answer(resolutions[0], StoreOutcome::Committed(admission.facts));
    let fault = CoreFault::ContradictoryOutcome {
        operation: admission.operation,
    };
    faulted(&mut world, late, fault);
}

// ----- Review of the second wave: R2 -----

// R2, the counterexample of the auditor, as given. On its own it also
// passes when the identity is burnt (`else { return; }`); the tests
// after it tell an authority kept from an identity burnt.
#[test]
fn review_failed_renewal_must_not_reopen_the_owner_identity() {
    let mut world = World::connected();
    let first = world.submit(publish(7));
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(usize::MAX), bound(1)),
        Err(RenewRefused::Create(CreateRefused::TooLarge)),
    );
    let Ok(outbox) =
        world
            .authority
            .create_outbox(LogicalOwnerId::new(4), nonzero(CAPACITY), bound(ENTRIES))
    else {
        return;
    };
    let mut second = Owner::new(config(), outbox).expect("new owner accepted");
    for input in [
        page(&fixture(EPOCH), true),
        connect(CONN + 1, b"p1-producer"),
        publish_with(CONN + 1, 8, Qos::ExactlyOnce, b"xyz"),
    ] {
        assert!(matches!(
            second.step(input, GRANT),
            StepOutcome::Applied { .. }
        ));
    }
    let mut sink = Taking(Vec::new());
    let _ = second.dispatch(&mut sink);
    let second_operation = sink
        .0
        .into_iter()
        .find_map(|effect| {
            if let (_, Effect::Persist { command }) = effect.into_parts() {
                Some(command.recipe.operation())
            } else {
                None
            }
        })
        .expect("second Persist");
    assert_ne!(
        first.operation, second_operation,
        "a failed box renewal reopened the identity and reset its OperationId counter"
    );
}

/// A box no allocator provides, though its size fits an allocation.
fn unobtainable() -> NonZeroUsize {
    nonzero(isize::MAX as usize / core::mem::size_of::<OwnedEffect>())
}

// R2, reception 1 to 3: a renewal refused because the new box cannot be
// created, for its size or for lack of memory, keeps the owner's box,
// its effects, its counters and its state, keeps the authority as it
// was, and the identity stays taken: no second owner of it can be
// built. The owner goes on stepping and dispatching.
#[test]
#[cfg_attr(target_pointer_width = "32", ignore = "2 GiB can be had")]
fn a_failed_renewal_keeps_the_box_the_state_and_the_authority() {
    for (capacity, refusal) in [
        (nonzero(usize::MAX), CreateRefused::TooLarge),
        (unobtainable(), CreateRefused::AllocationFailed),
    ] {
        let mut world = World::connected();
        let first = world.submit(publish(7));
        let serial = world.held().id().serial();
        let before = world.snapshot();
        assert_eq!(
            world
                .owner
                .renew_box(&mut world.authority, capacity, bound(1)),
            Err(RenewRefused::Create(refusal)),
            "{refusal:?}"
        );
        assert_eq!(world.held().id().serial(), serial, "{refusal:?}");
        assert_eq!(world.snapshot(), before, "{refusal:?}");
        assert_eq!(
            world.authority.active_box(LogicalOwnerId::new(4)),
            Some(world.held().id()),
            "{refusal:?}"
        );
        assert_eq!(
            world
                .authority
                .create_outbox(LogicalOwnerId::new(4), nonzero(CAPACITY), bound(ENTRIES))
                .err(),
            Some(CreateRefused::OwnerAlreadyActive),
            "{refusal:?}"
        );
        // The owner goes on.
        assert_eq!(world.sent(committed(&first)), ["EmitPubrec"], "{refusal:?}");
        let next = world.submit(publish(8));
        assert_eq!(
            next.operation.sequence().get(),
            first.operation.sequence().get() + 1,
            "{refusal:?}"
        );
    }
}

// R2, reception 4: after refused renewals, a valid one succeeds and the
// counters go on.
#[test]
#[cfg_attr(target_pointer_width = "32", ignore = "2 GiB can be had")]
fn a_valid_renewal_after_refused_ones_keeps_the_counters() {
    let mut world = World::connected();
    let first = world.submit(publish(7));
    for capacity in [nonzero(usize::MAX), unobtainable()] {
        assert!(
            world
                .owner
                .renew_box(&mut world.authority, capacity, bound(1))
                .is_err()
        );
    }
    let serial = world.held().id().serial();
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(CAPACITY), bound(ENTRIES)),
        Ok(())
    );
    assert_ne!(world.held().id().serial(), serial);
    assert_eq!(
        world.authority.active_box(LogicalOwnerId::new(4)),
        Some(world.held().id())
    );
    assert_eq!(world.sent(committed(&first)), ["EmitPubrec"]);
    let next = world.submit(publish(8));
    assert_eq!(
        next.operation.sequence().get(),
        first.operation.sequence().get() + 1
    );
}

// A demonstration of the SCOPE of invariant I3 of `Answers`, written by
// the auditor of the second wave; not a defect. I3 holds when the
// answers are late by at most k newer resolutions, k finite and the
// same for every resolution. Here every delay is finite, but the
// answers of the landmarks (ranks 1, 2, 4, 8 ...) arrive 16 times
// their rank later, so the delays have no common bound: each landmark
// is evicted before its answer arrives, the answers of the other
// resolutions arrive after these are evicted too, and the exchange
// stays AdmissionPending while 507 Committed answers are delivered.
// This is outside I3, and the test passes as long as the correlation
// is the one documented there.
#[test]
fn review_individually_finite_delays_do_not_imply_a_uniform_lag_bound() {
    let mut world = World::admission_pending();
    let admission = world.flights[0];
    let mut pending = Vec::<(usize, EffectId)>::new();
    let mut delivered = 0;
    let mut max_pending = 0;
    for rank in 1..=512usize {
        let token = world.in_flight(7).deadline().expect("armed");
        world.applied(deadline(token));
        let effects = world.drain();
        assert_eq!(kinds(&effects), ["ResolveAndFence", "ArmDeadline"]);
        let due = if rank.is_power_of_two() {
            16 * rank
        } else {
            rank + 2
        };
        pending.push((due, effects[0].0));
        max_pending = max_pending.max(pending.len());
        while let Some(index) = pending.iter().position(|(due, _)| *due <= rank) {
            let (_, effect) = pending.remove(index);
            world.applied(Input::StoreResult {
                effect,
                operation: admission.operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(admission.facts)),
            });
            delivered += 1;
            assert!(world.drain().is_empty());
        }
        assert_eq!(world.phase(7), PENDING);
        assert!(pending.len() <= 6);
    }
    assert_eq!(delivered, 507);
    let _ = max_pending;
}

// Product pub/sub regressions: contracts compile, old behavior refuses
// these valid inputs rather than creating durable operations.
fn product_settings(connection: u64, receive_maximum: u16) -> Input {
    Input::ConnectionSettings {
        connection: ConnectionGeneration::new(connection),
        receive_maximum,
        maximum_packet_size: 65536,
    }
}

fn subscribe(connection: u64, packet: u16, topic: &[u8]) -> Input {
    use crate::contract::pubsub::{FilterList, SubscriptionFilter};
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 1,
        packet: InboundPacket::Subscribe {
            denied: 0,
            packet_id: packet_id(packet),
            filters: FilterList::copy_from(&[SubscriptionFilter {
                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                filter: bytes(topic),
                qos: Qos::AtLeastOnce,
                identifier: None,
            }])
            .unwrap(),
        },
    }
}

fn unsubscribe(connection: u64, packet: u16, topic: &[u8]) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 1,
        packet: InboundPacket::Unsubscribe {
            packet_id: packet_id(packet),
            filters: crate::contract::pubsub::FilterList::copy_from(&[bytes(topic)]).unwrap(),
        },
    }
}

fn product_world() -> World {
    product_world_of(2)
}

/// `product_world`, with a table of `deliveries` rows.
fn product_world_of(deliveries: u32) -> World {
    let mut product_config = config();
    product_config.max_routes = bound(4);
    product_config.max_deliveries = bound(deliveries);
    let mut world = World::with(product_config, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    world.applied(connect(CONN, b"p1-producer"));
    assert_eq!(kinds(&world.drain()), ["EmitConnack"]);
    world
}

fn work_item(index: u32) -> crate::contract::pubsub::WorkItem {
    crate::contract::pubsub::WorkItem {
        cause: DeliveryCause::LiveExact,
        expiry: None,
        properties: None,
        retain: false,
        delivery: DeliveryId {
            publication: PublicationId::new(
                StoreIncarnation::new(INCARNATION),
                RunEpoch::new(EPOCH - 1),
                LogicalOwnerId::new(4),
                PublicationSeq::new(1),
            ),
            index,
        },
        target: SessionId::new(PRODUCER),
        target_revision: Revision::new(PRODUCER + 10),
        qos: Qos::AtLeastOnce,
        topic: bytes(b"fresh"),
        payload: bytes(b"payload"),
        claim: None,
        order_rev: crate::contract::pubsub::NO_ORDER_REV,
    }
}

fn work_available() -> Input {
    Input::WorkAvailable {
        session: SessionId::new(PRODUCER),
    }
}

#[test]
fn ready_work_reports_only_useful_loaded_or_cursor_progress() {
    let mut world = product_world();
    let session = SessionId::new(PRODUCER);
    assert!(!world.owner.has_ready_work(session));
    world.applied(product_settings(CONN, 1));
    assert!(world.drain().is_empty());
    assert!(
        !world.owner.has_ready_work(session),
        "an empty known destination is not polled eagerly"
    );
    let first = work_item(0);
    load_work(
        &mut world,
        core::slice::from_ref(&first),
        Some(first.cursor()),
    );
    assert!(
        world.owner.has_ready_work(session),
        "a loaded queued item can be claimed without a tick"
    );
    let claim = pubsub_flight(&mut world, work_available());
    assert!(
        !world.owner.has_ready_work(session),
        "an unknown claim is not busy-retried"
    );
    world.applied(result(&claim, StoreOutcome::Committed(claim.facts)));
    assert_eq!(kinds(&world.drain()), ["EmitPublish"]);
    assert!(
        !world.owner.has_ready_work(session),
        "the live receive window is full"
    );
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    assert!(
        !world.owner.has_ready_work(session),
        "finish uncertainty still owns the window"
    );
    world.applied(result(&finish, StoreOutcome::Committed(finish.facts)));
    assert!(world.drain().is_empty());
    assert!(
        world.owner.has_ready_work(session),
        "known finish makes the next page cursor ready"
    );
    load_work(&mut world, &[], None);
    assert!(
        !world.owner.has_ready_work(session),
        "an exhausted empty page never self-rearms"
    );
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    let _ = world.drain();
    assert!(!world.owner.has_ready_work(session));
}

#[test]
fn a_page_read_while_a_message_ends_counts_and_nothing_is_read_again() {
    let mut world = product_world();
    let session = SessionId::new(PRODUCER);
    world.applied(product_settings(CONN, 8));
    let _ = world.drain();
    let first = work_item(0);
    load_work(
        &mut world,
        core::slice::from_ref(&first),
        Some(first.cursor()),
    );
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    let _ = world.drain();
    world.applied(work_available());
    let scan = world.drain();
    assert_eq!(kinds(&scan), ["LoadWork"]);
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    world.applied(committed(&finish));
    let _ = world.drain();
    world.applied(Input::WorkPage {
        effect: scan[0].0,
        session,
        items: BoundedVec::from_slice(&[work_item(1)], 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    assert!(world.drain().is_empty());
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    assert_eq!(kinds(&world.drain()), ["EmitPublish"]);
    assert!(!world.owner.has_ready_work(session), "it is read again");
}

fn load_work(
    world: &mut World,
    items: &[crate::contract::pubsub::WorkItem],
    next: Option<crate::contract::pubsub::WorkCursor>,
) {
    world.applied(work_available());
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["LoadWork"]);
    world.applied(Input::WorkPage {
        effect: effects[0].0,
        session: SessionId::new(PRODUCER),
        items: BoundedVec::from_slice(items, 8).unwrap(),
        next,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    assert!(world.drain().is_empty(), "a page alone grants no emission");
}

fn pubsub_flight(world: &mut World, input: Input) -> Flight {
    world.applied(input);
    submitted_flight(world)
}

/// The command that the last step submitted, its deadline and its facts.
fn submitted_flight(world: &mut World) -> Flight {
    flight_of(&world.drain())
}

/// `submitted_flight`, of the `effects` of the command.
fn flight_of(effects: &[(EffectId, Effect)]) -> Flight {
    assert_eq!(kinds(effects), ["Persist", "ArmDeadline"]);
    let (effect, Effect::Persist { command }) = &effects[0] else {
        panic!("command")
    };
    let (_, Effect::ArmDeadline { token, .. }) = effects[1] else {
        panic!("deadline")
    };
    let facts = match command.recipe.get() {
        Recipe::ConsumeDelivery(c) => CommitFacts::DeliveryConsumed {
            delivery: c.delivery,
            target: c.target,
        },
        Recipe::RetainedQos0(c) => CommitFacts::RetainedQos0Stored {
            publication: c.publication,
        },
        Recipe::RetainedPublication(c) => CommitFacts::PublicationAdmitted {
            publication: c.admission.publication,
            exchange: c.admission.source.exchange,
        },
        Recipe::UpdateSubscriptions(c) => CommitFacts::SubscriptionsChanged {
            session: c.session,
            route_revision: c.route_revision.checked_next().unwrap(),
            replays: None,
        },
        Recipe::ClaimDelivery(c) => CommitFacts::DeliveryClaimed {
            delivery: c.delivery,
            target: c.target,
            packet_id: c.packet_id,
            claim: c.operation,
        },
        Recipe::FinishDelivery(c) => CommitFacts::DeliveryFinished {
            delivery: c.delivery,
            target: c.target,
            packet_id: c.packet_id,
            claim: c.claim,
        },
        Recipe::ChangeSubscriptions(c) => CommitFacts::SubscriptionsChanged {
            session: c.session,
            route_revision: c.route_revision.checked_next().unwrap(),
            replays: None,
        },
        _ => panic!("pubsub command"),
    };
    Flight {
        effect: *effect,
        operation: command.recipe.operation(),
        deadline: token,
        facts,
    }
}

fn outgoing_puback(connection: u64, raw: u16, reason: u8) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 1,
        packet: InboundPacket::Puback {
            packet_id: crate::contract::ids::OutboundPacketId::new(raw).unwrap(),
            reason,
        },
    }
}

fn qos0_packet(connection: u64, order: u64, topic: &[u8]) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: order,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            qos: Qos::AtMostOnce,
            dup: false,
            retain: false,
            topic: bytes(topic),
            packet_id: None,
            payload: bytes(b"payload"),
        },
    }
}

#[test]
fn product_qos0_fanout_is_volatile_and_absence_is_an_owner_decision() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let _ = world.drain();
    world.applied(product_settings(11, 1));
    let _ = world.drain();
    world.applied(connect(11, b"p1-b"));
    let _ = world.drain();
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    let mut effects = world.drain();
    let mut seen = Vec::new();
    for _ in 0..8 {
        let mut continuations = Vec::new();
        for (id, effect) in effects {
            match effect {
                Effect::Continue { continuation } => continuations.push(continuation),
                other => seen.push((id, other)),
            }
        }
        if continuations.is_empty() {
            break;
        }
        for continuation in continuations {
            world.applied(Input::Continue {
                continuation,
                budget: WorkUnits::new(65536),
            });
        }
        effects = world.drain();
    }
    assert_eq!(
        kinds(&seen),
        ["EmitQos0", "Qos0Dropped"],
        "no durable recipe, invented PI, or ACK for a pure QoS0 publication"
    );
    assert!(
        matches!(&seen[1].1,Effect::Qos0Dropped{target:Some(target),reason:crate::contract::pubsub::Qos0DropReason::DestinationAbsent,..} if target.get()==3)
    );
    assert!(world.owner.slots.is_empty());
}

#[test]
fn product_qos0_subscription_grants_zero_after_known_commit() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 8));
    let _ = world.drain();
    let mut input = subscribe(CONN, 9, b"fresh");
    if let Input::Packet {
        packet: InboundPacket::Subscribe { filters, .. },
        ..
    } = &mut input
    {
        *filters = crate::contract::pubsub::FilterList::copy_from(&[
            crate::contract::pubsub::SubscriptionFilter {
                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                filter: bytes(b"fresh"),
                qos: Qos::AtMostOnce,
                identifier: None,
            },
        ])
        .unwrap();
    }
    let flight = pubsub_flight(&mut world, input);
    assert!(
        world
            .owner
            .routes
            .as_slice()
            .iter()
            .all(|r| r.topic != bytes(b"fresh"))
    );
    world.applied(committed(&flight));
    let effects = world.drain();
    assert!(
        matches!(&effects[0].1,Effect::EmitFrame{frame:OutboundFrame::Suback{results,..},..} if results.as_slice()==Some(&[0][..]))
    );
    assert_eq!(
        world
            .owner
            .routes
            .as_slice()
            .iter()
            .find(|r| r.topic == bytes(b"fresh"))
            .unwrap()
            .max_qos,
        Qos::AtMostOnce
    );
}

#[test]
fn product_qos0_durable_work_consumes_instead_of_claiming() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let _ = world.drain();
    let mut item = work_item(0);
    item.qos = Qos::AtMostOnce;
    load_work(&mut world, &[item], None);
    world.applied(work_available());
    let effects = world.drain();
    assert!(
        matches!(&effects[0].1,Effect::Persist{command} if matches!(command.recipe.get(),Recipe::ConsumeDelivery(_))),
        "QoS0 work consumes before emission and never claims a QoS1 slot"
    );
}

fn qos0_work_world() -> World {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let _ = world.drain();
    let mut item = work_item(0);
    item.qos = Qos::AtMostOnce;
    load_work(&mut world, &[item], None);
    world
}

#[test]
fn product_qos0_consumption_resolves_original_operation_and_emits_once() {
    let mut world = qos0_work_world();
    let consume = pubsub_flight(&mut world, work_available());
    world.applied(result(&consume, StoreOutcome::PendingOrUnknown));
    assert!(world.drain().is_empty());
    assert!(!world.owner.has_ready_work(SessionId::new(PRODUCER)));
    world.applied(deadline(consume.deadline));
    let resolve = world.drain();
    assert!(
        matches!(resolve[0].1,Effect::ResolveAndFence{operation} if operation==consume.operation)
    );
    world.applied(Input::StoreResult {
        effect: resolve[0].0,
        operation: consume.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(consume.facts)),
    });
    let emission = world.drain();
    assert_eq!(kinds(&emission), ["EmitQos0"]);
    world.applied(committed(&consume));
    assert!(
        world.drain().is_empty(),
        "a duplicate committed result grants no second attempt"
    );
    let connection = ConnectionKey {
        session: SessionId::new(PRODUCER),
        generation: ConnectionGeneration::new(CONN),
    };
    world.applied(Input::FrameResult {
        effect: emission[0].0,
        connection,
        progress: FrameProgress::Written {
            confirmed: 7,
            total: 7,
        },
    });
    assert!(world.drain().is_empty());
    assert!(world.owner.pubsub.deliveries.is_empty());
    let remembered = world
        .owner
        .finished
        .iter()
        .filter(|f| f.operation == consume.operation)
        .count();
    assert_eq!(
        remembered, 1,
        "a consumed operation uses one terminal-history entry"
    );
    world.applied(committed(&consume));
    assert!(world.drain().is_empty());
    world.applied(Input::FrameResult {
        effect: emission[0].0,
        connection,
        progress: FrameProgress::Written {
            confirmed: 7,
            total: 7,
        },
    });
    assert!(world.drain().is_empty());
}

#[test]
fn product_qos0_late_consumption_results_do_not_close_a_new_generation() {
    let mut world = qos0_work_world();
    let consume = pubsub_flight(&mut world, work_available());
    world.applied(product_settings(CONN + 1, 1));
    let _ = world.drain();
    world.applied(connect(CONN + 1, b"p1-producer"));
    let _ = world.drain();
    world.applied(result(
        &consume,
        StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
    ));
    assert!(
        world.drain().is_empty(),
        "the old refused command must not close the new generation"
    );
    assert_eq!(
        world.owner.connection_of(SessionId::new(PRODUCER)),
        Some(ConnectionGeneration::new(CONN + 1))
    );
}

fn volatile_world() -> World {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let _ = world.drain();
    world.applied(product_settings(11, 1));
    let _ = world.drain();
    world.applied(connect(11, b"p1-b"));
    let _ = world.drain();
    world
}

fn begin_volatile(world: &mut World, order: u64) -> Vec<(EffectId, Effect)> {
    world.applied(qos0_packet(CONN, order, b"p1/example"));
    let first = world.drain();
    assert_eq!(kinds(&first), ["Continue"]);
    let Effect::Continue { continuation } = first[0].1 else {
        panic!("continuation");
    };
    world.applied(Input::Continue {
        continuation,
        budget: WorkUnits::new(65536),
    });
    let effects = world.drain();
    let mut result = Vec::new();
    for (id, effect) in effects {
        if let Effect::Continue { continuation } = effect {
            world.applied(Input::Continue {
                continuation,
                budget: WorkUnits::new(65536),
            });
            result.extend(world.drain());
        } else {
            result.push((id, effect));
        }
    }
    result
}

/// A world for bursts: the producer on `CONN`, the two subscribers of
/// `p1/example` connected on 11 and 12, and room for a thousand
/// volatile deliveries.
fn burst_world() -> World {
    burst_world_of(1 << 22)
}

/// `burst_world` with `outgoing_bytes` for the messages on their way out, of
/// 1 MiB at most.
fn burst_world_of(outgoing_bytes: u64) -> World {
    burst_world_with(outgoing_bytes, 1 << 22, Qos::AtLeastOnce)
}

/// The same with `accepting_bytes` for the messages being accepted. Its
/// subscriptions are granted `qos`.
fn burst_world_with(outgoing_bytes: u64, accepting_bytes: u64, qos: Qos) -> World {
    burst_world_for(8, outgoing_bytes, accepting_bytes, qos)
}

/// The same with room for `deliveries` at once, 8 in the others: the window of one
/// reader.
fn burst_world_for(deliveries: u32, outgoing_bytes: u64, accepting_bytes: u64, qos: Qos) -> World {
    let mut wide = config();
    wide.max_routes = bound(5);
    wide.max_exchanges = bound(4096);
    wide.max_deliveries = bound(deliveries);
    wide.outgoing_bytes = outgoing_bytes;
    wide.payload_bytes = PayloadBytes::new(accepting_bytes);
    let mut world = World::with(wide, EPOCH, CAPACITY);
    let mut facts = fixture(EPOCH);
    if let RecoveredFact::Limits {
        max_payload_bytes, ..
    } = &mut facts[1]
    {
        *max_payload_bytes = PayloadBytes::new(1 << 20);
    }
    for fact in &mut facts {
        if let RecoveredFact::Route { max_qos, .. } = fact {
            *max_qos = qos;
        }
    }
    world.applied(page(&facts, true));
    for (connection, client) in [(CONN, &b"p1-producer"[..]), (11, b"p1-b"), (12, b"p1-c")] {
        world.applied(connect(connection, client));
        let _ = world.drain();
        let mut settings = product_settings(connection, 8);
        if let Input::ConnectionSettings {
            maximum_packet_size,
            ..
        } = &mut settings
        {
            *maximum_packet_size = 2 << 20;
        }
        world.applied(settings);
        let _ = world.drain();
    }
    world
}

/// Runs the continuation of the volatile deliveries until it rests and
/// returns what it published besides `Continue`.
fn run_volatile(world: &mut World) -> Vec<(EffectId, Effect)> {
    let mut seen = Vec::new();
    loop {
        let mut continuations = Vec::new();
        for (id, effect) in world.drain() {
            match effect {
                Effect::Continue { continuation } => continuations.push(continuation),
                other => seen.push((id, other)),
            }
        }
        if continuations.is_empty() {
            return seen;
        }
        for continuation in continuations {
            world.applied(Input::Continue {
                continuation,
                budget: WorkUnits::new(65536),
            });
        }
    }
}

/// The QoS 0 frames among `effects` for the connection `generation`:
/// their effect, their connection and the order of their publication.
fn volatile_frames(
    effects: &[(EffectId, Effect)],
    generation: u64,
) -> Vec<(EffectId, ConnectionKey, u64)> {
    effects
        .iter()
        .filter_map(|(id, effect)| match effect {
            Effect::EmitQos0 {
                connection,
                frame: Qos0Frame::Live(live),
                ..
            } if connection.generation.get() == generation => match live.origin() {
                LiveOrigin::Volatile { publication } => {
                    Some((*id, *connection, publication.ingress_order))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn frame_written(effect: EffectId, connection: ConnectionKey) -> Input {
    Input::FrameResult {
        effect,
        connection,
        progress: FrameProgress::Written {
            confirmed: 9,
            total: 9,
        },
    }
}

/// Record 0063: the owner emits a window of QoS 0 frames to a
/// connection and the next ones once half of them have left. A burst is
/// not handed whole to an output queue that drops what it cannot hold.
#[test]
fn product_qos0_burst_is_paced_by_the_window_and_resumes_in_order() {
    use std::collections::VecDeque;
    const WINDOW: usize = pubsub::QOS0_WINDOW;
    const BURST: u64 = WINDOW as u64 + 68;
    let mut world = burst_world();
    for order in 1..=BURST {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let first = run_volatile(&mut world);
    assert!(
        !kinds(&first).contains(&"Qos0Dropped"),
        "nothing is dropped for a connected subscriber"
    );
    let mut waiting = BTreeMap::new();
    let mut delivered = BTreeMap::new();
    for generation in [11, 12] {
        let frames = volatile_frames(&first, generation);
        assert_eq!(
            frames.len(),
            WINDOW,
            "one window of frames for connection {generation}"
        );
        delivered.insert(
            generation,
            frames.iter().map(|frame| frame.2).collect::<Vec<_>>(),
        );
        waiting.insert(generation, VecDeque::from(frames));
    }
    assert!(
        world.owner.pubsub.continuation.is_none(),
        "nothing runs while every connection has its window in flight"
    );

    // The writes of connection 11 complete. The core looks at it again once
    // half of its window has left: all that wait follow, for that connection, and
    // they are the next publications.
    const HALF: usize = WINDOW / 2;
    for written in 1..=HALF {
        let (effect, connection, _) = waiting.get_mut(&11).unwrap().pop_front().unwrap();
        world.applied(frame_written(effect, connection));
        let next = run_volatile(&mut world);
        assert!(volatile_frames(&next, 12).is_empty());
        let frames = volatile_frames(&next, 11);
        assert_eq!(frames.len(), if written < HALF { 0 } else { 68 });
        for frame in frames {
            delivered.get_mut(&11).unwrap().push(frame.2);
            waiting.get_mut(&11).unwrap().push_back(frame);
        }
    }

    // Every write completes in its turn.
    while let Some((&generation, _)) = waiting.iter().find(|(_, frames)| !frames.is_empty()) {
        let (effect, connection, _) = waiting.get_mut(&generation).unwrap().pop_front().unwrap();
        world.applied(frame_written(effect, connection));
        let next = run_volatile(&mut world);
        assert!(!kinds(&next).contains(&"Qos0Dropped"));
        for other in [11, 12] {
            for frame in volatile_frames(&next, other) {
                delivered.get_mut(&other).unwrap().push(frame.2);
                waiting.get_mut(&other).unwrap().push_back(frame);
            }
        }
    }
    for generation in [11, 12] {
        assert_eq!(
            delivered[&generation],
            (1..=BURST).collect::<Vec<_>>(),
            "connection {generation} has the burst whole and in order"
        );
    }
    assert!(world.owner.pubsub.volatile.is_empty());
    assert!(world.owner.pubsub.continuation.is_none());
}

/// The volatile deliveries to `session` that `effects` drop: the order
/// of their publication and the reason.
fn dropped(
    effects: &[(EffectId, Effect)],
    session: u64,
) -> Vec<(u64, crate::contract::pubsub::Qos0DropReason)> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Qos0Dropped {
                origin:
                    crate::contract::pubsub::Qos0Origin::Live(LiveOrigin::Volatile { publication }),
                target: Some(target),
                reason,
                ..
            } if target.get() == session => Some((publication.ingress_order, *reason)),
            _ => None,
        })
        .collect()
}

/// Record 0063: a connection keeps a bounded number of deliveries
/// waiting for its window. Past it the oldest of them are dropped, the
/// others keep their order, and the other connection is served the same.
#[test]
fn product_qos0_past_what_a_connection_keeps_waiting_the_oldest_is_dropped() {
    use crate::contract::pubsub::Qos0DropReason;
    use std::collections::VecDeque;
    const WINDOW: usize = pubsub::QOS0_WINDOW;
    const KEPT: u64 = (WINDOW + pubsub::QOS0_PARKED) as u64;
    const LOST: u64 = 44;
    const BURST: u64 = KEPT + LOST;
    let mut world = burst_world();
    for order in 1..=BURST {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let first = run_volatile(&mut world);
    // Sessions 2 and 3 are the subscribers, on connections 11 and 12.
    for (session, generation) in [(2, 11), (3, 12)] {
        assert_eq!(volatile_frames(&first, generation).len(), WINDOW);
        assert_eq!(
            dropped(&first, session),
            (1..=LOST)
                .map(|order| (WINDOW as u64 + order, Qos0DropReason::OutputSaturated))
                .collect::<Vec<_>>(),
            "session {session}"
        );
    }
    let waiting = 2 * pubsub::QOS0_PARKED;
    assert_eq!(world.owner.pubsub.volatile.len(), waiting);
    let mut waiting: VecDeque<_> = [11, 12]
        .iter()
        .flat_map(|generation| volatile_frames(&first, *generation))
        .collect();
    let mut delivered = BTreeMap::from([(11, WINDOW as u64), (12, WINDOW as u64)]);
    while let Some((effect, connection, _)) = waiting.pop_front() {
        world.applied(frame_written(effect, connection));
        let next = run_volatile(&mut world);
        assert!(!kinds(&next).contains(&"Qos0Dropped"));
        for generation in [11, 12] {
            for frame in volatile_frames(&next, generation) {
                let count = delivered.get_mut(&generation).unwrap();
                *count += 1;
                assert_eq!(frame.2, LOST + *count, "connection {generation} in order");
                waiting.push_back(frame);
            }
        }
    }
    assert_eq!(delivered, BTreeMap::from([(11, KEPT), (12, KEPT)]));
    assert!(world.owner.pubsub.volatile.is_empty());
}

/// Each client takes a message for each that comes, with nearly as many waiting
/// as it may keep. It loses none: its output is asked for the first place then,
/// not for half of the window.
#[test]
fn a_client_that_keeps_up_near_its_limit_loses_no_qos0_message() {
    use std::collections::VecDeque;
    const WAIT: u64 = (pubsub::QOS0_WINDOW + pubsub::QOS0_PARKED) as u64 - 20;
    let mut world = burst_world();
    for order in 1..=WAIT {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let first = run_volatile(&mut world);
    let mut outputs = [11, 12].map(|to| VecDeque::from(volatile_frames(&first, to)));
    for order in WAIT + 1..=WAIT + 500 {
        for output in &mut outputs {
            let (effect, connection, _) = output.pop_front().expect("a full window");
            world.applied(frame_written(effect, connection));
        }
        world.applied(qos0_packet(CONN, order, b"p1/example"));
        let next = run_volatile(&mut world);
        assert!(losses(&next).is_empty(), "{order}");
        for (output, to) in outputs.iter_mut().zip([11, 12]) {
            output.extend(volatile_frames(&next, to));
        }
    }
}

/// A message counts its payload once, and a part for each receiver. Those
/// the queue has no room for lose it, the others have it: the drop is told
/// once, with their number, and the one served first is not always the same.
#[test]
fn a_full_qos0_queue_serves_the_receivers_it_has_room_for() {
    use crate::contract::pubsub::Qos0DropReason;
    let part = pubsub::RECEIVER_BYTES + bytes(b"p1/example").len() as u64;
    let length = bytes(b"payload").len() as u64;
    let mut world = burst_world_of((length + 2 * part) + (length + part));
    let publish = |world: &mut World, order| {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
        let said = run_volatile(world);
        let lost: Vec<_> = said
            .iter()
            .filter_map(|(_, effect)| match effect {
                Effect::Qos0Dropped {
                    target,
                    receivers,
                    reason,
                    ..
                } => Some((*target, *receivers, *reason)),
                _ => None,
            })
            .collect();
        (
            [11, 12].map(|generation| volatile_frames(&said, generation)),
            lost,
        )
    };
    let counts = |frames: &[Vec<_>; 2]| [frames[0].len(), frames[1].len()];
    let none_of = |receivers| vec![(None, receivers, Qos0DropReason::CapacityExceeded)];

    let (both, lost) = publish(&mut world, 1);
    assert_eq!((counts(&both), lost), ([1, 1], vec![]));
    let (one, lost) = publish(&mut world, 2);
    assert_eq!((counts(&one), lost), ([1, 0], none_of(1)));
    let (full, lost) = publish(&mut world, 3);
    assert_eq!((counts(&full), lost), ([0, 0], none_of(2)));

    // The frame of the second leaves: its payload and its part are free.
    world.applied(frame_written(one[0][0].0, one[0][0].1));
    let (other, lost) = publish(&mut world, 5);
    assert_eq!((counts(&other), lost), ([0, 1], none_of(1)));

    // One of the two frames of the first leaves: a part, not the payload.
    world.applied(frame_written(both[0][0].0, both[0][0].1));
    let (still, lost) = publish(&mut world, 6);
    assert_eq!((counts(&still), lost), ([0, 0], none_of(2)));
    world.applied(frame_written(both[1][0].0, both[1][0].1));
    let (both, lost) = publish(&mut world, 7);
    assert_eq!((counts(&both), lost), ([1, 1], vec![]));
}

/// The producer's message `order`, with a payload of `length` bytes.
fn qos0_of(order: u64, length: usize) -> Input {
    let mut packet = qos0_packet(CONN, order, b"p1/example");
    if let Input::Packet {
        packet: InboundPacket::Publish { payload, .. },
        ..
    } = &mut packet
    {
        *payload = SharedBytes::copy_from(&vec![b'p'; length], length).unwrap();
    }
    packet
}

/// The drops told in `effects`: whom each names, how many it counts, and why.
fn losses(
    effects: &[(EffectId, Effect)],
) -> Vec<(Option<u64>, u32, crate::contract::pubsub::Qos0DropReason)> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Qos0Dropped {
                target,
                receivers,
                reason,
                ..
            } => Some((target.map(SessionId::get), *receivers, *reason)),
            _ => None,
        })
        .collect()
}

/// The frames of a connection hold 256 KiB, or one longer message. The next
/// ones wait, and leave once half of these are written.
#[test]
fn the_window_of_a_connection_counts_its_bytes() {
    let mut world = burst_world();
    let orders = |sent: &[(EffectId, Effect)]| {
        let frames = volatile_frames(sent, 11);
        frames.iter().map(|frame| frame.2).collect::<Vec<_>>()
    };
    for order in 1..=4 {
        world.applied(qos0_of(order, 100 << 10));
    }
    world.applied(qos0_of(5, 300 << 10));
    world.applied(qos0_of(6, 1));
    let sent = run_volatile(&mut world);
    assert_eq!(orders(&sent), [1, 2, 3], "the third passes the limit");
    let mut frames = volatile_frames(&sent, 11);
    let mut seen = Vec::new();
    for _ in 0..6 {
        let (effect, connection, _) = frames.remove(0);
        world.applied(frame_written(effect, connection));
        let sent = run_volatile(&mut world);
        seen.push(orders(&sent));
        frames.extend(volatile_frames(&sent, 11));
    }
    // Two of the three first, then all of the others: 400 KiB are left with one
    // of them.
    assert_eq!(seen, [vec![], vec![4, 5], vec![], vec![], vec![6], vec![]]);
}

/// A turn of the runtime tells the owner of all the frames written since the
/// last one: a client gets in a turn what it may have in flight, no more. One
/// that takes all it is given gets twice as much the next time. It begins again
/// once it has it all and nothing waits.
#[test]
fn a_client_that_reads_gets_long_messages_in_few_turns() {
    const COUNT: u64 = 64;
    let mut world = burst_world_of(1 << 24);
    for order in 1..=COUNT {
        world.applied(qos0_of(order, 64 << 10));
    }
    let mut frames = volatile_frames(&run_volatile(&mut world), 11);
    let (mut turns, mut read) = (Vec::new(), Vec::new());
    while !frames.is_empty() {
        turns.push(frames.len());
        for (effect, connection, order) in frames {
            read.push(order);
            world.applied(frame_written(effect, connection));
        }
        frames = volatile_frames(&run_volatile(&mut world), 11);
    }
    assert_eq!(read, (1..=COUNT).collect::<Vec<_>>());
    assert_eq!(turns, [4, 8, 16, 32, 4]);
    for order in 1..=8 {
        world.applied(qos0_of(COUNT + order, 64 << 10));
    }
    let frames = volatile_frames(&run_volatile(&mut world), 11);
    assert_eq!(frames.len(), 4, "it begins again");
}

/// It took all it had before the next one came. The core learns it only then:
/// that client did not wait for the broker, and gets no more.
#[test]
fn a_client_that_had_taken_all_already_gets_no_more() {
    let mut world = burst_world_of(1 << 24);
    for burst in 0..4 {
        for order in 1..=12 {
            world.applied(qos0_of(12 * burst + order, 64 << 10));
            if order == 4 {
                for (effect, connection, _) in volatile_frames(&run_volatile(&mut world), 11) {
                    world.applied(frame_written(effect, connection));
                }
            }
        }
        let mut frames = volatile_frames(&run_volatile(&mut world), 11);
        assert_eq!(frames.len(), 4, "of the 8 that wait");
        // One left each time: it is never without something to write.
        while !frames.is_empty() {
            let (effect, connection, _) = frames.remove(0);
            world.applied(frame_written(effect, connection));
            frames.extend(volatile_frames(&run_volatile(&mut world), 11));
        }
    }
}

/// One that has something left to write each time is not waiting for the
/// broker: it gets no more than 256 KiB, however long it goes on. Neither does
/// one that took all it had, once nothing waited for it any more.
#[test]
fn a_client_gets_more_only_if_it_took_all_while_others_waited() {
    let mut world = burst_world_of(1 << 24);
    let mut order = 0;
    let mut frames = Vec::new();
    for turn in 0..100 {
        order += 1;
        world.applied(qos0_of(order, 64 << 10));
        if turn > 10 {
            let (effect, connection, _) = frames.remove(0);
            world.applied(frame_written(effect, connection));
        }
        frames.extend(volatile_frames(&run_volatile(&mut world), 11));
        assert!(frames.len() <= 4, "{} at turn {turn}", frames.len());
    }
    while !frames.is_empty() {
        for (effect, connection, _) in core::mem::take(&mut frames) {
            world.applied(frame_written(effect, connection));
        }
        frames = volatile_frames(&run_volatile(&mut world), 11);
    }
    for _ in 0..8 {
        order += 1;
        world.applied(qos0_of(order, 64 << 10));
    }
    let frames = volatile_frames(&run_volatile(&mut world), 11);
    assert_eq!(frames.len(), 4, "it begins again");
}

/// Short messages are held back by their number, not by their bytes: taking
/// them all gives no more bytes, however many times. The long ones that come
/// after them are four at a time.
#[test]
fn short_messages_give_no_more_bytes_to_their_client() {
    let mut world = burst_world_of(1 << 24);
    let mut order = 0;
    let mut frames = Vec::new();
    for turn in 0..7 {
        for _ in 0..300 {
            order += 1;
            world.applied(qos0_of(order, 1_000));
        }
        for (effect, connection, _) in core::mem::take(&mut frames) {
            world.applied(frame_written(effect, connection));
        }
        frames = volatile_frames(&run_volatile(&mut world), 11);
        assert_eq!(frames.len(), 224, "turn {turn}");
    }
    let short = order;
    for _ in 0..16 {
        order += 1;
        world.applied(qos0_of(order, 64 << 10));
    }
    let mut turns = Vec::new();
    while !frames.is_empty() {
        let long = frames.iter().filter(|frame| frame.2 > short).count();
        if long > 0 {
            turns.push(long);
        }
        for (effect, connection, _) in core::mem::take(&mut frames) {
            world.applied(frame_written(effect, connection));
        }
        frames = volatile_frames(&run_volatile(&mut world), 11);
    }
    // The first ones leave beside the last short ones, up to 256 KiB.
    assert!((3..=4).contains(&turns[0]), "{turns:?}");
    assert!(turns[1] <= 8, "{turns:?}");
    assert_eq!(turns.iter().sum::<usize>(), 16);
}

/// Frames that end without being written say nothing of what the client takes.
#[test]
fn a_frame_that_was_not_written_gives_no_more_to_its_client() {
    let mut world = burst_world_of(1 << 24);
    for order in 1..=16 {
        world.applied(qos0_of(order, 64 << 10));
    }
    let mut frames = volatile_frames(&run_volatile(&mut world), 11);
    for turn in 0..4 {
        assert_eq!(frames.len(), 4, "turn {turn}");
        for (effect, connection, _) in frames {
            world.applied(Input::Qos0EmitRefused {
                effect,
                connection,
                reason: crate::contract::pubsub::Qos0DropReason::MessageExpired,
            });
        }
        frames = volatile_frames(&run_volatile(&mut world), 11);
    }
    assert!(frames.is_empty());
}

/// A client that read quickly stops: it keeps what it was given, a quarter of
/// the room and no more. The other one goes on with half of what is left of half
/// of the room, and never waits for the end of the first.
#[test]
fn a_client_that_stops_leaves_room_in_flight_for_the_others() {
    let mut world = burst_world_of(4 << 20);
    let mut order = 0;
    let mut turn = |world: &mut World, frames: &mut [Vec<_>; 2], reads: [bool; 2]| {
        for _ in 0..40 {
            order += 1;
            world.applied(qos0_of(order, 64 << 10));
        }
        for (client, reads) in reads.into_iter().enumerate() {
            if reads {
                for (effect, connection, _) in core::mem::take(&mut frames[client]) {
                    world.applied(frame_written(effect, connection));
                }
            }
        }
        let sent = run_volatile(world);
        frames[0].extend(volatile_frames(&sent, 11));
        frames[1].extend(volatile_frames(&sent, 12));
        [frames[0].len(), frames[1].len()]
    };
    let mut frames = [Vec::new(), Vec::new()];
    for _ in 0..8 {
        turn(&mut world, &mut frames, [true, false]);
    }
    let [first, second] = turn(&mut world, &mut frames, [true, false]);
    assert_eq!(second, 4, "it never took anything");
    // Half of the room is 32 messages, less those that only the second one has.
    assert!((13..=15).contains(&first), "{first}");
    for _ in 0..8 {
        turn(&mut world, &mut frames, [false, true]);
    }
    // The first one had its part of what the second one gave back.
    let [first, second] = turn(&mut world, &mut frames, [false, true]);
    assert!((13..=16).contains(&first), "{first}");
    let rest = 32 - first;
    assert!((rest / 2 - 1..=rest / 2 + 1).contains(&second), "{second}");
}

/// Whatever two clients take and whenever, for messages of any length: one that
/// never took all it was given has less than 256 KiB in flight and one message;
/// any gets one more only if it has less than what is left of half of the room,
/// or than 256 KiB.
/// Each message leaves once or is told lost.
#[test]
fn what_is_in_flight_follows_what_the_clients_take_and_the_free_room() {
    const LIMIT: u64 = 4 << 20;
    const FLOOR: u64 = 256 << 10;
    const LONGEST: u64 = 300 << 10;
    type Frame = (EffectId, ConnectionKey, u64);
    let bytes = |lengths: &[u64], frames: &mut dyn Iterator<Item = &Frame>| -> u64 {
        let orders: BTreeSet<_> = frames.map(|frame| frame.2).collect();
        orders.iter().map(|order| lengths[*order as usize]).sum()
    };
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut draw = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let mut past = 0;
    for run in 0..16 {
        let habits = [run % 4, run / 4];
        let mut world = burst_world_of(LIMIT);
        let mut lengths = vec![0];
        let mut frames: [Vec<Frame>; 2] = Default::default();
        let mut took_all = [false; 2];
        let (mut sent, mut lost) = (0, 0);
        for step in 0..160 {
            let ends = step >= 120;
            for _ in 0..if ends { 0 } else { draw(12) } {
                let length = match draw(4) {
                    0 => 1 + draw(100),
                    1 => 1 << 10,
                    2 => 64 << 10,
                    _ => 1 + draw(LONGEST),
                };
                world.applied(qos0_of(lengths.len() as u64, length as usize));
                lengths.push(length);
            }
            for (client, frames) in frames.iter_mut().enumerate() {
                let count = match habits[client] {
                    _ if ends => frames.len(),
                    // All, some, all but one, and all until it stops.
                    0 => frames.len(),
                    1 => draw(frames.len() as u64 + 1) as usize,
                    2 => frames.len().saturating_sub(1),
                    _ if step < 60 => frames.len(),
                    _ => 0,
                };
                took_all[client] |= count > 0 && count == frames.len();
                for (effect, connection, _) in frames.drain(..count) {
                    world.applied(frame_written(effect, connection));
                }
            }
            let effects = run_volatile(&mut world);
            lost += losses(&effects).iter().map(|lost| lost.1).sum::<u32>();
            for effect in &effects {
                let effect = core::slice::from_ref(effect);
                for (client, generation) in [(0, 11), (1, 12)] {
                    for frame in volatile_frames(effect, generation) {
                        let writing = bytes(&lengths, &mut frames[client].iter());
                        let all = bytes(&lengths, &mut frames.iter().flatten());
                        let free = (LIMIT / 2).saturating_sub(all);
                        assert!(took_all[client] || writing < FLOOR, "{writing}");
                        // The other one may have had a message since this one
                        // came among those to serve.
                        assert!(writing < FLOOR.max(free + LONGEST), "{writing}, {free}");
                        past += u32::from(writing >= FLOOR);
                        frames[client].push(frame);
                        sent += 1;
                    }
                }
            }
        }
        assert!(frames.iter().all(Vec::is_empty));
        assert_eq!(world.owner.pubsub.volatile.counted(), 0);
        assert_eq!(sent + lost, 2 * (lengths.len() as u32 - 1));
    }
    assert!(past > 100, "{past} went past 256 KiB");
}

/// One client does not read and one does: the messages that wait at the first
/// make the room of all, the oldest first, and the second loses nothing. Each
/// time is told once, with the number of the messages.
#[test]
fn a_client_that_does_not_read_makes_the_room_of_the_qos0_messages() {
    use crate::contract::pubsub::Qos0DropReason;
    const LENGTH: usize = 10 << 10;
    const COUNT: u64 = 400;
    let mut world = burst_world_of(1 << 20);
    let (mut read, mut slow) = (Vec::new(), Vec::new());
    let (mut told, mut lost) = (0, 0);
    for order in 1..=COUNT {
        world.applied(qos0_of(order, LENGTH));
        let sent = run_volatile(&mut world);
        for (effect, connection, order) in volatile_frames(&sent, 12) {
            read.push(order);
            world.applied(frame_written(effect, connection));
        }
        slow.extend(volatile_frames(&sent, 11));
        for (target, receivers, reason) in losses(&sent) {
            assert_eq!(reason, Qos0DropReason::OutputSaturated);
            assert!(target.is_none_or(|target| target == 2));
            told += 1;
            lost += u64::from(receivers);
        }
        assert!(world.owner.pubsub.volatile.counted() <= 1 << 20);
    }
    assert_eq!(read, (1..=COUNT).collect::<Vec<_>>());
    assert_eq!(world.owner.take_qos0_lack(), None);
    // A sixteenth of the room is six of these messages.
    assert!(
        told > 0 && lost / told >= 5,
        "{lost} lost, told {told} times"
    );
    // It has the first ones that were on their way, and the last ones.
    let first = slow.len() as u64;
    let mut next = 0;
    while next < slow.len() {
        let (effect, connection, _) = slow[next];
        world.applied(frame_written(effect, connection));
        slow.extend(volatile_frames(&run_volatile(&mut world), 11));
        next += 1;
    }
    let orders: Vec<_> = slow.iter().map(|frame| frame.2).collect();
    let kept = (1..=first).chain(first + lost + 1..=COUNT);
    assert_eq!(orders, kept.collect::<Vec<_>>());
}

/// A burst of messages of 1 MiB to clients that read them after it: the room
/// is full of the first one and of the last ones, as many as it has room for.
#[test]
fn a_burst_of_long_messages_leaves_the_room_full() {
    const LENGTH: usize = 1 << 20;
    for count in 4..=12 {
        let mut world = burst_world_of(4 << 20);
        let mut orders = Vec::new();
        let mut frames = Vec::new();
        for order in 1..=count {
            world.applied(qos0_of(order, LENGTH));
            frames.extend(volatile_frames(&run_volatile(&mut world), 11));
        }
        while let Some((effect, connection, order)) = frames.pop() {
            orders.push(order);
            world.applied(frame_written(effect, connection));
            frames.extend(volatile_frames(&run_volatile(&mut world), 11));
        }
        assert_eq!(orders, [1, count - 1, count]);
    }
}

/// What is being written fills the room by itself: nothing that waits can make
/// it, and the message is lost. It says how much it lacks, with a sixteenth
/// more, and who holds the room.
#[test]
fn a_qos0_message_that_lacks_room_knows_who_holds_it() {
    use crate::contract::pubsub::Qos0DropReason;
    // Room for the first message and what it counts for two receivers.
    const LIMIT: u64 = (1 << 20) + (1 << 10);
    let none = vec![(None, 2, Qos0DropReason::CapacityExceeded)];
    let mut world = burst_world_of(LIMIT);
    world.applied(qos0_of(1, 1 << 20));
    let first = run_volatile(&mut world);
    assert!(losses(&first).is_empty());
    assert_eq!(world.owner.take_qos0_lack(), None);

    world.applied(qos0_of(2, 1 << 10));
    assert_eq!(losses(&run_volatile(&mut world)), none);
    let missing = world.owner.take_qos0_lack().expect("it had no room");
    let over = world.owner.pubsub.volatile.counted() + (1 << 10) - LIMIT;
    assert!((over..over + (1 << 16) + 1024).contains(&missing.bytes));
    assert_eq!((missing.places, world.owner.take_qos0_lack()), (0, None));
    let (one, other) = (volatile_frames(&first, 12), volatile_frames(&first, 11));
    let mut holders: Vec<_> = (world.owner.qos0_holders(|_| None).iter())
        .map(|holder| (holder.connection, holder.room.places))
        .collect();
    holders.sort_by_key(|(connection, _)| connection.generation);
    assert_eq!(holders, [(other[0].1, 0), (one[0].1, 0)], "none waits");
    // One of the two has written it all, and nobody told the core.
    let written =
        crate::contract::live::OutputMark::new(1, (1 << 20) + bytes(b"p1/example").len() as u64);
    let gone = |connection| (connection == one[0].1).then_some(written);
    let holders = world.owner.qos0_holders(gone);
    assert_eq!(holders.len(), 1);
    assert_eq!(holders[0].connection, other[0].1);

    for (effect, connection, _) in one.iter().chain(&other) {
        world.applied(frame_written(*effect, *connection));
    }
    assert_eq!(world.owner.pubsub.volatile.counted(), 0);
    world.applied(qos0_of(3, 1 << 20));
    assert!(losses(&run_volatile(&mut world)).is_empty());
}

/// The transport of `connection` ends. The tables of `burst_world` are
/// wide: a close costs more work there than the grant of the other tests.
fn close_wide(world: &mut World, connection: u64) {
    let grant = TurnGrant {
        work_limit: WorkUnits::new(1 << 16),
    };
    let outcome = world.owner.step(transport_closed(connection), grant);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
}

/// The producer's message `order` at QoS 0 to sessions 2 and 3, with RETAIN.
fn retained_qos0_packet(order: u64) -> Input {
    let mut packet = qos0_packet(CONN, order, b"p1/example");
    if let Input::Packet {
        packet: InboundPacket::Publish { retain, .. },
        ..
    } = &mut packet
    {
        *retain = true;
    }
    packet
}

/// The producer's message `order` at QoS 0, retained, for sessions 2 and 3,
/// session 2 absent: its command and what else the step sent.
fn retained_qos0_to_one_absent(
    world: &mut World,
    order: u64,
) -> (EffectId, Command, Vec<(EffectId, Effect)>) {
    world.owner.lifecycle_enabled = true;
    close_wide(world, 11);
    let _ = world.drain();
    world.applied(retained_qos0_packet(order));
    let mut sent = run_volatile(world);
    let at = sent
        .iter()
        .position(|(_, effect)| matches!(effect, Effect::Persist { .. }))
        .expect("a command");
    let (effect, Effect::Persist { command }) = sent.remove(at) else {
        unreachable!()
    };
    (effect, command, sent)
}

/// A connected session gets a retained QoS 0 message at once, by the lane
/// of the live ones: the store gets a copy for the absent one only.
#[test]
fn a_retained_qos0_message_is_stored_for_the_absent_sessions_only() {
    let mut world = burst_world();
    let (_, command, sent) = retained_qos0_to_one_absent(&mut world, 1);
    let Recipe::RetainedQos0(value) = command.recipe.get() else {
        panic!("{command:?}")
    };
    let stored: Vec<_> = value
        .targets
        .as_slice()
        .iter()
        .map(|target| target.session)
        .collect();
    assert_eq!(stored, [SessionId::new(2)]);
    let frames = volatile_frames(&sent, 12);
    assert_eq!(frames.len(), 1, "{sent:?}");
}

/// The reasons of the records without a target in `effects`.
fn lost_for_all(effects: &[(EffectId, Effect)]) -> Vec<crate::contract::pubsub::Qos0DropReason> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Qos0Dropped {
                target: None,
                reason,
                ..
            } => Some(*reason),
            _ => None,
        })
        .collect()
}

/// A retained QoS 0 message for two receivers where an admission takes one:
/// the drop is recorded, and the command that keeps its value is sent.
fn retained_qos0_to_too_many() -> (World, EffectId, Command) {
    use crate::contract::pubsub::Qos0DropReason;
    let mut facts = fixture(EPOCH);
    facts[1] = RecoveredFact::Limits {
        max_targets_per_admission: 1,
        max_topic_bytes: 16,
        max_payload_bytes: PayloadBytes::new(8),
    };
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&facts, true));
    world.applied(connect(CONN, b"p1-producer"));
    world.applied(product_settings(CONN, 8));
    let _ = world.drain();
    world.owner.lifecycle_enabled = true;
    world.applied(retained_qos0_packet(1));
    let sent = run_volatile(&mut world);
    assert_eq!(lost_for_all(&sent), [Qos0DropReason::CapacityExceeded]);
    let (effect, command) = only_command(sent);
    (world, effect, command)
}

fn only_command(effects: Vec<(EffectId, Effect)>) -> (EffectId, Command) {
    let mut commands = effects.into_iter().filter_map(|(id, effect)| match effect {
        Effect::Persist { command } => Some((id, command)),
        _ => None,
    });
    let only = commands.next().expect("a command");
    assert!(commands.next().is_none(), "one command");
    only
}

/// What the store's answer to `command` brings out.
fn answer_to(
    world: &mut World,
    effect: EffectId,
    command: &Command,
    outcome: StoreOutcome,
) -> Vec<(EffectId, Effect)> {
    world.applied(Input::StoreResult {
        effect,
        operation: command.recipe.operation(),
        reply: StoreReply::Outcome(outcome),
    });
    run_volatile(world)
}

/// The store had no room for the value of `command` either.
fn without_its_value(command: &Command) -> StoreOutcome {
    let Recipe::RetainedQos0(value) = command.recipe.get() else {
        panic!("{command:?}")
    };
    StoreOutcome::Committed(CommitFacts::RetainedQos0Short {
        publication: value.publication,
        value: false,
    })
}

/// The deadline at which a command the store fenced is issued again.
fn kept_until(effects: &[(EffectId, Effect)]) -> DeadlineToken {
    let armed = effects.iter().find_map(|(_, effect)| match effect {
        Effect::ArmDeadline { token, .. } => Some(*token),
        _ => None,
    });
    armed.expect("armed")
}

/// A retained QoS 0 message for more receivers than an admission takes is
/// dropped for all of them. Its value still replaces the one of its topic; if
/// the store has no room for that one either, the message is lost once: it
/// has one record.
#[test]
fn a_retained_qos0_message_for_too_many_receivers_keeps_its_value() {
    let (mut world, effect, command) = retained_qos0_to_too_many();
    let Recipe::RetainedQos0(value) = command.recipe.get() else {
        panic!("{command:?}")
    };
    assert!(value.targets.is_empty());
    assert_eq!(value.costs.references, References::new(1));
    let said = answer_to(&mut world, effect, &command, without_its_value(&command));
    assert!(lost_for_all(&said).is_empty(), "{said:?}");
}

/// The first reason is the one recorded, whatever the store answers after it.
#[test]
fn a_retained_qos0_message_lost_then_refused_has_one_record() {
    let (mut world, effect, command) = retained_qos0_to_too_many();
    let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
    let said = answer_to(&mut world, effect, &command, refused);
    assert!(lost_for_all(&said).is_empty(), "{said:?}");
}

/// A command issued again is still that of a message whose loss is recorded,
/// and so is one that its session leaves behind.
#[test]
fn a_retained_qos0_message_lost_then_fenced_has_one_record() {
    let fenced = StoreOutcome::RejectedCertain(RejectReason::Fenced);
    let again = |token| Input::Deadline {
        token,
        now: LogicalTime::new(10_000),
    };
    let (mut world, effect, command) = retained_qos0_to_too_many();
    let kept = kept_until(&answer_to(&mut world, effect, &command, fenced));
    world.applied(again(kept));
    let (effect, command) = only_command(run_volatile(&mut world));
    let said = answer_to(&mut world, effect, &command, without_its_value(&command));
    assert!(lost_for_all(&said).is_empty(), "{said:?}");

    let (mut world, effect, command) = retained_qos0_to_too_many();
    let kept = kept_until(&answer_to(&mut world, effect, &command, fenced));
    world
        .owner
        .retire_session(SessionId::new(1))
        .expect("the publisher's");
    world.applied(again(kept));
    let said = run_volatile(&mut world);
    assert!(world.owner.pubsub.retained.is_empty());
    assert!(lost_for_all(&said).is_empty(), "{said:?}");
}

/// The queue of the connected receivers has no room for the message, and the
/// store has none for its value nor for the copy of the absent one: each loss
/// has its record, with its own receivers.
#[test]
fn a_retained_qos0_message_without_room_twice_has_a_record_for_each() {
    use crate::contract::pubsub::Qos0DropReason;
    // The first message takes the queue whatever it counts, and more is lost.
    let mut world = burst_world_of(1);
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    let sent = run_volatile(&mut world);
    assert_eq!(volatile_frames(&sent, 12).len(), 1);
    let (effect, command, sent) = retained_qos0_to_one_absent(&mut world, 2);
    assert_eq!(lost_for_all(&sent), [Qos0DropReason::CapacityExceeded]);
    assert!(volatile_frames(&sent, 12).is_empty(), "{sent:?}");
    let said = answer_to(&mut world, effect, &command, without_its_value(&command));
    assert_eq!(lost_for_all(&said), [Qos0DropReason::CapacityExceeded]);
}

/// Sessions 1 and 2 connected, session 3 absent, and `payload` published
/// with RETAIN at QoS 0 by session 1: its command.
fn retained_qos0_submitted(payload: &[u8]) -> (World, EffectId, Command) {
    let mut world = product_world();
    world.owner.lifecycle_enabled = true;
    world.applied(connect(11, b"p1-b"));
    world.applied(product_settings(CONN, 8));
    world.applied(product_settings(11, 8));
    let _ = world.drain();
    let mut message = retained_qos0_packet(1);
    if let Input::Packet {
        packet: InboundPacket::Publish { payload: value, .. },
        ..
    } = &mut message
    {
        *value = bytes(payload);
    }
    world.applied(message);
    let (effect, command) = only_command(run_volatile(&mut world));
    (world, effect, command)
}

/// The delay of the fenced `command` ends. It stays kept while the route
/// revision may move, and once `answer` is applied it goes with the revision
/// that follows it: with its own, the store would refuse the value.
fn goes_behind(world: &mut World, command: &Command, kept: DeadlineToken, answer: Input) {
    let due = || Input::Deadline {
        token: kept,
        now: LogicalTime::new(10_000),
    };
    let refused = world.step(due());
    assert!(
        matches!(
            &refused,
            StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResultDelivered
        ),
        "{refused:?}"
    );
    assert!(world.owner.retained_kept_until(kept));
    // No change joins those that it waits for.
    assert_ne!(world.owner.changes_in_flight(), ChangesInFlight::Open);
    gc_apply(world, answer);
    let _ = run_volatile(world);
    world.applied(due());
    let (_, issued) = only_command(run_volatile(world));
    let (Recipe::RetainedQos0(first), Recipe::RetainedQos0(again)) =
        (command.recipe.get(), issued.recipe.get())
    else {
        panic!("{issued:?}")
    };
    let next = first.route_revision.checked_next().unwrap();
    assert_eq!(again.route_revision, next);
    assert_eq!(again.topic, first.topic);
    assert_eq!(issued.payload, command.payload);
}

/// A SUBSCRIBE or an UNSUBSCRIBE open when the delay of a fenced retained
/// message ends, whether it entered before the fence or after it: a value
/// and an empty payload.
#[test]
fn a_fenced_retained_qos0_message_goes_behind_an_open_subscription_change() {
    let fenced = StoreOutcome::RejectedCertain(RejectReason::Fenced);
    let joins: fn() -> Input = || subscribe(11, 9, b"fresh");
    let leaves: fn() -> Input = || unsubscribe(11, 9, b"p1/example");
    for payload in [&b"payload"[..], b""] {
        for (before_the_fence, change) in [(true, joins), (true, leaves), (false, leaves)] {
            let (mut world, effect, command) = retained_qos0_submitted(payload);
            // A SUBSCRIBE may have copies to store: a turn with room for them.
            let submit = |world: &mut World| {
                gc_apply(world, change());
                submitted_flight(world)
            };
            let early = before_the_fence.then(|| submit(&mut world));
            let kept = kept_until(&answer_to(&mut world, effect, &command, fenced));
            let open = early.unwrap_or_else(|| submit(&mut world));
            goes_behind(&mut world, &command, kept, committed(&open));
        }
    }
}

/// The end of a session, which takes its routes, open at that moment.
#[test]
fn a_fenced_retained_qos0_message_goes_behind_an_open_session_command() {
    use crate::contract::session::{SessionCancellations, SessionChange, SessionEndReason};
    let fenced = StoreOutcome::RejectedCertain(RejectReason::Fenced);
    let (mut world, effect, command) = retained_qos0_submitted(b"payload");
    let kept = kept_until(&answer_to(&mut world, effect, &command, fenced));
    let session = SessionId::new(2);
    gc_apply(
        &mut world,
        Input::EndSession {
            connection: ConnectionKey {
                session,
                generation: ConnectionGeneration::new(11),
            },
            opened_by: None,
            reason: SessionEndReason::Disconnect,
        },
    );
    let (effect, end) = only_command(run_volatile(&mut world));
    let ended = Input::StoreResult {
        effect,
        operation: end.recipe.operation(),
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Closed {
                session,
                route_revision: Revision::new(4),
                cancelled: SessionCancellations {
                    inbound: 0,
                    deliveries: 0,
                    routes: 1,
                },
            },
        ))),
    };
    goes_behind(&mut world, &command, kept, ended);
}

/// One work turn of `session`: the read of the store it asks for, if any.
fn work_turn(world: &mut World, session: SessionId) -> Option<EffectId> {
    world.applied(Input::WorkAvailable { session });
    let waiting = world
        .owner
        .pubsub
        .connections
        .loading_of(world.owner.connection_of(session).expect("connected"));
    waiting.map(|read| read.effect)
}

/// The read `effect` of `session` finds nothing more.
fn nothing_stored(world: &mut World, session: SessionId, effect: EffectId) {
    world.applied(Input::WorkPage {
        effect,
        session,
        items: BoundedVec::from_slice(&[], 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
}

/// One work turn of `session`: a read it asks for finds nothing more.
fn idle_turn(world: &mut World, session: SessionId) {
    if let Some(read) = work_turn(world, session) {
        nothing_stored(world, session, read);
    }
}

/// The lane of session 2 closes for a row stored at QoS 0. It keeps the
/// newest of the messages that wait and drops the oldest, and opens once
/// the reads have passed the row, here one that no read finds.
#[test]
fn a_full_closed_lane_drops_the_oldest_and_opens_in_order() {
    use crate::contract::pubsub::Qos0DropReason;
    const KEPT: u64 = pubsub::QOS0_PARKED as u64;
    let session = SessionId::new(2);
    let mut world = burst_world();
    world.owner.hold_qos0(session, true);
    world.owner.mark_session_dirty(session, true);
    let mut sent = Vec::new();
    for order in 1..=KEPT + 3 {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
        sent.extend(run_volatile(&mut world));
    }
    assert!(volatile_frames(&sent, 11).is_empty());
    assert_eq!(volatile_frames(&sent, 12).len(), pubsub::QOS0_WINDOW);
    assert_eq!(
        dropped(&sent, 2),
        (1..=3)
            .map(|order| (order, Qos0DropReason::OutputSaturated))
            .collect::<Vec<_>>()
    );

    let read = work_turn(&mut world, session).expect("a read");
    assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
    nothing_stored(&mut world, session, read);
    assert!(world.owner.has_ready_work(session));
    let _ = work_turn(&mut world, session);
    let orders: Vec<_> = volatile_frames(&run_volatile(&mut world), 11)
        .iter()
        .map(|frame| frame.2)
        .collect();
    let window = pubsub::QOS0_WINDOW as u64;
    assert_eq!(orders, (4..=3 + window).collect::<Vec<_>>());
    assert!(world.owner.pubsub.qos0_holds.is_empty());
}

/// A message finds the lane closed once a reload took its right away. It is
/// not judged as its wait begins but as it leaves, by the rules then in
/// force, and by then the right is back. Its other receiver, whose lane is
/// open, is judged meanwhile.
#[test]
fn a_message_is_judged_as_it_leaves_and_not_as_its_wait_begins() {
    use crate::contract::access::{AccessCheck, AllowAll};
    use crate::contract::pubsub::Qos0DropReason;
    struct Nobody;
    impl AccessCheck for Nobody {
        fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            false
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            true
        }
        fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            false
        }
    }
    let session = SessionId::new(2);
    let mut world = burst_world();
    world.owner.hold_qos0(session, true);
    world.owner.mark_session_dirty(session, true);
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    world.owner.set_access(alloc::sync::Arc::new(Nobody));
    let begun = run_volatile(&mut world);
    assert!(volatile_frames(&begun, 11).is_empty());
    assert!(dropped(&begun, 2).is_empty(), "it waits");
    assert!(volatile_frames(&begun, 12).is_empty());
    assert_eq!(dropped(&begun, 3), [(1u64, Qos0DropReason::AccessRevoked)]);

    world.owner.set_access(alloc::sync::Arc::new(AllowAll));
    let read = work_turn(&mut world, session).expect("a read");
    nothing_stored(&mut world, session, read);
    let _ = work_turn(&mut world, session);
    let left = run_volatile(&mut world);
    assert!(dropped(&left, 2).is_empty());
    assert_eq!(volatile_frames(&left, 11).len(), 1);
}

/// A read that began before the last row was committed may not have found
/// it: the lane waits for the next one.
#[test]
fn a_read_begun_before_the_row_opens_no_lane() {
    let session = SessionId::new(2);
    let mut world = burst_world();
    for row in [1, 2] {
        world.owner.hold_qos0(session, true);
        world.owner.mark_session_dirty(session, true);
        if row == 1 {
            let _ = work_turn(&mut world, session).expect("a read");
        }
    }
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    for last in [false, true] {
        let read = work_turn(&mut world, session).expect("a read");
        nothing_stored(&mut world, session, read);
        let _ = work_turn(&mut world, session);
        let frames = volatile_frames(&run_volatile(&mut world), 11);
        assert_eq!(frames.len(), usize::from(last));
    }
}

/// The row is said while a read from an earlier one is in flight, and the
/// page of that read brings it: the next read starts from the first row,
/// and the lane opens once it has ended.
#[test]
fn a_page_that_brings_the_row_opens_the_lane() {
    let session = SessionId::new(2);
    let mut world = burst_world();
    let row = crate::contract::pubsub::WorkItem {
        target: session,
        target_revision: Revision::new(12),
        qos: Qos::AtMostOnce,
        ..work_item(1)
    };
    let mut earlier = row.cursor();
    earlier.delivery.publication = PublicationId::new(
        StoreIncarnation::new(INCARNATION),
        RunEpoch::new(EPOCH - 1),
        LogicalOwnerId::new(4),
        PublicationSeq::new(0),
    );
    world
        .owner
        .pubsub
        .connections
        .advance_known_through(ConnectionGeneration::new(11), earlier);
    world.owner.mark_session_dirty(session, true);
    let read = work_turn(&mut world, session).expect("a read");
    let _ = world.drain();
    world.owner.hold_qos0(session, true);
    world
        .owner
        .mark_session_dirty_from(session, row.delivery.publication);
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    world.applied(Input::WorkPage {
        effect: read,
        session,
        items: BoundedVec::from_slice(&[row], 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
    let consume = pubsub_flight(&mut world, Input::WorkAvailable { session });
    world.applied(committed(&consume));
    assert_eq!(kinds(&world.drain()), ["EmitQos0"]);
    let read = work_turn(&mut world, session).expect("a read");
    nothing_stored(&mut world, session, read);
    let _ = work_turn(&mut world, session);
    assert_eq!(volatile_frames(&run_volatile(&mut world), 11).len(), 1);
}

/// A second row is said when the reads have passed the first: the lane waits
/// for a new read.
#[test]
fn a_row_said_after_the_reads_keeps_the_lane_closed() {
    let session = SessionId::new(2);
    let mut world = burst_world();
    for awaits in [true, false] {
        world.owner.raise_qos0_hold(session, true, awaits);
        world.owner.mark_session_dirty(session, true);
        if awaits {
            world.applied(qos0_packet(CONN, 1, b"p1/example"));
        }
        let read = work_turn(&mut world, session).expect("a read");
        assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
        nothing_stored(&mut world, session, read);
        idle_turn(&mut world, session);
        let frames = volatile_frames(&run_volatile(&mut world), 11);
        assert_eq!(frames.len(), usize::from(!awaits));
    }
}

/// A row noted before the read that finds it is asked for: a read in between
/// is past the row and opens no lane.
#[test]
fn a_row_said_between_two_pages_keeps_the_lane_closed() {
    let session = SessionId::new(2);
    let mut world = burst_world();
    let row = crate::contract::pubsub::WorkItem {
        target: session,
        target_revision: Revision::new(12),
        qos: Qos::AtMostOnce,
        ..work_item(2)
    };
    let said = |world: &mut World| world.owner.raise_qos0_hold(session, true, false);
    said(&mut world);
    world.owner.read_from_the_start(session);
    let read = work_turn(&mut world, session).expect("a read");
    let _ = world.drain();
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
    let next = Some(row.cursor());
    world.applied(Input::WorkPage {
        effect: read,
        session,
        items: BoundedVec::from_slice(&[row], 8).unwrap(),
        next,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    let consume = pubsub_flight(&mut world, Input::WorkAvailable { session });
    said(&mut world);
    world.applied(committed(&consume));
    assert_eq!(kinds(&world.drain()), ["EmitQos0"]);
    let read = work_turn(&mut world, session).expect("a read");
    let generation = world.owner.connection_of(session).expect("connected");
    let going_on = world.owner.pubsub.connections.loading_of(generation);
    assert_eq!(going_on.expect("a read").after, next);
    nothing_stored(&mut world, session, read);
    let _ = work_turn(&mut world, session);
    assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
    world.owner.read_from_the_start(session);
    for _ in 0..3 {
        idle_turn(&mut world, session);
    }
    assert_eq!(volatile_frames(&run_volatile(&mut world), 11).len(), 1);
}

/// The rows a live message waits for are those the store held when the first
/// page was read. A page that ends at that revision may be followed by more
/// of them; one that ends at a later revision has passed them, and the rest
/// of the queue does not keep the lane closed.
#[test]
fn a_lane_waits_for_the_rows_up_to_the_first_page() {
    let session = SessionId::new(2);
    let mut world = burst_world();
    let row = |index, order_rev, qos| crate::contract::pubsub::WorkItem {
        target: session,
        target_revision: Revision::new(12),
        order_rev: Revision::new(order_rev),
        qos,
        ..work_item(index)
    };
    let page = |world: &mut World, item: crate::contract::pubsub::WorkItem, read_rev| {
        let effect = work_turn(world, session).expect("a read");
        let next = Some(item.cursor());
        world.applied(Input::WorkPage {
            effect,
            session,
            items: BoundedVec::from_slice(&[item], 8).unwrap(),
            next,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(read_rev),
        });
    };
    world.owner.hold_qos0(session, true);
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    assert!(volatile_frames(&run_volatile(&mut world), 11).is_empty());
    page(&mut world, row(1, 5, Qos::AtMostOnce), 5);
    world.applied(Input::WorkAvailable { session });
    let turn = world.drain();
    assert_eq!(kinds(&turn), ["LoadWork", "Persist", "ArmDeadline"]);
    world.applied(committed(&flight_of(&turn[1..])));
    assert_eq!(kinds(&world.drain()), ["EmitQos0"]);
    page(&mut world, row(2, 6, Qos::AtLeastOnce), 9);
    let _ = work_turn(&mut world, session);
    assert_eq!(volatile_frames(&run_volatile(&mut world), 11).len(), 1);
}

/// A SUBSCRIBE whose answer is late is resolved from its receipt. Whichever
/// comes first starts the replay that the commit has opened, if there is one,
/// which closes the lane of its session, and the other changes nothing.
#[test]
fn a_subscribe_known_from_its_receipt_agrees_with_its_late_answer() {
    let session = SessionId::new(2);
    for (receipt_first, opens) in [(true, false), (true, true), (false, false), (false, true)] {
        let mut world = burst_world();
        world.applied(Input::MessageClock {
            now: MessageTime { logical: 1 },
        });
        let route_revision = world.owner.route_revision.unwrap().checked_next().unwrap();
        let grant = TurnGrant {
            work_limit: WorkUnits::new(512),
        };
        let outcome = (world.owner).step_checked(subscribe(11, 9, b"fresh"), grant);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        let submitted = world.drain();
        assert_eq!(kinds(&submitted), ["Persist", "ArmDeadline"]);
        let (command_effect, Effect::Persist { command }) = &submitted[0] else {
            panic!("a command")
        };
        let Effect::ArmDeadline { token, .. } = submitted[1].1 else {
            panic!("a deadline")
        };
        world.applied(deadline(token));
        let resolution = world.drain();
        assert_eq!(kinds(&resolution), ["ResolveAndFence", "ArmDeadline"]);
        let answer = |effect| Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session,
                    route_revision,
                    replays: opens.then_some(OpenedReplays {
                        cutoff: Revision::new(5),
                        changes: 1,
                    }),
                },
            )),
        };
        let mut answers = [answer(resolution[0].0), answer(*command_effect)];
        if !receipt_first {
            answers.reverse();
        }
        let [first, late] = answers;
        world.applied(first);
        assert_eq!(kinds(&world.drain()), ["EmitSuback"]);
        world.applied(late);
        assert!(world.drain().is_empty());
        world.applied(qos0_packet(CONN, 1, b"p1/example"));
        let sent = volatile_frames(&run_volatile(&mut world), 11).len();
        assert_eq!(sent, usize::from(!opens));
        let replays = world.owner.replays_of(session);
        assert_eq!(replays.len(), usize::from(opens));
    }
}

/// The messages that wait in a closed lane, none of them written, end with
/// the connection. The row they waited for is still owed: the lane of the
/// next connection is closed.
#[test]
fn a_connection_that_ends_drops_what_waits_in_its_closed_lane() {
    use crate::contract::pubsub::Qos0DropReason;
    let session = SessionId::new(2);
    let mut world = burst_world();
    world.owner.hold_qos0(session, true);
    world.owner.mark_session_dirty(session, true);
    for order in 1..=3 {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let other = volatile_frames(&run_volatile(&mut world), 12);
    assert_eq!((world.owner.pubsub.volatile.len(), other.len()), (3, 3));
    close_wide(&mut world, 11);
    assert_eq!(
        dropped(&run_volatile(&mut world), 2),
        [1, 2, 3].map(|order| (order, Qos0DropReason::ConnectionClosed))
    );
    assert!(world.owner.pubsub.volatile.is_empty());

    world.applied(connect(13, b"p1-b"));
    world.applied(product_settings(13, 8));
    let _ = world.drain();
    world.applied(qos0_packet(CONN, 4, b"p1/example"));
    assert!(volatile_frames(&run_volatile(&mut world), 13).is_empty());
}

/// A session comes back while a command may still store a QoS 0 message for
/// it: a live one waits for the last answer, whatever it is, and leaves
/// after it.
#[test]
fn a_live_qos0_message_waits_for_the_last_answer_of_an_earlier_command() {
    #[derive(Debug, PartialEq, Eq)]
    enum Last {
        Committed,
        WithoutItsCopies,
        Refused,
        FencedThenCommitted,
    }
    let session = SessionId::new(2);
    for last in [
        Last::Committed,
        Last::WithoutItsCopies,
        Last::Refused,
        Last::FencedThenCommitted,
    ] {
        let mut world = burst_world();
        let (mut effect, mut command, _) = retained_qos0_to_one_absent(&mut world, 1);
        world.applied(connect(13, b"p1-b"));
        world.applied(product_settings(13, 8));
        let _ = world.drain();
        world.applied(qos0_packet(CONN, 2, b"p1/example"));
        for _ in 0..2 {
            idle_turn(&mut world, session);
        }
        assert!(volatile_frames(&run_volatile(&mut world), 13).is_empty());
        let reject = |reason| StoreReply::Outcome(StoreOutcome::RejectedCertain(reason));
        if last == Last::FencedThenCommitted {
            world.applied(Input::StoreResult {
                effect,
                operation: command.recipe.operation(),
                reply: reject(RejectReason::Fenced),
            });
            let kept = world
                .drain()
                .into_iter()
                .find_map(|(_, effect)| match effect {
                    Effect::ArmDeadline { token, .. } => Some(token),
                    _ => None,
                });
            idle_turn(&mut world, session);
            assert!(volatile_frames(&run_volatile(&mut world), 13).is_empty());
            world.applied(Input::Deadline {
                token: kept.expect("armed"),
                now: LogicalTime::new(10_000),
            });
            let mut again = world.drain();
            let at = again
                .iter()
                .position(|(_, effect)| matches!(effect, Effect::Persist { .. }))
                .expect("issued again");
            (effect, command) = match again.remove(at) {
                (effect, Effect::Persist { command }) => (effect, command),
                other => panic!("{other:?}"),
            };
        }
        let Recipe::RetainedQos0(value) = command.recipe.get() else {
            panic!("{command:?}")
        };
        let publication = value.publication;
        let commit = |facts| StoreReply::Outcome(StoreOutcome::Committed(facts));
        let reply = match last {
            Last::Refused => reject(RejectReason::CapacityExceeded(Resource::References)),
            Last::WithoutItsCopies => commit(CommitFacts::RetainedQos0Short {
                publication,
                value: true,
            }),
            _ => commit(CommitFacts::RetainedQos0Stored { publication }),
        };
        let copied = !matches!(last, Last::Refused | Last::WithoutItsCopies);
        world.applied(Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply,
        });
        let said = run_volatile(&mut world);
        assert!(volatile_frames(&said, 13).is_empty());
        let drops = |(_, effect): &&(EffectId, Effect)| {
            use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
            matches!(
                effect,
                Effect::Qos0Dropped { target: None, reason, .. } if *reason == CapacityExceeded
            )
        };
        assert_eq!(said.iter().filter(drops).count(), usize::from(!copied));
        if copied {
            let read = work_turn(&mut world, session).expect("a read");
            nothing_stored(&mut world, session, read);
        } else {
            // No read is owed: the end of the hold is what wakes the session.
            assert!(world.owner.has_ready_work(session));
        }
        let _ = work_turn(&mut world, session);
        let frames = volatile_frames(&run_volatile(&mut world), 13);
        assert_eq!(frames.len(), 1, "{last:?}");
    }
}

/// Record 0063: deliveries that wait for the window of a connection end
/// with it, each with its reason, while the other connection goes on;
/// the connection that replaces it starts with a window of its own.
#[test]
fn product_qos0_deliveries_that_wait_end_with_their_connection() {
    use crate::contract::pubsub::Qos0DropReason;
    use std::collections::VecDeque;
    const WINDOW: usize = pubsub::QOS0_WINDOW;
    const BURST: u64 = WINDOW as u64 + 68;
    let mut world = burst_world();
    for order in 1..=BURST {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let first = run_volatile(&mut world);
    let closing = volatile_frames(&first, 11);
    let mut other: VecDeque<_> = volatile_frames(&first, 12).into();
    assert_eq!((closing.len(), other.len()), (WINDOW, WINDOW));

    // The tables of this world are wide: the close costs more work
    // than the grant of the other tests.
    let wide = TurnGrant {
        work_limit: WorkUnits::new(1 << 16),
    };
    let outcome = world.owner.step(transport_closed(11), wide);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    // Those that wait end with the connection.
    let effects = run_volatile(&mut world);
    let mut ended = dropped(&effects, 2);
    assert_eq!(ended.len() as u64, BURST - WINDOW as u64);
    // The runtime reports each frame it had in flight.
    for (effect, connection, _) in closing {
        world.applied(Input::Qos0EmitRefused {
            effect,
            connection,
            reason: Qos0DropReason::ConnectionClosed,
        });
        let effects = run_volatile(&mut world);
        assert!(volatile_frames(&effects, 11).is_empty());
        ended.extend(dropped(&effects, 2));
        other.extend(volatile_frames(&effects, 12));
    }
    ended.sort_unstable_by_key(|(order, _)| *order);
    assert_eq!(
        ended,
        (1..=BURST)
            .map(|order| (order, Qos0DropReason::ConnectionClosed))
            .collect::<Vec<_>>(),
        "every delivery of the closed connection ends once, with its reason"
    );
    // The other connection receives the burst whole.
    let mut count = WINDOW as u64;
    while let Some((effect, connection, _)) = other.pop_front() {
        world.applied(frame_written(effect, connection));
        let next = run_volatile(&mut world);
        assert!(dropped(&next, 3).is_empty());
        for frame in volatile_frames(&next, 12) {
            count += 1;
            assert_eq!(frame.2, count);
            other.push_back(frame);
        }
    }
    assert_eq!(count, BURST);
    assert!(world.owner.pubsub.volatile.is_empty());

    // The session comes back on another connection: a window of its own.
    world.applied(connect(13, b"p1-b"));
    let _ = world.drain();
    world.applied(product_settings(13, 8));
    let _ = world.drain();
    for order in BURST + 1..=BURST + WINDOW as u64 + 8 {
        world.applied(qos0_packet(CONN, order, b"p1/example"));
    }
    let again = run_volatile(&mut world);
    assert_eq!(volatile_frames(&again, 13).len(), WINDOW);
    assert!(volatile_frames(&again, 11).is_empty());
}

/// Record 0063: serving a delivery that waited reserves what it
/// publishes before it changes anything (P1-19).
#[test]
fn product_qos0_serving_a_waiting_delivery_is_handed_back_at_each_boundary() {
    fn room_again() -> World {
        let mut world = burst_world();
        for order in 1..=pubsub::QOS0_WINDOW as u64 + 1 {
            world.applied(qos0_packet(CONN, order, b"p1/example"));
        }
        let first = run_volatile(&mut world);
        for (effect, connection, _) in &volatile_frames(&first, 11)[..pubsub::QOS0_WINDOW / 2] {
            world.applied(frame_written(*effect, *connection));
        }
        // The continuation it armed is taken, not applied.
        assert_eq!(kinds(&world.drain()), ["Continue"]);
        world
    }
    let resume = |world: &World| Input::Continue {
        continuation: world.owner.pubsub.continuation.expect("armed"),
        budget: WorkUnits::new(65536),
    };
    // One delivery waits, and nothing else is pending.
    // With no slot left in the box the input comes back and nothing
    // changed.
    let mut world = room_again();
    let all = nonzero(world.outbox().free_slots());
    let held = world.outbox().reserve(all).expect("free");
    let before = world.snapshot();
    let outcome = world.step(resume(&world));
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(input, resume(&world));
    assert_eq!(need.resource, Resource::EffectSlots);
    assert_eq!(world.snapshot(), before);
    assert_eq!(world.outbox().release(held), Ok(all.get()));
    // With room, the input that came back is applied.
    world.applied(resume(&world));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitQos0"]);
    assert_eq!(
        volatile_frames(&effects, 11)[0].2,
        pubsub::QOS0_WINDOW as u64 + 1
    );
}

#[test]
fn product_qos0_write_failure_is_observed_once_and_does_not_touch_mqtt_credits() {
    let mut world = volatile_world();
    let before = world.owner.slots.leases.snapshot();
    let effects = begin_volatile(&mut world, 1);
    let (effect, connection, origin) = effects
        .iter()
        .find_map(|(id, e)| {
            if let Effect::EmitQos0 {
                connection, frame, ..
            } = e
            {
                Some((*id, *connection, frame.origin()))
            } else {
                None
            }
        })
        .unwrap();
    world.applied(Input::Qos0EmitRefused {
        effect,
        connection,
        reason: crate::contract::pubsub::Qos0DropReason::OutputSaturated,
    });
    assert_eq!(kinds(&world.drain()), ["Qos0Dropped"]);
    assert!(world.owner.pubsub.volatile.is_empty());
    assert_eq!(world.owner.slots.leases.snapshot(), before);
    world.applied(Input::Qos0EmitRefused {
        effect,
        connection,
        reason: crate::contract::pubsub::Qos0DropReason::OutputSaturated,
    });
    assert!(world.drain().is_empty());
    assert_eq!(world.owner.pubsub.volatile.counted(), 0);
    let next = begin_volatile(&mut world, 2);
    let held = world.owner.pubsub.volatile.counted();
    assert!(held > 0);
    let (_, next_connection, next_origin) = next
        .iter()
        .find_map(|(id, e)| {
            if let Effect::EmitQos0 {
                connection, frame, ..
            } = e
            {
                Some((*id, *connection, frame.origin()))
            } else {
                None
            }
        })
        .unwrap();
    assert_ne!(
        origin, next_origin,
        "identical bytes have different occurrence identities"
    );
    assert_eq!(connection, next_connection);
    world.applied(Input::FrameResult {
        effect,
        connection,
        progress: FrameProgress::Written {
            confirmed: 9,
            total: 9,
        },
    });
    assert!(world.drain().is_empty());
    assert_eq!(
        world.owner.pubsub.volatile.counted(),
        held,
        "the old receipt cannot free the new occurrence"
    );
}

#[test]
fn product_qos0_fanout_never_moves_to_a_replacement_generation() {
    let mut world = volatile_world();
    world.applied(qos0_packet(CONN, 1, b"p1/example"));
    let first = world.drain();
    world.applied(product_settings(12, 1));
    let _ = world.drain();
    world.applied(connect(12, b"p1-b"));
    let _ = world.drain();
    let Effect::Continue { continuation } = first[0].1 else {
        panic!("continue");
    };
    world.applied(Input::Continue {
        continuation,
        budget: WorkUnits::new(65536),
    });
    let effects = world.drain();
    assert!(effects.iter().any(|(_, e)| matches!(
        e,
        Effect::Qos0Dropped {
            reason: crate::contract::pubsub::Qos0DropReason::ConnectionClosed,
            ..
        }
    )));
    assert!(
        !effects
            .iter()
            .any(|(_, e)| matches!(e, Effect::EmitQos0 { .. }))
    );
}

#[test]
fn product_qos0_old_page_and_old_consumption_result_never_resurrect_work() {
    let mut world = qos0_work_world();
    let consume = pubsub_flight(&mut world, work_available());
    world.applied(committed(&consume));
    let emission = world.drain();
    world.applied(work_available());
    let read = world.drain();
    assert_eq!(kinds(&read), ["LoadWork"]);
    let connection = ConnectionKey {
        session: SessionId::new(PRODUCER),
        generation: ConnectionGeneration::new(CONN),
    };
    world.applied(Input::FrameResult {
        effect: emission[0].0,
        connection,
        progress: FrameProgress::Written {
            confirmed: 9,
            total: 9,
        },
    });
    assert!(world.drain().is_empty());
    let mut old = work_item(0);
    old.qos = Qos::AtMostOnce;
    world.applied(Input::WorkPage {
        effect: read[0].0,
        session: SessionId::new(PRODUCER),
        items: BoundedVec::from_slice(&[old], 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    assert!(world.drain().is_empty());
    assert!(world.owner.pubsub.deliveries.is_empty());
    world.applied(committed(&consume));
    assert!(world.drain().is_empty());
}

#[test]
fn product_qos0_historical_consumption_receipt_is_not_a_recovery_emission_permission() {
    let mut product_config = config();
    product_config.max_routes = bound(4);
    let mut world = World::with(product_config, EPOCH, CAPACITY);
    let mut inventory = fixture(EPOCH);
    let item = work_item(0);
    let operation = OperationId::new(
        StoreIncarnation::new(INCARNATION),
        RunEpoch::new(EPOCH - 1),
        LogicalOwnerId::new(4),
        OperationSeq::new(99),
    );
    inventory.push(RecoveredFact::Operation {
        operation,
        knowledge: crate::contract::outcome::Knowledge::Committed(CommitFacts::DeliveryConsumed {
            delivery: item.delivery,
            target: item.target,
        }),
    });
    world.applied(page(&inventory, true));
    world.applied(product_settings(CONN, 1));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    load_work(&mut world, &[], None);
    assert!(world.owner.pubsub.deliveries.is_empty());
    assert!(!world.owner.has_ready_work(SessionId::new(PRODUCER)));
}

#[test]
fn product_qos0_effects_and_consumption_reserve_before_mutation() {
    fn source() -> (World, Input) {
        (volatile_world(), qos0_packet(CONN, 1, b"p1/example"))
    }
    fn continuation() -> (World, Input) {
        let mut world = volatile_world();
        world.applied(qos0_packet(CONN, 1, b"p1/example"));
        let effects = world.drain();
        let Effect::Continue { continuation } = effects[0].1 else {
            panic!("continue");
        };
        (
            world,
            Input::Continue {
                continuation,
                budget: WorkUnits::new(65536),
            },
        )
    }
    fn consume() -> (World, Input) {
        (qos0_work_world(), work_available())
    }
    fn consumed() -> (World, Input) {
        let mut world = qos0_work_world();
        let flight = pubsub_flight(&mut world, work_available());
        (world, committed(&flight))
    }
    product_capacity_refusals(source, 1);
    product_capacity_refusals(continuation, 2);
    product_capacity_refusals(consume, 2);
    product_capacity_refusals(consumed, 1);
}

#[test]
fn product_qos0_does_not_hold_or_release_the_qos1_receive_window() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let _ = world.drain();
    let first = work_item(0);
    let mut second = work_item(1);
    second.qos = Qos::AtMostOnce;
    load_work(&mut world, &[first.clone(), second], None);
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    assert_eq!(kinds(&world.drain()), ["EmitPublish"]);
    let consume = pubsub_flight(&mut world, work_available());
    assert!(matches!(
        consume.facts,
        CommitFacts::DeliveryConsumed { .. }
    ));
    world.applied(committed(&consume));
    let q0 = world.drain();
    assert_eq!(
        kinds(&q0),
        ["EmitQos0"],
        "QoS1's full window does not become a QoS0 credit"
    );
    let connection = ConnectionKey {
        session: SessionId::new(PRODUCER),
        generation: ConnectionGeneration::new(CONN),
    };
    world.applied(Input::FrameResult {
        effect: q0[0].0,
        connection,
        progress: FrameProgress::Written {
            confirmed: 9,
            total: 9,
        },
    });
    assert!(world.drain().is_empty());
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    assert!(
        matches!(finish.facts,CommitFacts::DeliveryFinished{delivery,..} if delivery==first.delivery),
        "QoS0 completion leaves the original QoS1 claim intact"
    );
}

#[test]
fn product_qos0_filter_replacement_preserves_the_qos_of_existing_work() {
    for (old, new) in [
        (Qos::AtMostOnce, Qos::AtLeastOnce),
        (Qos::AtLeastOnce, Qos::AtMostOnce),
    ] {
        let mut world = product_world();
        world.applied(product_settings(CONN, 1));
        let _ = world.drain();
        let mut item = work_item(0);
        item.qos = old;
        load_work(&mut world, &[item], None);
        let mut mutation = subscribe(CONN, 9, b"fresh");
        if let Input::Packet {
            packet: InboundPacket::Subscribe { filters, .. },
            ..
        } = &mut mutation
        {
            *filters = crate::contract::pubsub::FilterList::copy_from(&[
                crate::contract::pubsub::SubscriptionFilter {
                    options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                    filter: bytes(b"fresh"),
                    qos: new,
                    identifier: None,
                },
            ])
            .unwrap();
        }
        let route = pubsub_flight(&mut world, mutation);
        world.applied(committed(&route));
        let _ = world.drain();
        let prior = pubsub_flight(&mut world, work_available());
        assert_eq!(
            matches!(prior.facts, CommitFacts::DeliveryConsumed { .. }),
            old == Qos::AtMostOnce,
            "replacement never changes admitted work"
        );
        let mut incoming = publish_with(CONN, 71, Qos::ExactlyOnce, b"p");
        if let Input::Packet {
            packet: InboundPacket::Publish { topic, .. },
            ..
        } = &mut incoming
        {
            *topic = bytes(b"fresh");
        }
        world.applied(incoming);
        let effects = world.drain();
        let (.., Effect::Persist { command }) = &effects[0] else {
            panic!("admission");
        };
        let Recipe::AdmitPublication(admission) = command.recipe.get() else {
            panic!("admission");
        };
        let targets = admission.targets.as_slice().iter();
        let rows: Vec<_> = targets.map(|to| (to.session, to.effective_qos)).collect();
        // A connected reader at QoS 0 gets a copy, and no row.
        let row = (new != Qos::AtMostOnce).then_some((SessionId::new(PRODUCER), new));
        assert_eq!(rows, Vec::from_iter(row));
    }
}

fn queued_product() -> World {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    load_work(&mut world, &[work_item(0), work_item(1)], None);
    world
}

fn product_capacity_refusals(build: fn() -> (World, Input), slots: usize) {
    for boundary in 0..3 {
        let (mut world, input) = build();
        let (_, expected_input) = build();
        let expected_resource = match boundary {
            0 => Resource::Work,
            1 => {
                let count = world.outbox().free_slots() - (slots - 1);
                world.outbox().reserve(nonzero(count)).unwrap();
                Resource::EffectSlots
            }
            _ => {
                for _ in 0..ENTRIES {
                    world.outbox().reserve(nonzero(1)).unwrap();
                }
                Resource::Reservations
            }
        };
        let before = world.snapshot();
        let grant = if boundary == 0 {
            TurnGrant {
                work_limit: WorkUnits::ZERO,
            }
        } else {
            GRANT
        };
        let StepOutcome::NeedCapacity {
            input: back, need, ..
        } = world.owner.step(input, grant)
        else {
            panic!("capacity refusal")
        };
        assert_eq!(back, expected_input, "refusal returns the intact input");
        assert_eq!(need.resource, expected_resource);
        assert_eq!(
            world.snapshot(),
            before,
            "every pubsub table, projection, identity, credit and effect remains unchanged"
        );
    }
}

#[test]
fn product_pubsub_reserves_every_effect_before_mutating_the_submachine() {
    fn control() -> (World, Input) {
        let mut world = product_world();
        world.applied(product_settings(CONN, 1));
        (world, subscribe(CONN, 9, b"fresh"))
    }
    fn claim() -> (World, Input) {
        (queued_product(), work_available())
    }
    fn claim_result() -> (World, Input) {
        let mut world = queued_product();
        let flight = pubsub_flight(&mut world, work_available());
        (world, committed(&flight))
    }
    fn finish() -> (World, Input) {
        let (mut world, input) = claim_result();
        world.applied(input);
        world.drain();
        (world, outgoing_puback(CONN, 1, 0))
    }
    product_capacity_refusals(control, 2);
    product_capacity_refusals(claim, 2);
    product_capacity_refusals(claim_result, 1);
    product_capacity_refusals(finish, 2);
}

#[test]
fn product_pubsub_recovery_preserves_claim_identity_and_skips_a_new_claim() {
    let mut product_config = config();
    product_config.max_routes = bound(4);
    let mut world = World::with(product_config, EPOCH, CAPACITY);
    let mut item = work_item(0);
    let claim = crate::contract::pubsub::DeliveryClaim {
        await_pubcomp: false,
        operation: OperationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(EPOCH - 1),
            LogicalOwnerId::new(4),
            OperationSeq::new(123),
        ),
        packet_id: crate::contract::ids::OutboundPacketId::new(42).unwrap(),
    };
    item.claim = Some(claim);
    let mut inventory = fixture(EPOCH);
    inventory.push(RecoveredFact::OutboundDelivery {
        expiry: None,
        delivery: item.delivery,
        target: item.target,
        target_revision: item.target_revision,
        qos: item.qos,
        claim: item.claim,
        cause: DeliveryCause::LiveExact,
        order_rev: crate::contract::pubsub::NO_ORDER_REV,
    });
    world.applied(page(&inventory, true));
    world.applied(product_settings(CONN, 1));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    load_work(&mut world, &[item.clone()], None);
    world.applied(work_available());
    let replay = world.drain();
    assert_eq!(
        kinds(&replay),
        ["EmitPublish"],
        "restored claim is not created again"
    );
    assert!(
        matches!(&replay[0].1,Effect::EmitPublish {delivery,packet_id,claim:op,dup:true,..} if *delivery==item.delivery&&*packet_id==claim.packet_id&&*op==claim.operation)
    );
    assert!(world.sent(work_available()).is_empty());
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 42, 0));
    assert!(
        matches!(finish.facts,CommitFacts::DeliveryFinished {claim:op,..} if op==claim.operation)
    );
}

#[test]
fn product_pubsub_recovery_metadata_does_not_enable_legacy_s0_fanout() {
    let mut world = World::cold(EPOCH, CAPACITY);
    let item = work_item(0);
    let mut inventory = fixture(EPOCH);
    inventory.push(RecoveredFact::OutboundDelivery {
        expiry: None,
        delivery: item.delivery,
        target: item.target,
        target_revision: item.target_revision,
        qos: item.qos,
        claim: None,
        cause: DeliveryCause::LiveExact,
        order_rev: crate::contract::pubsub::NO_ORDER_REV,
    });
    world.applied(page(&inventory, true));
    assert_eq!(world.sent(connect(CONN, b"p1-producer")), ["EmitConnack"]);
    assert!(
        world.sent(work_available()).is_empty(),
        "product ConnectionSettings explicitly enables network delivery"
    );
}

/// The producer's connection with a Maximum Packet Size of 18 bytes:
/// `work_item(0)` needs 19 and a one-byte payload needs 13.
fn small_packet_settings(connection: u64) -> Input {
    Input::ConnectionSettings {
        connection: ConnectionGeneration::new(connection),
        receive_maximum: 1,
        maximum_packet_size: 18,
    }
}

fn small_work_item(index: u32) -> crate::contract::pubsub::WorkItem {
    let mut item = work_item(index);
    item.payload = bytes(b"p");
    item
}

/// Replaces
/// `product_pubsub_peer_maximum_packet_size_refuses_emission_and_preserves_claim`,
/// which pinned the closure of the connection and the kept claim. A
/// delivery whose PUBLISH exceeds the Maximum Packet Size of the client
/// is not sent and ends as a completed one (MQTT-3.1.2-25).
#[test]
fn product_pubsub_delivery_over_peer_maximum_packet_size_is_discarded_and_the_next_one_sent() {
    let session = SessionId::new(PRODUCER);
    let mut world = product_world();
    world.applied(small_packet_settings(CONN));
    load_work(&mut world, &[work_item(0), small_work_item(1)], None);
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    assert!(
        world.drain().is_empty(),
        "neither a PUBLISH nor a close follows the claim of an oversized delivery"
    );
    assert!(
        world.owner.has_ready_work(session),
        "the discard is ready work"
    );
    let discard = pubsub_flight(&mut world, work_available());
    let CommitFacts::DeliveryClaimed {
        packet_id,
        claim: claimed_as,
        ..
    } = claim.facts
    else {
        panic!("claim")
    };
    assert_eq!(
        discard.facts,
        CommitFacts::DeliveryFinished {
            delivery: work_item(0).delivery,
            target: session,
            packet_id,
            claim: claimed_as,
        },
        "the discard is the finish guarded by the claim"
    );
    assert_ne!(discard.operation, claim.operation);
    let next = pubsub_flight(&mut world, work_available());
    assert_eq!(
        next.facts,
        CommitFacts::DeliveryClaimed {
            delivery: small_work_item(1).delivery,
            target: session,
            packet_id: OutboundPacketId::new(2).unwrap(),
            claim: next.operation,
        },
        "the next delivery is claimed beside it"
    );
    world.applied(committed(&next));
    assert!(
        world.drain().is_empty() && world.sent(work_available()).is_empty(),
        "the window of the discarded delivery is held until its finish is known"
    );
    world.applied(committed(&discard));
    let observed = world.drain();
    assert_eq!(kinds(&observed), ["DeliveryDiscarded"]);
    assert_eq!(
        observed[0].1,
        Effect::DeliveryDiscarded {
            delivery: work_item(0).delivery,
            target: session,
            operation: discard.operation,
            reason: crate::contract::pubsub::DeliveryDiscardReason::PacketTooLarge,
        },
        "the observation names the committed finish"
    );
    assert!(world.owner.has_ready_work(session));
    world.applied(work_available());
    let publish = world.drain();
    assert_eq!(kinds(&publish), ["EmitPublish"]);
    assert!(matches!(
        &publish[0].1,
        Effect::EmitPublish { delivery, dup: false, connection, .. }
            if *delivery == small_work_item(1).delivery
                && connection.generation == ConnectionGeneration::new(CONN)
    ));
}

#[test]
fn product_pubsub_oversized_claim_not_yet_discarded_is_sent_on_a_larger_connection() {
    let mut world = product_world();
    world.applied(small_packet_settings(CONN));
    load_work(&mut world, &[work_item(0)], None);
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    assert!(world.drain().is_empty());
    let store = world.owner.pubsub.stored();
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    let _ = world.drain();
    world.applied(product_settings(CONN + 1, 1));
    assert_eq!(
        world.sent(connect(CONN + 1, b"p1-producer")),
        ["EmitConnack"]
    );
    load_work(&mut world, &store, None);
    world.applied(work_available());
    let publish = world.drain();
    assert_eq!(kinds(&publish), ["EmitPublish"]);
    assert!(
        matches!(&publish[0].1,Effect::EmitPublish {claim:op,dup:false,..}if *op==claim.operation),
        "a known claim that was never made eligible still sends DUP=0"
    );
}

#[test]
fn product_pubsub_discard_reserves_every_effect_before_mutating_the_submachine() {
    fn discard() -> (World, Input) {
        let mut world = product_world();
        world.applied(small_packet_settings(CONN));
        load_work(&mut world, &[work_item(0), small_work_item(1)], None);
        let claim = pubsub_flight(&mut world, work_available());
        world.applied(committed(&claim));
        assert!(world.drain().is_empty());
        (world, work_available())
    }
    fn discard_result() -> (World, Input) {
        let (mut world, input) = discard();
        let flight = pubsub_flight(&mut world, input);
        (world, committed(&flight))
    }
    product_capacity_refusals(discard, 2);
    product_capacity_refusals(discard_result, 1);
}

#[test]
fn product_pubsub_filter_replacement_and_removal_preserve_preexisting_work() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    load_work(&mut world, &[work_item(0)], None);
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut input = subscribe(CONN, 9, b"fresh");
        let Input::Packet {
            packet: InboundPacket::Subscribe { filters, .. },
            ..
        } = &mut input
        else {
            panic!("subscribe")
        };
        *filters = crate::contract::pubsub::FilterList::copy_from(&[
            crate::contract::pubsub::SubscriptionFilter {
                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                filter: bytes(b"fresh"),
                qos,
                identifier: None,
            },
            crate::contract::pubsub::SubscriptionFilter {
                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                filter: bytes(b"fresh"),
                qos,
                identifier: None,
            },
        ])
        .unwrap();
        let change = pubsub_flight(&mut world, input);
        world.applied(committed(&change));
        let ack = world.drain();
        assert!(
            matches!(&ack[0].1,Effect::EmitFrame {frame:OutboundFrame::Suback {results,..},..}if results.as_slice()==Some(&[qos.to_wire(),qos.to_wire()][..]))
        );
        assert_eq!(
            world
                .owner
                .routes
                .as_slice()
                .iter()
                .filter(|r| r.topic == bytes(b"fresh")
                    && r.target == SessionId::new(PRODUCER)
                    && r.max_qos == qos)
                .count(),
            1,
            "replacement never duplicates the route"
        );
    }
    let removal = pubsub_flight(&mut world, unsubscribe(CONN, 9, b"fresh"));
    assert!(
        world
            .owner
            .routes
            .as_slice()
            .iter()
            .any(|r| r.topic == bytes(b"fresh"))
    );
    world.applied(committed(&removal));
    let ack = world.drain();
    assert!(
        matches!(&ack[0].1,Effect::EmitFrame {frame:OutboundFrame::Unsuback {results,..},..}if results.as_slice()==Some(&[0][..]))
    );
    assert!(
        !world
            .owner
            .routes
            .as_slice()
            .iter()
            .any(|r| r.topic == bytes(b"fresh"))
    );
    let claim = pubsub_flight(&mut world, work_available());
    assert!(
        matches!(claim.facts,CommitFacts::DeliveryClaimed {delivery,..}if delivery==work_item(0).delivery),
        "UNSUBSCRIBE cannot delete an admitted obligation"
    );
}

/// An UNSUBSCRIBE from filters that the session does not have is answered at
/// once and costs no command. While a SUBSCRIBE of the same client is under way
/// it waits: the session has the filter afterwards. Of several filters, the
/// store is given those that the session has.
#[test]
fn an_unsubscribe_from_nothing_is_answered_without_the_store() {
    let unsuback = |effects: &[(EffectId, Effect)]| match effects {
        [
            (
                _,
                Effect::EmitFrame {
                    frame: OutboundFrame::Unsuback { results, .. },
                    ..
                },
            ),
        ] => results.as_slice().map(<[u8]>::to_vec),
        _ => panic!("one UNSUBACK: {:?}", kinds(effects)),
    };
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    world.drain();
    let operations = world.owner.counters.operation;
    world.applied(unsubscribe(CONN, 9, b"fresh"));
    assert_eq!(unsuback(&world.drain()), Some(vec![0x11]));
    assert_eq!(world.owner.counters.operation, operations, "no command");

    let arrives = pubsub_flight(&mut world, subscribe(CONN, 9, b"fresh"));
    let both = || {
        let mut both = unsubscribe(CONN, 10, b"fresh");
        if let Input::Packet {
            packet: InboundPacket::Unsubscribe { filters, .. },
            ..
        } = &mut both
        {
            let named = [bytes(b"fresh"), bytes(b"other"), bytes(b"fresh")];
            *filters = crate::contract::pubsub::FilterList::copy_from(&named).unwrap();
        }
        both
    };
    let outcome = world.step(both());
    assert!(
        matches!(&outcome, StepOutcome::NeedCapacity { input, need, .. }
            if *input == both() && need.wake == WakeCondition::ResultDelivered),
        "{outcome:?}"
    );
    assert_eq!(world.sent(committed(&arrives)), ["EmitSuback"]);
    world.applied(both());
    let effects = world.drain();
    let removal = flight_of(&effects);
    let Effect::Persist { command } = &effects[0].1 else {
        panic!("command")
    };
    assert!(matches!(command.recipe.get(), Recipe::UpdateSubscriptions(c) if c.changes.len() == 1));
    world.applied(committed(&removal));
    assert_eq!(unsuback(&world.drain()), Some(vec![0, 0x11, 0x11]));
}

#[test]
fn product_pubsub_subscription_capacity_refusal_is_atomic_and_has_negative_suback() {
    let mut world = World::connected();
    world.applied(product_settings(CONN, 1));
    let routes = world.owner.routes.as_slice().to_vec();
    let revision = world.owner.route_revision;
    world.applied(subscribe(CONN, 9, b"fresh"));
    let ack = world.drain();
    assert_eq!(kinds(&ack), ["EmitSuback"]);
    assert!(
        matches!(&ack[0].1,Effect::EmitFrame {frame:OutboundFrame::Suback {results,..},..}if results.as_slice()==Some(&[0x97][..]))
    );
    assert_eq!(world.owner.routes.as_slice(), routes);
    assert_eq!(world.owner.route_revision, revision);
}

#[test]
fn product_pubsub_incoming_and_outgoing_identifiers_use_distinct_spaces() {
    let mut world = queued_product();
    let outgoing = pubsub_flight(&mut world, work_available());
    world.applied(committed(&outgoing));
    world.drain();
    world.applied(publish_with(CONN, 1, Qos::ExactlyOnce, b"x"));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["Persist", "ArmDeadline"]);
    let Effect::Persist { command } = &effects[0].1 else {
        panic!("admission")
    };
    assert!(
        matches!(command.recipe.get(),Recipe::AdmitPublication(admission)if admission.source.packet_id==packet_id(1))
    );
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    world.applied(committed(&finish));
    assert_eq!(
        world.phase(1),
        PENDING,
        "destination PUBACK cannot complete the opposite-direction QoS 2 exchange"
    );
}

#[test]
fn product_pubsub_unknown_earlier_claim_cannot_be_overtaken_by_a_new_claim() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 2));
    load_work(&mut world, &[work_item(0), work_item(1)], None);
    let first = pubsub_flight(&mut world, work_available());
    world.applied(unknown(&first));
    assert!(
        world.sent(work_available()).is_empty(),
        "later claim must wait for earlier claim eligibility, even when a peer slot is free"
    );
    world.applied(committed(&first));
    assert_eq!(kinds(&world.drain()), ["EmitPublish"]);
    let second = pubsub_flight(&mut world, work_available());
    assert!(
        matches!(second.facts,CommitFacts::DeliveryClaimed {delivery,..}if delivery==work_item(1).delivery)
    );
}

#[test]
fn product_pubsub_late_claim_result_does_not_overtake_earlier_replay_after_takeover() {
    let mut world = product_world_of(4);
    world.applied(product_settings(CONN, 2));
    load_work(&mut world, &[work_item(0), work_item(1)], None);
    let first = pubsub_flight(&mut world, work_available());
    world.applied(committed(&first));
    world.drain();
    let second = pubsub_flight(&mut world, work_available());
    let store = world.owner.pubsub.stored();
    world.applied(product_settings(CONN + 1, 2));
    world.sent(connect(CONN + 1, b"p1-producer"));
    world.applied(committed(&second));
    assert!(
        world.drain().is_empty(),
        "later known claim cannot bypass an earlier exchange that must be replayed"
    );
    load_work(&mut world, &store, None);
    world.applied(work_available());
    let first_replay = world.drain();
    assert!(
        matches!(&first_replay[0].1,Effect::EmitPublish {delivery,dup:true,..}if *delivery==work_item(0).delivery)
    );
    world.applied(work_available());
    let second_emit = world.drain();
    assert!(
        matches!(&second_emit[0].1,Effect::EmitPublish {delivery,dup:false,..}if *delivery==work_item(1).delivery)
    );
}

/// The same SUBSCRIBE or UNSUBSCRIBE again, under the same identifier, waits
/// for the first. Each has its own answer.
#[test]
fn a_request_sent_again_while_it_is_pending_is_answered_for_itself() {
    for subscribing in [true, false] {
        let request = || {
            if subscribing {
                subscribe(CONN, 9, b"fresh")
            } else {
                unsubscribe(CONN, 9, b"fresh")
            }
        };
        let answer = if subscribing {
            "EmitSuback"
        } else {
            "EmitUnsuback"
        };
        let mut world = product_world();
        world.applied(product_settings(CONN, 1));
        if !subscribing {
            let arrives = pubsub_flight(&mut world, subscribe(CONN, 8, b"fresh"));
            assert_eq!(world.sent(committed(&arrives)), ["EmitSuback"]);
        }
        let first = pubsub_flight(&mut world, request());
        let outcome = world.step(request());
        assert!(
            matches!(&outcome, StepOutcome::NeedCapacity { input, need, .. }
                if *input == request() && need.wake == WakeCondition::ResultDelivered),
            "{outcome:?}"
        );
        assert_eq!(world.sent(committed(&first)), [answer]);
        if subscribing {
            let second = pubsub_flight(&mut world, request());
            assert_eq!(world.sent(committed(&second)), [answer]);
        } else {
            assert_eq!(world.sent(request()), [answer], "nothing is left to remove");
        }
        assert_eq!(
            (world.owner.routes.as_slice().iter())
                .any(|r| r.topic == bytes(b"fresh") && r.target == SessionId::new(PRODUCER)),
            subscribing
        );
    }
}

#[test]
fn product_pubsub_claim_and_finish_each_require_their_own_commit() {
    let mut world = product_world_of(3);
    world.applied(product_settings(CONN, 1));
    load_work(
        &mut world,
        &[work_item(0), work_item(1), work_item(2)],
        None,
    );
    let claim = pubsub_flight(&mut world, work_available());
    let beside = pubsub_flight(&mut world, work_available());
    let last = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["EmitPublish"]);
    let (
        emission,
        Effect::EmitPublish {
            delivery,
            packet_id,
            claim: identity,
            dup,
            connection,
            ..
        },
    ) = &effects[0]
    else {
        panic!("PUBLISH")
    };
    assert_eq!(*delivery, work_item(0).delivery);
    assert_eq!(*identity, claim.operation);
    assert_eq!(packet_id.get(), 1);
    assert!(!*dup);
    world.applied(Input::FrameResult {
        effect: *emission,
        connection: *connection,
        progress: FrameProgress::Written {
            confirmed: 20,
            total: 20,
        },
    });
    assert!(
        world.drain().is_empty(),
        "a local write never finishes an obligation"
    );
    world.applied(committed(&beside));
    assert!(
        world.drain().is_empty() && world.sent(work_available()).is_empty(),
        "claim consumes the peer window until its finish"
    );
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    assert!(
        world.sent(work_available()).is_empty(),
        "finish pending holds its peer window"
    );
    world.applied(committed(&finish));
    let mut effects = world.drain();
    if effects.is_empty() {
        world.applied(work_available());
        effects = world.drain();
    }
    assert!(matches!(
        &effects[..],
        [(_, Effect::EmitPublish { delivery, packet_id, .. })]
            if *delivery == work_item(1).delivery && packet_id.get() == 2
    ));
    assert_eq!(
        (world.owner.pubsub)
            .free_packet_id(SessionId::new(PRODUCER), 1)
            .map(OutboundPacketId::get),
        Some(1),
        "known Finish application makes the resource number reusable"
    );
    // A claim that has not committed has no eligible emission target.
    assert!(world.sent(outgoing_puback(CONN, 3, 0)).is_empty());
    world.applied(committed(&last));
    assert!(world.drain().is_empty());
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 2, 0));
    world.applied(committed(&finish));
    let mut effects = world.drain();
    if effects.is_empty() {
        world.applied(work_available());
        effects = world.drain();
    }
    assert_eq!(kinds(&effects), ["EmitPublish"]);
}

#[test]
fn product_pubsub_unknown_claim_and_finish_resolve_the_original_operation() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    load_work(&mut world, &[work_item(0)], None);
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(unknown(&claim));
    assert!(
        world.drain().is_empty(),
        "unknown claim never authorizes PUBLISH"
    );
    world.applied(deadline(claim.deadline));
    let resolve = world.drain();
    assert_eq!(kinds(&resolve), ["ResolveAndFence", "ArmDeadline"]);
    let (effect, Effect::ResolveAndFence { operation }) = resolve[0] else {
        panic!("resolve")
    };
    assert_eq!(operation, claim.operation);
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(claim.facts)),
    });
    assert_eq!(kinds(&world.drain()), ["EmitPublish"]);
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0x80));
    world.applied(unknown(&finish));
    assert!(
        world.sent(work_available()).is_empty(),
        "negative PUBACK also holds its slot until finish commit"
    );
    world.applied(deadline(finish.deadline));
    let resolve = world.drain();
    let (effect, Effect::ResolveAndFence { operation }) = resolve[0] else {
        panic!("resolve")
    };
    assert_eq!(operation, finish.operation);
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(finish.facts)),
    });
    assert!(world.drain().is_empty());
    assert_eq!(world.sent(work_available()), ["LoadWork"]);
}

/// The operation that claimed or consumed a delivery ended, and the delivery is
/// still held: each effect that asked for its answer may bring one more, which
/// agrees with the first or is a fault. The same once the delivery is gone.
#[test]
fn a_late_answer_about_a_delivery_still_held_is_judged() {
    for qos in [Qos::AtLeastOnce, Qos::AtMostOnce] {
        for resolved in [false, true] {
            let mut world = product_world();
            world.applied(product_settings(CONN, 1));
            let mut item = work_item(0);
            item.qos = qos;
            load_work(&mut world, &[item], None);
            let first = pubsub_flight(&mut world, work_available());
            let mut asked = vec![first];
            if resolved {
                world.applied(deadline(first.deadline));
                let (effect, Effect::ResolveAndFence { operation }) = world.drain()[0] else {
                    panic!("a resolution")
                };
                assert_eq!(operation, first.operation);
                asked.push(Flight { effect, ..first });
            }
            world.applied(committed(&first));
            let sent = world.drain();
            assert_eq!(sent.len(), 1, "one PUBLISH");
            let contradiction = CoreFault::ContradictoryOutcome {
                operation: first.operation,
            };
            let another = CommitFacts::RetainedQos0Stored {
                publication: work_item(0).delivery.publication,
            };
            let judged = |world: &mut World| {
                for flight in &asked {
                    faulted(world, rejected(flight), contradiction);
                    faulted(
                        world,
                        mismatch(flight),
                        CoreFault::RecipeMismatch {
                            operation: first.operation,
                        },
                    );
                    let other = StoreOutcome::Committed(another);
                    faulted(world, result(flight, other), contradiction);
                    world.applied(committed(flight));
                }
                // An effect that asked for no answer about it.
                let effect = EffectId {
                    sequence: EffectSeq::new(1),
                    ..first.effect
                };
                world.applied(rejected(&Flight { effect, ..first }));
                assert!(world.drain().is_empty());
            };
            judged(&mut world);
            if let (effect, Effect::EmitQos0 { connection, .. }) = sent[0] {
                world.applied(Input::FrameResult {
                    effect,
                    connection,
                    progress: FrameProgress::Written {
                        confirmed: 4,
                        total: 4,
                    },
                });
            } else {
                let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
                judged(&mut world);
                world.applied(committed(&finish));
            }
            let _ = world.drain();
            judged(&mut world);
        }
    }
}

#[test]
fn product_pubsub_reconnect_replays_same_claims_under_smaller_peer_window() {
    let mut world = product_world_of(4);
    world.applied(product_settings(CONN, 2));
    load_work(&mut world, &[work_item(0), work_item(1)], None);
    for raw in 1..=2 {
        let claim = pubsub_flight(&mut world, work_available());
        world.applied(committed(&claim));
        let effects = world.drain();
        assert!(
            matches!(&effects[0].1,Effect::EmitPublish {packet_id,dup:false,..} if packet_id.get()==raw)
        );
    }
    assert!(
        world.sent(work_available()).is_empty(),
        "no periodic live retransmission"
    );
    let store = world.owner.pubsub.stored();
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert!(world.drain().is_empty());
    world.applied(product_settings(CONN + 1, 1));
    assert_eq!(
        world.sent(connect(CONN + 1, b"p1-producer")),
        ["EmitConnack"]
    );
    load_work(&mut world, &store, None);
    world.applied(work_available());
    let replay = world.drain();
    assert!(
        matches!(&replay[0].1,Effect::EmitPublish {packet_id,dup:true,..} if packet_id.get()==1)
    );
    assert!(
        world.sent(work_available()).is_empty(),
        "durable claims not yet replayed do not overrun the new Receive Maximum"
    );
    assert!(
        world.sent(outgoing_puback(CONN, 1, 0)).is_empty(),
        "old-generation PUBACK cannot finish a replay"
    );
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN + 1, 1, 0));
    world.applied(committed(&finish));
    world.applied(work_available());
    let replay = world.drain();
    assert!(
        matches!(&replay[0].1,Effect::EmitPublish {packet_id,dup:true,..} if packet_id.get()==2)
    );
}

#[test]
fn product_pubsub_late_work_page_cannot_resurrect_a_finished_obligation() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 2));
    load_work(&mut world, &[work_item(0)], None);
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    world.drain();
    world.applied(work_available());
    let load = world.drain();
    assert_eq!(kinds(&load), ["LoadWork"]);
    let mut old_item = work_item(0);
    let CommitFacts::DeliveryClaimed {
        packet_id, claim, ..
    } = claim.facts
    else {
        panic!("claim")
    };
    old_item.claim = Some(crate::contract::pubsub::DeliveryClaim {
        await_pubcomp: false,
        operation: claim,
        packet_id,
    });
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    world.applied(committed(&finish));
    world.applied(Input::WorkPage {
        effect: load[0].0,
        session: SessionId::new(PRODUCER),
        items: BoundedVec::from_slice(&[old_item], 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
    assert!(world.drain().is_empty());
    assert_eq!(
        world.sent(work_available()),
        ["LoadWork"],
        "discard stale read and rediscover, rather than recreating the removed slot"
    );
}

#[test]
fn product_pubsub_late_control_commit_updates_projection_without_reply_to_takeover() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let control = pubsub_flight(&mut world, subscribe(CONN, 9, b"fresh"));
    world.applied(product_settings(CONN + 1, 1));
    assert_eq!(
        world.sent(connect(CONN + 1, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
    world.applied(committed(&control));
    assert!(
        world.drain().is_empty(),
        "SUBACK belongs to the original connection generation"
    );
    assert!(
        world
            .owner
            .routes
            .as_slice()
            .iter()
            .any(|r| r.target == SessionId::new(PRODUCER) && r.topic == bytes(b"fresh"))
    );
}

#[test]
fn product_pubsub_pending_route_change_hands_back_publication_and_preserves_control_progress() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let control = pubsub_flight(&mut world, subscribe(CONN, 9, b"fresh"));
    let input = publish_with(CONN, 10, Qos::AtLeastOnce, b"x");
    let StepOutcome::NeedCapacity { input, need, .. } = world.step(input) else {
        panic!("route change must preserve publication for retry")
    };
    assert_eq!(input, publish_with(CONN, 10, Qos::AtLeastOnce, b"x"));
    assert_eq!(
        need,
        CapacityNeed {
            resource: Resource::ResultSlots,
            amount: 1,
            wake: WakeCondition::ResultDelivered
        }
    );
    assert_eq!(
        world.sent(Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: 2,
            packet: InboundPacket::Pingreq
        }),
        ["EmitPingresp"]
    );
    world.applied(committed(&control));
    assert_eq!(kinds(&world.drain()), ["EmitSuback"]);
    world.applied(publish_with(CONN, 10, Qos::AtLeastOnce, b"x"));
    assert_eq!(kinds(&world.drain()), ["Persist", "ArmDeadline"]);
}

#[test]
fn product_pubsub_work_page_rejects_two_claims_using_the_same_network_identifier() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 2));
    world.applied(work_available());
    let load = world.drain();
    let mut a = work_item(0);
    let mut b = work_item(1);
    let claim = crate::contract::pubsub::DeliveryClaim {
        await_pubcomp: false,
        operation: OperationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(EPOCH - 1),
            LogicalOwnerId::new(4),
            OperationSeq::new(1),
        ),
        packet_id: crate::contract::ids::OutboundPacketId::new(7).unwrap(),
    };
    a.claim = Some(claim);
    b.claim = Some(crate::contract::pubsub::DeliveryClaim {
        operation: OperationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(EPOCH - 1),
            LogicalOwnerId::new(4),
            OperationSeq::new(2),
        ),
        ..claim
    });
    assert!(
        matches!(
            world.step(Input::WorkPage {
                effect: load[0].0,
                session: SessionId::new(PRODUCER),
                items: BoundedVec::from_slice(&[a, b], 8).unwrap(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
            StepOutcome::Fatal(CoreFault::ImpossibleInput)
        ),
        "ambiguous PUBACK correlation must be refused before mutation"
    );
}

#[test]
fn product_pubsub_work_page_must_advance_the_requested_delivery_cursor() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    load_work(&mut world, &[work_item(0)], Some(work_item(0).cursor()));
    let claim = pubsub_flight(&mut world, work_available());
    world.applied(committed(&claim));
    world.drain();
    let finish = pubsub_flight(&mut world, outgoing_puback(CONN, 1, 0));
    world.applied(committed(&finish));
    // Finish invalidates outstanding reads but does not erase the
    // successful pagination cursor when no read is in flight.
    world.applied(work_available());
    let load = world.drain();
    assert!(
        matches!(&load[0].1,Effect::LoadWork{after:Some(after),..}if *after==work_item(0).cursor())
    );
    assert!(
        matches!(
            world.step(Input::WorkPage {
                effect: load[0].0,
                session: SessionId::new(PRODUCER),
                items: BoundedVec::from_slice(&[work_item(0)], 8).unwrap(),
                next: Some(work_item(0).cursor()),
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            }),
            StepOutcome::Fatal(CoreFault::ImpossibleInput)
        ),
        "nonadvancing cursor must not recreate finished work"
    );
}

#[test]
fn product_pubsub_settings_enable_bounded_durable_work_discovery() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    let effects = world.sent(Input::WorkAvailable {
        session: SessionId::new(PRODUCER),
    });
    assert_eq!(
        effects,
        ["LoadWork"],
        "a live product connection must query durable work independently of traffic"
    );
}

#[test]
fn product_pubsub_suback_requires_commit_then_routing_projection() {
    let mut world = product_world();
    world.applied(product_settings(CONN, 1));
    world.applied(subscribe(CONN, 9, b"fresh"));
    let effects = world.drain();
    assert_eq!(
        kinds(&effects),
        ["Persist", "ArmDeadline"],
        "no SUBACK before subscription commit"
    );
    let (effect, Effect::Persist { command }) = &effects[0] else {
        panic!("subscription recipe")
    };
    let Recipe::UpdateSubscriptions(change) = command.recipe.get() else {
        panic!("same durable operation path")
    };
    assert_eq!(change.session, SessionId::new(PRODUCER));
    let operation = change.operation;
    world.applied(Input::StoreResult {
        effect: *effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
            session: SessionId::new(PRODUCER),
            route_revision: Revision::new(4),
            replays: None,
        })),
    });
    assert!(world.owner.routes.as_slice().iter().any(
            |route| route.topic == bytes(b"fresh") && route.target == SessionId::new(PRODUCER)
        ));
    assert_eq!(kinds(&world.drain()), ["EmitSuback"]);
}

#[test]
fn receipt_collection_registers_empty_origin_before_business() {
    let mut world = World::connected();
    world.applied(Input::MaintainReceipts);
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["CollectReceipts", "ArmDeadline"]);
    let Effect::CollectReceipts { collection } = &effects[0].1 else {
        panic!("registration control")
    };
    assert_eq!(collection.closure.through.get(), 0);
    assert_eq!(collection.closure.publication_through.get(), 0);
    assert_eq!(collection.closure.payload_through.get(), 0);
    assert_eq!(world.owner.counters.operation, Some(OperationSeq::new(1)));
}

#[test]
fn receipt_collection_unconfirmed_registration_preserves_business_input() {
    let mut world = World::connected();
    world.applied(Input::MaintainReceipts);
    let _ = world.drain();
    let input = publish(7);
    let before = world.snapshot();
    assert!(
        matches!(world.step(input), StepOutcome::NeedCapacity { .. }),
        "business cannot precede the durable empty-origin registration"
    );
    assert_eq!(world.snapshot(), before);
}

const GC_GRANT: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(100_000),
};

fn gc_apply(world: &mut World, input: Input) {
    let result = world.owner.step(input, GC_GRANT);
    assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
}

fn gc_register(world: &mut World) {
    gc_apply(world, Input::MaintainReceipts);
    let effects = world.drain();
    let Effect::CollectReceipts { collection } = effects[0].1 else {
        panic!("registration")
    };
    assert!(!world.owner.collection_ready());
    assert!(
        world
            .owner
            .collection_reply_is_live(effects[0].0, collection)
    );
    gc_apply(
        world,
        Input::ReceiptsCollected {
            effect: effects[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            },
        },
    );
    assert!(world.owner.collection_ready());
    assert!(world.drain().is_empty());
}

fn gc_admit(world: &mut World, packet: u16, qos: Qos) -> Flight {
    gc_apply(world, publish_with(CONN, packet, qos, b"payload"));
    let effects = world.drain();
    let (effect, Effect::Persist { command }) = &effects[0] else {
        panic!("admission")
    };
    let Recipe::AdmitPublication(admit) = command.recipe.get() else {
        panic!("admit")
    };
    let Effect::ArmDeadline { token, .. } = effects[1].1 else {
        panic!("deadline")
    };
    Flight {
        effect: *effect,
        operation: admit.operation,
        deadline: token,
        facts: CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange: admit.source.exchange,
        },
    }
}

fn gc_complete_qos1(world: &mut World, flight: &Flight) {
    gc_apply(world, committed(flight));
    let effects = world.drain();
    let Effect::EmitFrame {
        connection,
        frame: OutboundFrame::Puback { .. },
        ..
    } = effects[0].1
    else {
        panic!("puback")
    };
    gc_apply(
        world,
        Input::FrameResult {
            effect: effects[0].0,
            connection,
            progress: FrameProgress::Written {
                confirmed: 4,
                total: 4,
            },
        },
    );
    assert!(world.drain().is_empty());
}

#[test]
fn receipt_frontier_waits_for_consumption_and_ignores_finished_history_eviction() {
    const COLLECTED: usize = crate::contract::receipts::RECEIPT_COLLECTION_TRIGGER;
    let mut world = World::connected();
    gc_register(&mut world);
    let hole = gc_admit(&mut world, 7, Qos::ExactlyOnce);
    gc_apply(&mut world, unknown(&hole));
    assert!(world.owner.deadline_is_live(hole.deadline));
    for _ in 1..COLLECTED {
        let flight = gc_admit(&mut world, 8, Qos::AtLeastOnce);
        gc_complete_qos1(&mut world, &flight);
        assert!(!world.owner.deadline_is_live(flight.deadline));
    }
    assert_eq!(world.owner.finished.len(), world.owner.finished.capacity());
    gc_apply(&mut world, Input::MaintainReceipts);
    assert!(world.drain().is_empty(), "closure_crossed_unknown");
    let (closure, span, holes) = world.owner.receipt_status().unwrap();
    assert_eq!((closure.through.get(), span, holes), (0, COLLECTED, 1));
    gc_apply(&mut world, committed(&hole));
    assert!(!world.owner.deadline_is_live(hole.deadline));
    assert_eq!(kinds(&world.drain()), ["EmitPubrec"]);
    gc_apply(&mut world, Input::MaintainReceipts);
    let effects = world.drain();
    let Effect::CollectReceipts { collection } = effects[0].1 else {
        panic!("collection")
    };
    assert_eq!(collection.closure.through.get(), COLLECTED as u64);
    assert_eq!(
        collection.closure.publication_through.get(),
        COLLECTED as u64
    );
    gc_apply(
        &mut world,
        Input::ReceiptsCollected {
            effect: effects[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: u16::try_from(COLLECTED).unwrap(),
                retained: 0,
                more: false,
            },
        },
    );
    assert!(
        world
            .owner
            .exchange(SessionId::new(PRODUCER), packet_id(7))
            .is_some(),
        "the live QoS2 responsibility survives receipt retirement"
    );
    gc_apply(&mut world, retired(&hole));
    assert!(world.drain().is_empty());
    assert_eq!(world.owner.receipt_status().unwrap().1, 0);
}

#[test]
fn receipt_collection_lost_result_retries_same_closure_with_bounded_correlation() {
    let mut world = World::connected();
    gc_apply(&mut world, Input::MaintainReceipts);
    let first = world.drain();
    let Effect::CollectReceipts { collection } = first[0].1 else {
        panic!("collection")
    };
    let Effect::ArmDeadline { token, .. } = first[1].1 else {
        panic!("deadline")
    };
    gc_apply(
        &mut world,
        Input::ReceiptsCollected {
            effect: first[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::PendingOrUnknown,
        },
    );
    gc_apply(&mut world, Input::MaintainReceipts);
    assert!(world.drain().is_empty());
    gc_apply(&mut world, deadline(token));
    let retry = world.drain();
    assert_ne!(first[0].0, retry[0].0);
    assert_eq!(retry[0].1, Effect::CollectReceipts { collection });
    assert!(!world.owner.deadline_is_live(token));
    assert!(world.owner.collection_reply_is_live(first[0].0, collection));
    gc_apply(
        &mut world,
        Input::ReceiptsCollected {
            effect: first[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            },
        },
    );
    assert!(world.owner.collection_ready());
    gc_apply(
        &mut world,
        Input::ReceiptsCollected {
            effect: retry[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 128,
                retained: 0,
                more: false,
            },
        },
    );
    assert_eq!(world.owner.counters.operation, Some(OperationSeq::new(1)));
    assert_eq!(world.owner.receipt_status().unwrap().1, 0);
}

#[test]
fn receipt_collection_bypasses_blocked_network_without_starting_a_refused_attempt_timer() {
    struct Controls {
        taken: Vec<Effect>,
        accept_collection: bool,
    }
    impl EffectSink for Controls {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
            let accept = matches!(effect.effect(), Effect::CollectReceipts { .. })
                && self.accept_collection
                || matches!(effect.effect(), Effect::ArmDeadline { .. });
            if accept {
                self.taken.push(effect.into_parts().1);
                SubmitResult::Accepted
            } else {
                SubmitResult::NotSubmitted {
                    effect,
                    reason: crate::contract::effects::SubmitBlock::QueueFull,
                }
            }
        })
        }
    }
    let mut world = World::recovered();
    gc_apply(&mut world, connect(CONN, b"p1-producer"));
    let original = world.owner.outbox.pending().next().unwrap().id();
    gc_apply(&mut world, Input::MaintainReceipts);
    let before: Vec<_> = world.owner.outbox.pending().map(OwnedEffect::id).collect();
    let mut sink = Controls {
        taken: Vec::new(),
        accept_collection: false,
    };
    assert_eq!(world.owner.dispatch(&mut sink).accepted, 0);
    assert!(
        sink.taken.is_empty(),
        "a refused collector cannot start its deadline"
    );
    assert_eq!(
        world
            .owner
            .outbox
            .pending()
            .map(OwnedEffect::id)
            .collect::<Vec<_>>(),
        before
    );
    sink.accept_collection = true;
    assert_eq!(world.owner.dispatch(&mut sink).accepted, 2);
    assert!(matches!(
        sink.taken.as_slice(),
        [Effect::CollectReceipts { .. }, Effect::ArmDeadline { .. }]
    ));
    assert_eq!(
        world
            .owner
            .outbox
            .pending()
            .map(OwnedEffect::id)
            .collect::<Vec<_>>(),
        [original]
    );
}

#[test]
fn receipt_collection_keeps_two_effect_slots_reserved_for_maintenance() {
    let mut world = World::cold(EPOCH, 4);
    world.applied(page(&fixture(EPOCH), true));
    world.applied(connect(CONN, b"p1-producer"));
    let _ = world.drain();
    gc_register(&mut world);
    let ping = || Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Pingreq,
    };
    gc_apply(&mut world, ping());
    gc_apply(&mut world, ping());
    assert_eq!(world.owner.outbox.free_slots(), 2);
    let before = world.snapshot();
    assert!(matches!(
        world.owner.step(ping(), GC_GRANT),
        StepOutcome::NeedCapacity { .. }
    ));
    assert_eq!(world.snapshot(), before);
    // A physical sweep is the same control capacity as a new prefix.
    world.owner.receipts.test_request_sweep();
    gc_apply(&mut world, Input::MaintainReceipts);
    assert_eq!(world.owner.outbox.free_slots(), 0);
    let mut sink = Taking(Vec::new());
    assert_eq!(world.owner.dispatch(&mut sink).accepted, 4);
    assert!(matches!(sink.0[0].effect(), Effect::CollectReceipts { .. }));
    assert!(matches!(sink.0[1].effect(), Effect::ArmDeadline { .. }));
}

#[test]
fn receipt_collection_unresolved_result_can_never_be_reported_retired() {
    let mut world = World::connected();
    gc_register(&mut world);
    let flight = gc_admit(&mut world, 7, Qos::AtLeastOnce);
    assert_eq!(
        world.owner.step(retired(&flight), GC_GRANT),
        StepOutcome::Fatal(CoreFault::ImpossibleInput)
    );
    assert_eq!(world.owner.receipt_status().unwrap().2, 1);
}

#[test]
fn receipt_collection_counter_and_tracker_rollback_on_effect_reservation_refusal() {
    let mut world = World::connected();
    gc_register(&mut world);
    let key = world.owner.outbox.reserve(nonzero(CAPACITY - 2)).unwrap();
    let before = world.snapshot();
    let outcome = world.owner.step(publish(7), GC_GRANT);
    assert!(
        matches!(outcome, StepOutcome::NeedCapacity { .. }),
        "{outcome:?}"
    );
    assert_eq!(world.snapshot(), before);
    assert_eq!(world.owner.outbox.release(key), Ok(CAPACITY - 2));
    let flight = gc_admit(&mut world, 7, Qos::ExactlyOnce);
    assert_eq!(flight.operation.sequence().get(), 1);
    assert_eq!(world.owner.receipt_status().unwrap().1, 1);
}

#[test]
fn receipt_collection_box_renewal_preserves_reserved_control_capacity() {
    let mut world = World::connected();
    gc_register(&mut world);
    let before = world.snapshot();
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(2), bound(ENTRIES)),
        Err(RenewRefused::BoxTooSmall {
            capacity: 2,
            needed: 4
        })
    );
    assert_eq!(world.snapshot(), before);
    assert_eq!(
        world
            .owner
            .renew_box(&mut world.authority, nonzero(4), bound(ENTRIES)),
        Ok(())
    );
    assert!(world.owner.collection_ready());
}

#[test]
fn receipt_full_window_consumes_a_fenced_release_before_preparing_its_retry() {
    let mut facts = fixture(EPOCH);
    facts.push(exchange_fact(PRODUCER, 7, 1));
    let mut world = World::cold(EPOCH, CAPACITY);
    world.applied(page(&facts, true));
    world.applied(connect(CONN, b"p1-producer"));
    let _ = world.drain();
    gc_register(&mut world);
    let release = world.submit(pubrel(7));
    assert_eq!(release.operation.sequence().get(), 1);
    world.owner.receipts.test_fill_window(usize::MAX);
    let window = crate::contract::receipts::RECEIPT_WINDOW;
    world.owner.counters.operation = Some(OperationSeq::new(window as u64 + 1));
    assert_eq!(world.owner.receipt_status().unwrap().1, window);
    let fenced = result(
        &release,
        StoreOutcome::RejectedCertain(RejectReason::Fenced),
    );
    let outcome = world.owner.step(fenced, GC_GRANT);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "terminal consumption must progress at full receipt window: {outcome:?}"
    );
    assert!(!world.owner.deadline_is_live(release.deadline));
    // The fence keeps the release until a resolution delay later.
    let kept = world.drain();
    assert_eq!(kinds(&kept), ["ArmDeadline"]);
    let (_, Effect::ArmDeadline { token, .. }) = kept[0] else {
        panic!("the deadline of the reissue")
    };
    gc_apply(&mut world, deadline(token));
    assert!(!world.owner.deadline_is_live(token));
    assert!(
        world.drain().is_empty(),
        "new release waits for a confirmed collection"
    );
    assert_eq!(world.owner.receipt_status().unwrap().2, 0);
    assert_eq!(world.phase(7), Some(ExchangePhase::ReleasePending));
    gc_apply(
        &mut world,
        result(
            &release,
            StoreOutcome::RejectedCertain(RejectReason::Fenced),
        ),
    );
    assert!(
        world.drain().is_empty(),
        "duplicate old refusal cannot schedule another retry"
    );
    gc_apply(&mut world, deadline(release.deadline));
    assert!(
        world.drain().is_empty(),
        "the terminal operation's old timer is stale"
    );
    gc_apply(&mut world, pubrel(7));
    assert!(
        world.drain().is_empty(),
        "client replay cannot create a parallel preparation"
    );
    gc_apply(&mut world, Input::MaintainReceipts);
    let collection_effects = world.drain();
    let Effect::CollectReceipts { collection } = collection_effects[0].1 else {
        panic!("collection frees the control window")
    };
    let expected_removed = crate::contract::receipts::MAX_COLLECTION_ROWS;
    let expected_retained =
        (crate::contract::receipts::RECEIPT_WINDOW as u64) - u64::from(expected_removed);
    assert_eq!(
        collection.closure.through.get(),
        u64::from(expected_removed)
    );
    gc_apply(
        &mut world,
        Input::ReceiptsCollected {
            effect: collection_effects[0].0,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: expected_removed,
                retained: expected_retained,
                more: false,
            },
        },
    );
    gc_apply(&mut world, Input::MaintainReceipts);
    let continuation = world.drain();
    let Effect::Continue { continuation } = continuation[0].1 else {
        panic!("bounded release continuation")
    };
    gc_apply(
        &mut world,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(100_000),
        },
    );
    let retry = world.drain();
    assert_eq!(kinds(&retry), ["Persist", "ArmDeadline"]);
    let Effect::Persist { command } = &retry[0].1 else {
        panic!("release retry")
    };
    let Recipe::ReleaseInbound(command) = command.recipe.get() else {
        panic!("same business termination")
    };
    assert_eq!(command.operation.sequence().get(), window as u64 + 1);
    assert_eq!(
        command.exchange,
        match release.facts {
            CommitFacts::InboundReleased { exchange } => exchange,
            _ => panic!("release"),
        }
    );
    assert_eq!(
        world.owner.receipt_status().unwrap().1,
        expected_retained as usize + 1
    );
    let operation = command.operation;
    let exchange = command.exchange;
    gc_apply(
        &mut world,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(100_000),
        },
    );
    assert!(
        world.drain().is_empty(),
        "a repeated continuation cannot allocate another operation"
    );
    gc_apply(
        &mut world,
        Input::StoreResult {
            effect: retry[0].0,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::InboundReleased {
                exchange,
            })),
        },
    );
    assert_eq!(kinds(&world.drain()), ["EmitPubcomp"]);
    assert_eq!(world.phase(7), None);
    assert_eq!(world.owner.slots.leases.held(), 0);
}

#[test]
fn receipt_collection_deadline_query_reserves_only_the_current_collector_timer() {
    let mut world = World::connected();
    gc_register(&mut world);
    let ordinary = gc_admit(&mut world, 7, Qos::ExactlyOnce);
    assert!(world.owner.deadline_is_live(ordinary.deadline));
    assert!(!world.owner.collection_deadline_is_live(ordinary.deadline));
    world.owner.receipts.test_request_sweep();
    gc_apply(&mut world, Input::MaintainReceipts);
    let collection = world.drain();
    let Effect::ArmDeadline { token, .. } = collection[1].1 else {
        panic!("collector timer")
    };
    assert!(world.owner.collection_deadline_is_live(token));
    gc_apply(&mut world, deadline(token));
    let retry = world.drain();
    let Effect::ArmDeadline {
        token: replacement, ..
    } = retry[1].1
    else {
        panic!("replacement collector timer")
    };
    assert!(
        !world.owner.collection_deadline_is_live(token),
        "retained old reply correlations do not keep an obsolete timer live"
    );
    assert!(world.owner.collection_deadline_is_live(replacement));
    assert!(world.owner.deadline_is_live(ordinary.deadline));
    assert!(!world.owner.collection_deadline_is_live(ordinary.deadline));
}

#[test]
fn lifecycle_retired_unknown_inbound_result_closes_its_receipt_hole_without_ack() {
    use crate::contract::session::{SessionCancellations, SessionChange, SessionEndReason};
    let mut world = World::connected();
    gc_register(&mut world);
    let admission = gc_admit(&mut world, 7, Qos::ExactlyOnce);
    gc_apply(&mut world, unknown(&admission));
    assert_eq!(world.owner.slots.leases.held(), 1);
    gc_apply(
        &mut world,
        Input::EndSession {
            connection: ConnectionKey {
                session: SessionId::new(PRODUCER),
                generation: ConnectionGeneration::new(CONN),
            },
            opened_by: None,
            reason: SessionEndReason::Disconnect,
        },
    );
    let effects = world.drain();
    let (effect, command) = effects
        .iter()
        .find_map(|(id, e)| match e {
            Effect::Persist { command } => Some((*id, command)),
            _ => None,
        })
        .unwrap();
    let operation = command.recipe.operation();
    gc_apply(
        &mut world,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Closed {
                    session: SessionId::new(PRODUCER),
                    route_revision: Revision::new(3),
                    cancelled: SessionCancellations {
                        inbound: 1,
                        deliveries: 0,
                        routes: 0,
                    },
                },
            ))),
        },
    );
    assert_eq!(kinds(&world.drain()), ["SessionChanged"]);
    assert_eq!(world.owner.session_status().retired_flights, 1);
    assert_eq!(
        world.owner.slots.leases.held(),
        1,
        "an unknown admission retains its reconciliation credit"
    );
    gc_apply(&mut world, committed(&admission));
    assert!(
        world.drain().is_empty(),
        "retired_inbound_result_emitted_ack"
    );
    assert_eq!(world.owner.slots.leases.held(), 0);
    assert_eq!(world.owner.session_status().retired_flights, 0);
    assert!(world.owner.slots.is_empty());
    world.owner.receipts.test_request_sweep();
    gc_apply(&mut world, Input::MaintainReceipts);
    let gc = world.drain();
    let Effect::CollectReceipts { collection } = gc[0].1 else {
        panic!("consumed retired result permits collection")
    };
    assert_eq!(
        collection.closure.through,
        operation.sequence(),
        "retired_unknown_receipt_hole_never_closed"
    );
    assert_eq!(
        world.owner.sessions.len(),
        2,
        "other destinations remain owned"
    );
}
#[test]
fn a_product_retained_publish_is_a_durable_admission_even_without_live_subscribers() {
    let mut world = World::connected();
    world.owner.lifecycle_enabled = true;
    let mut input = publish_with(CONN, 7, Qos::AtLeastOnce, b"retained");
    if let Input::Packet {
        packet: InboundPacket::Publish { topic, retain, .. },
        ..
    } = &mut input
    {
        *topic = bytes(b"retained/new");
        *retain = true;
    }
    world.applied(input);
    let effects = world.drain();
    assert!(effects.iter().any(|(_,effect)| matches!(effect,Effect::Persist {command} if matches!(command.recipe.get(),Recipe::RetainedPublication(value) if value.admission.targets.is_empty() && value.admission.retain))), "retained_publish_did_not_enter_durable_admission");
}
#[test]
fn a_retained_qos0_occurrence_has_a_durable_command_without_an_mqtt_identifier() {
    let mut world = World::connected();
    world.owner.lifecycle_enabled = true;
    world.applied(product_settings(CONN, 8));
    let _ = world.drain();
    let input = Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 1,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"retained/q0"),
            payload: bytes(b"q0"),
            qos: Qos::AtMostOnce,
            retain: true,
            dup: false,
            packet_id: None,
        },
    };
    assert!(matches!(
        world.owner.step(
            input,
            TurnGrant {
                work_limit: WorkUnits::new(100000)
            }
        ),
        StepOutcome::Applied { .. }
    ));
    let effects = world.drain();
    assert!(effects.iter().any(|(_,effect)| matches!(effect,Effect::Persist {command} if matches!(command.recipe.get(),Recipe::RetainedQos0(value) if value.costs.exchange_slots==ExchangeSlots::ZERO))), "retained_qos0_bypassed_durable_mutation_or_invented_exchange");
    assert!(world.owner.slots.is_empty());
    assert_eq!(world.owner.slots.leases.held(), 0);
    assert!(!effects.iter().any(|(_, effect)| matches!(
        effect,
        Effect::EmitFrame { .. } | Effect::EmitQos0 { .. } | Effect::EmitPublish { .. }
    )));
}
#[test]
fn retained_qos2_pubrel_never_remutates_a_newer_retained_version() {
    let mut world = World::connected();
    world.owner.lifecycle_enabled = true;
    let turn = TurnGrant {
        work_limit: WorkUnits::new(100000),
    };
    let mut first = publish_with(CONN, 7, Qos::ExactlyOnce, b"A");
    if let Input::Packet {
        packet: InboundPacket::Publish { topic, retain, .. },
        ..
    } = &mut first
    {
        *topic = bytes(b"retained/new");
        *retain = true;
    }
    assert!(matches!(
        world.owner.step(first, turn),
        StepOutcome::Applied { .. }
    ));
    let effects = world.drain();
    let (effect, operation, facts, first_publication) = effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::RetainedPublication(value) => Some((
                    *effect,
                    command.recipe.operation(),
                    CommitFacts::PublicationAdmitted {
                        publication: value.admission.publication,
                        exchange: value.admission.source.exchange,
                    },
                    value.admission.publication,
                )),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
    });
    assert!(world.drain().is_empty());
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
    });
    assert_eq!(kinds(&world.drain()), ["EmitPubrec"]);
    let mut next = publish_with(CONN, 8, Qos::AtLeastOnce, b"B");
    if let Input::Packet {
        packet: InboundPacket::Publish { topic, retain, .. },
        ..
    } = &mut next
    {
        *topic = bytes(b"retained/new");
        *retain = true;
    }
    assert!(matches!(
        world.owner.step(next, turn),
        StepOutcome::Applied { .. }
    ));
    let effects = world.drain();
    let (effect, operation, facts) = effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::RetainedPublication(value) => {
                    assert_ne!(value.admission.publication, first_publication);
                    Some((
                        *effect,
                        command.recipe.operation(),
                        CommitFacts::PublicationAdmitted {
                            publication: value.admission.publication,
                            exchange: value.admission.source.exchange,
                        },
                    ))
                }
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
    });
    assert_eq!(kinds(&world.drain()), ["EmitPuback"]);
    world.applied(pubrel(7));
    let effects = world.drain();
    let (effect, operation, exchange) = effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) => {
                    Some((*effect, command.recipe.operation(), release.exchange))
                }
                _ => None,
            },
            _ => None,
        })
        .expect("late_pubrel_remutated_retained_version");
    assert!(!effects.iter().any(|(_,item)|matches!(item,Effect::Persist {command} if matches!(command.recipe.get(),Recipe::RetainedPublication(_)|Recipe::RetainedQos0(_)))),"late_pubrel_remutated_retained_version");
    world.applied(Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::InboundReleased {
            exchange,
        })),
    });
    assert_eq!(kinds(&world.drain()), ["EmitPubcomp"]);
    world.applied(pubrel(7));
    assert_eq!(kinds(&world.drain()), ["EmitPubcompNotFound"]);
}

/// Review D1: the exchanges a closed connection ends are finished in the
/// order of their slots, whatever the order in which the session's index
/// holds them. 6 stays pending in slot 0, so the table is never empty; 7
/// and 8 take slots 1 and 2 and end, so the free list hands out 2 then 1:
/// 9 takes slot 2 and 10 slot 1, and the index of the session holds
/// [0, 2, 1]. The PUBACKs of 9 and 10 are made eligible and never written;
/// the connection closes. The finished ring then records 10 (slot 1)
/// before 9 (slot 2).
#[test]
fn a_closed_connection_finishes_its_acknowledgements_in_slot_order() {
    let wide = OwnerConfig {
        max_exchanges: bound(4),
        max_deliveries: bound(4),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(64),
        ..config()
    };
    let mut world = World::with(wide, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    world.applied(connect(CONN, b"p1-producer"));
    assert_eq!(kinds(&world.drain()), ["EmitConnack"]);
    let _pending = world.submit(qos1_publish(6, 1, false));
    let seven = world.submit(qos1_publish(7, 1, false));
    let eight = world.submit(qos1_publish(8, 1, false));
    for flight in [&seven, &eight] {
        world.applied(committed(flight));
        let ack = world.drain().remove(0);
        world.applied(written(&ack));
    }
    assert_eq!(world.owner.slots.len(), 1);
    let nine = world.submit(qos1_publish(9, 1, false));
    let ten = world.submit(qos1_publish(10, 1, false));
    let slot = |world: &World, raw| {
        world
            .owner
            .slot_of(SessionId::new(PRODUCER), packet_id(raw))
            .expect("an exchange")
    };
    assert!(
        slot(&world, 9) > slot(&world, 10),
        "fixture: 9 took the higher slot"
    );
    world.applied(committed(&nine));
    world.applied(committed(&ten));
    world.applied(Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN),
    });
    assert_eq!(world.owner.slots.len(), 1, "6 stays, its result unknown");
    let finished: Vec<_> = world
        .snapshot()
        .finished
        .iter()
        .map(|done| done.operation)
        .collect();
    assert_eq!(
        finished[finished.len() - 2..],
        [ten.operation, nine.operation],
        "finished in slot order"
    );
}

/// The values a QoS 1 delivery moves on its steady path keep their sizes:
/// each is set by a variant that path uses, and most of it is identifiers
/// (`moves.md`). A cold variant that grew one of them would make every
/// move of the hot ones larger.
#[test]
fn the_values_a_delivery_moves_do_not_grow() {
    use crate::contract::outcome::StoreReply;
    use core::mem::size_of;
    // `StoreResult { effect 24, operation 32, reply }`, the reply of a
    // finished delivery `{ delivery 40, target 8, packet_id, claim 32 }`.
    assert!(size_of::<Input>() <= 152, "{}", size_of::<Input>());
    assert!(size_of::<StoreReply>() <= 88, "{}", size_of::<StoreReply>());
    // `EmitPublish { connection 16, delivery 40, claim 32, topic, payload, .. }`
    // under its 24-byte identity.
    assert!(
        size_of::<OwnedEffect>() <= 176,
        "{}",
        size_of::<OwnedEffect>()
    );
    // `Admit`, with its `InFlight` (80) and publication (32).
    assert!(size_of::<Change>() <= 224, "{}", size_of::<Change>());
    assert_eq!(size_of::<Result<Change, Stop>>(), size_of::<Change>());
}

/// With a store adapter that answers a business `Persist` when it accepts
/// it, the admission arms no deadline: no token, no index entry, no
/// `ArmDeadline`. An answer that leaves the outcome unknown arms the first
/// deadline, and that deadline resolves as any other (record 0001).
#[test]
fn a_persist_answered_on_accept_arms_a_deadline_only_on_an_unknown_answer() {
    let mut world = World::connected();
    world.owner.set_persist_answered_on_accept(true);
    world.applied(publish_with(CONN, 7, Qos::AtLeastOnce, b"qos1"));
    let effects = world.drain();
    assert_eq!(
        kinds(&effects),
        ["Persist"],
        "no deadline for the answered Persist"
    );
    let (effect, Effect::Persist { command }) = &effects[0] else {
        panic!("the admission")
    };
    let Recipe::AdmitPublication(admit) = command.recipe.get() else {
        panic!("an admission")
    };
    assert_eq!(world.in_flight(7).deadline(), None);
    assert_eq!(world.owner.slots.deadlines(), 0);
    let flight = Flight {
        effect: *effect,
        operation: admit.operation,
        deadline: NO_DEADLINE,
        facts: CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange: admit.source.exchange,
        },
    };
    world.applied(unknown(&flight));
    let effects = world.drain();
    assert_eq!(
        kinds(&effects),
        ["ArmDeadline"],
        "the unknown answer arms the first deadline"
    );
    let (_, Effect::ArmDeadline { token, .. }) = effects[0] else {
        panic!("a deadline")
    };
    assert_eq!(world.in_flight(7).deadline(), Some(token));
    assert_eq!(world.in_flight(7).phase, CommandPhase::Indeterminate);
    world.applied(deadline(token));
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["ResolveAndFence", "ArmDeadline"]);
    // A certain answer to the admission ends it as on the general path.
    let committed_flight = Flight {
        deadline: token,
        ..flight
    };
    world.applied(committed(&committed_flight));
    assert!(!kinds(&world.drain()).contains(&"ArmDeadline"));
}

/// Design 5 of the conformance fix plan, the native witness of
/// MQTT-4.3.3-9: after a negative PUBREC for Packet Identifier 7 was
/// written, a PUBLISH with that identifier on the same connection, DUP
/// clear and DUP set, is a new application message: a fresh admission
/// (a new operation), and its commit is answered by a successful PUBREC.
/// Messages `conformance-guard: ...` name what must hold before the claim
/// is graded; `conformance-assert: second-use-admitted` names the claim's
/// assertion (`mqttiumd/conformance/claims.json`).
#[test]
fn a_refused_qos2_publish_identifier_can_start_a_new_admission() {
    let reasons = [
        (
            RejectReason::CapacityExceeded(Resource::PayloadBytes),
            AckReason::QuotaExceeded,
        ),
        (RejectReason::Fenced, AckReason::ImplementationSpecificError),
    ];
    for (rejection, reason) in reasons {
        for dup in [false, true] {
            let mut world = World::admission_pending();
            let first = world.flights[0];
            world.applied(result(&first, StoreOutcome::RejectedCertain(rejection)));
            let refusal = world.drain();
            assert_eq!(
                kinds(&refusal),
                ["EmitPubrecRefusal"],
                "conformance-guard: first-refusal"
            );
            assert_eq!(
                refusal[0].1,
                frame_to(CONN, pubrec(reason)),
                "conformance-guard: first-refusal"
            );
            world.applied(written(&refusal[0]));
            assert!(
                world.drain().is_empty(),
                "conformance-guard: refusal-written"
            );

            // The next PUBLISH with that identifier is a new one: graded on
            // what the core does with it, not on its internal phase table.
            let Input::Packet {
                connection,
                ingress_order,
                packet:
                    InboundPacket::Publish {
                        expiry,
                        properties,
                        topic,
                        qos,
                        retain,
                        packet_id,
                        payload,
                        ..
                    },
            } = publish(7)
            else {
                panic!("a publication")
            };
            let again = Input::Packet {
                connection,
                ingress_order,
                packet: InboundPacket::Publish {
                    expiry,
                    properties,
                    topic,
                    qos,
                    retain,
                    dup,
                    packet_id,
                    payload,
                },
            };
            let outcome = world.step(again);
            let effects = world.drain();
            assert_eq!(
                (outcome, kinds(&effects)),
                (
                    StepOutcome::Applied {
                        work_used: WorkUnits::new(1),
                        progress: Progress::WaitingForEffects,
                    },
                    vec!["Persist", "ArmDeadline"]
                ),
                "conformance-assert: second-use-admitted (no new admission, dup {dup})"
            );
            let (effect, Effect::Persist { command }) = &effects[0] else {
                panic!("conformance-assert: second-use-admitted (no command)")
            };
            let (_, Effect::ArmDeadline { token, .. }) = &effects[1] else {
                panic!("conformance-assert: second-use-admitted (no deadline)")
            };
            let (publication, exchange) = match command.recipe.get() {
                Recipe::AdmitPublication(admit) => (admit.publication, admit.source.exchange),
                Recipe::ClaimedPublication(claimed) => (
                    claimed.admission.publication,
                    claimed.admission.source.exchange,
                ),
                Recipe::MultiClaimedPublication(claimed) => (
                    claimed.admission.publication,
                    claimed.admission.source.exchange,
                ),
                _ => panic!("conformance-assert: second-use-admitted (not an admission)"),
            };
            assert_ne!(
                command.recipe.operation(),
                first.operation,
                "conformance-assert: second-use-admitted (the first operation again)"
            );
            assert_eq!(
                world.phase(7),
                PENDING,
                "conformance-assert: second-use-admitted (not pending, dup {dup})"
            );
            let second = Flight {
                effect: *effect,
                operation: command.recipe.operation(),
                deadline: *token,
                facts: CommitFacts::PublicationAdmitted {
                    publication,
                    exchange,
                },
            };
            world.flights.push(second);
            world.applied(committed(&second));
            let answer = world.drain();
            assert_eq!(
                kinds(&answer),
                ["EmitPubrec"],
                "conformance-assert: second-use-admitted (no PUBREC, dup {dup})"
            );
            assert_eq!(
                answer[0].1,
                frame_to(CONN, pubrec(AckReason::Success)),
                "conformance-assert: second-use-admitted (not a successful PUBREC, dup {dup})"
            );
            assert_eq!(
                world.phase(7),
                AWAIT,
                "conformance-assert: second-use-admitted (not awaiting PUBREL, dup {dup})"
            );
        }
    }
}
