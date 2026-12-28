//! The store adapter of the bench: what is volatile around a writer.
//!
//! `SimStore` wraps any `DurableStore` and keeps apart the four places a
//! command can be (DEM-013):
//!
//! | Place | Held in |
//! | - | - |
//! | Durable state | the wrapped store |
//! | Transaction in preparation | inside one call of the wrapped store |
//! | Command in transit | `transit`: accepted, not in the writer yet |
//! | Result that is ready | `ready`: produced, not delivered yet |
//!
//! Nothing moves by itself. The scheduler picks one elementary action at
//! a time among `eligible`, each with a stable identity (ADR 0002). The
//! named injection points of `contracts/v1/fault-points.json` sit on the
//! passages between those places, and every fault that is reached
//! records a `FaultHit`.
//!
//! The adapter is also the dispatcher of ADR 0003: it remembers the work
//! it accepted and hands a result over only when it answers one of them.
//! A result that answers nothing in flight is refused and recorded. Each
//! acceptance has a ticket of its own: a copy of an earlier result, left
//! over by a duplication, never answers work submitted again under the
//! same identity.
//!
//! A crash keeps the wrapped store and the evidence already recorded,
//! and loses everything else.
//!
//! Group commit (record 0045). By default each command enters the writer
//! alone: one action, one transaction. An adapter told to commit in
//! groups (`commit_in_groups`) lets the action that moves a command into
//! the writer take with it the commands waiting around it: the
//! consecutive `Persist` commands of the transit, in their order of
//! acceptance, that no fault holds, up to a bound. A resolution, an
//! opening or a held command ends the group, as any other request ends
//! the group of the store worker of the product. The members are handed
//! to the store in one call, which commits them together; then the
//! evidence of each is recorded as for a command alone, every commit
//! before any result, and each result travels alone from there. Nothing
//! of a member exists outside the store before that call returned.

use std::collections::{BTreeMap, VecDeque};

use mqttiumd_contract::command::{Command, OpenEpoch, OpeningAttempt, Recipe, StartupNonce};
use mqttiumd_contract::effects::{
    Effect, EffectSink, Input, OwnedEffect, RecoveredFact, SubmitBlock, SubmitResult,
};
use mqttiumd_contract::ids::{EffectId, InboundPacketId, OperationId, RunEpoch, SessionId};
use mqttiumd_contract::outcome::{
    EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StoreOutcome, StoreReply,
};

use mqttiumd_store_api::{Applied, ReadError};

use super::durable::{DurableStore, RecoveryCursor, RecoveryPage, RecoveryRefused, Resolved};

/// A named injection point of the fault catalogue.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum FaultPoint {
    /// The adapter accepted a command that has not entered the writer.
    CommandTransit,
    /// A resolution read the absence of its operation in the writer, and
    /// its fence has not been written. A resolution that finds a receipt,
    /// a fence or a retired identity does not reach it.
    FenceTransit,
    /// The command is ruled and what it writes is ready, but not committed.
    CommitPrepared,
    /// The commit is durable; the application does not have its result.
    CommitLogged,
    /// The transaction is committed and no result exists yet.
    CommitApplied,
    /// The result is ready on the store side and not delivered.
    ResultReady,
    /// The result reached the core, which has not finished consuming it.
    ResultConsume,
}

impl FaultPoint {
    /// The name of the point in `contracts/v1/fault-points.json`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::CommandTransit => "store.command.transit",
            Self::FenceTransit => "store.fence.transit",
            Self::CommitPrepared => "store.commit.prepared",
            Self::CommitLogged => "store.commit.logged",
            Self::CommitApplied => "store.commit.applied",
            Self::ResultReady => "store.result.ready",
            Self::ResultConsume => "store.result.consume",
        }
    }

    /// The actions the catalogue allows at this point.
    #[must_use]
    pub const fn actions(self) -> &'static [FaultAction] {
        match self {
            Self::CommandTransit => &[FaultAction::HoldCommand],
            Self::FenceTransit => &[FaultAction::HoldCommand, FaultAction::RefuseFence],
            Self::CommitPrepared
            | Self::CommitLogged
            | Self::CommitApplied
            | Self::ResultConsume => &[FaultAction::Barrier],
            Self::ResultReady => &[
                FaultAction::DropResult,
                FaultAction::DelayResult,
                FaultAction::DuplicateResult,
            ],
        }
    }
}

/// What a fault does when it is reached.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FaultAction {
    /// The command stays in transit until it is released. At the fence
    /// point it is the fence that is held; once released it reads again
    /// when it enters the writer, and fences only an operation that is
    /// still absent.
    HoldCommand,
    /// The write of this one fence is impossible; the store stays
    /// available for everything else. The resolution answers unknown.
    RefuseFence,
    /// The adapter stops at the point until it is resumed or crashed.
    Barrier,
    /// The result is lost on its way to the core.
    DropResult,
    /// The result stays ready until it is released.
    DelayResult,
    /// The result is made ready twice.
    DuplicateResult,
}

impl FaultAction {
    /// The name of the action in `contracts/v1/fault-points.json`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::HoldCommand => "hold_command",
            Self::RefuseFence => "refuse_fence",
            Self::Barrier => "barrier",
            Self::DropResult => "drop_result",
            Self::DelayResult => "delay_result",
            Self::DuplicateResult => "duplicate_result",
        }
    }
}

/// The kind of work the adapter carries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WorkKind {
    AnnotatedPublication,
    WithClaims,
    WillPublication,
    ExpiringPublication,
    TimedReplaySubscriptions,
    ExpireDelivery,
    RetainedPublication,
    RetainedQos0,
    ReplaySubscriptions,
    AdmitPublication,
    ClaimedPublication,
    MultiClaimedPublication,
    ReleaseInbound,
    ChangeSubscriptions,
    ClaimDelivery,
    FinishDelivery,
    PreparePubrel,
    ConsumeDelivery,
    UpdateSubscriptions,
    SessionLifecycle,
    ResolveAndFence,
    OpenEpoch,
}

impl WorkKind {
    /// The type name used in traces and in the fault catalogue.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::AnnotatedPublication => "AnnotatedPublication",
            Self::WithClaims => "WithClaims",
            Self::WillPublication => "WillPublication",
            Self::ExpiringPublication => "ExpiringPublication",
            Self::TimedReplaySubscriptions => "TimedReplaySubscriptions",
            Self::ExpireDelivery => "ExpireDelivery",
            Self::RetainedPublication => "RetainedPublication",
            Self::RetainedQos0 => "RetainedQos0",
            Self::ReplaySubscriptions => "ReplaySubscriptions",
            Self::AdmitPublication => "AdmitPublication",
            Self::ClaimedPublication => "ClaimedPublication",
            Self::MultiClaimedPublication => "MultiClaimedPublication",
            Self::ReleaseInbound => "ReleaseInbound",
            Self::ChangeSubscriptions => "ChangeSubscriptions",
            Self::ClaimDelivery => "ClaimDelivery",
            Self::FinishDelivery => "FinishDelivery",
            Self::PreparePubrel => "PreparePubrel",
            Self::ConsumeDelivery => "ConsumeDelivery",
            Self::UpdateSubscriptions => "UpdateSubscriptions",
            Self::SessionLifecycle => "SessionLifecycle",
            Self::ResolveAndFence => "ResolveAndFence",
            Self::OpenEpoch => "OpenEpoch",
        }
    }
}

/// The stable identity of one piece of work: the effect that carried
/// it, or the attempt of an opening.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum WorkId {
    Effect(EffectId),
    Opening(OpeningAttempt),
}

/// The nonce of one start-up of the process under test, drawn from the
/// seed of the run and the number of restarts before it. The bench is
/// the trusted code that draws it: two start-ups of one run never share
/// a nonce, and the same run draws the same ones again.
#[must_use]
pub fn startup_nonce(seed: u64, restart: u64) -> StartupNonce {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&seed.to_be_bytes());
    bytes[8..].copy_from_slice(&restart.to_be_bytes());
    StartupNonce::new(bytes)
}

/// What the store answered to one piece of work.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answer {
    Operation {
        operation: OperationId,
        reply: StoreReply,
    },
    Opening {
        command: OpenEpoch,
        outcome: OpeningOutcome,
    },
}

/// Which passages a fault watches. A passage that every set field
/// matches is counted; the fault is reached at its `occurrence`-th one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FaultSpec {
    pub point: FaultPoint,
    pub action: FaultAction,
    pub kind: Option<WorkKind>,
    /// The inbound exchange slot a command comes from. The bench knows a
    /// client's packet, never an `OperationId` (ADR 0003).
    pub source: Option<(SessionId, InboundPacketId)>,
    /// One-based.
    pub occurrence: u64,
}

/// Index of an armed fault, in arming order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct FaultId(pub usize);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FaultRefused {
    /// The catalogue does not allow this action at this point.
    ActionNotAllowed,
    /// Occurrences are counted from one.
    ZeroOccurrence,
    TableFull,
    /// An armed fault watches the same point and may select the same
    /// passage: it names the same occurrence, or it counts over another
    /// set (one of the two leaves the kind or the source open). Only one
    /// fault fires at a passage: two faults never select one element.
    Overlaps(FaultId),
    /// A duplicated result takes one more result slot than its command
    /// did. The slot is reserved when the fault is armed; this one would
    /// leave no slot for a command.
    NoResultSlot,
}

/// Evidence recorded by the adapter, in order. Lot L3 owns the trace
/// records these are written as.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum StoreEvent {
    /// The adapter took the work; it is in transit. An opening carries
    /// the whole command it submits.
    CommandSubmitted {
        id: WorkId,
        kind: WorkKind,
        operation: Option<OperationId>,
        opening: Option<OpenEpoch>,
    },
    /// The writer committed the effect of this work, durably. An opening
    /// that wrote the ledger carries the epoch it opened, read from the
    /// ledger after the write: once per epoch, however often the command
    /// is answered `Committed` again.
    CommitStable {
        id: WorkId,
        operation: Option<OperationId>,
        opened: Option<EpochOpened>,
    },
    /// The writer made a fence durable for this operation.
    FenceStable { id: WorkId, operation: OperationId },
    /// The fence of this resolution was refused by an injection. It is
    /// recorded where `FenceStable` would be, so that a refusal is never
    /// inferred from a missing record.
    FenceRefused { id: WorkId, operation: OperationId },
    /// A result exists on the store side.
    ResultReady { id: WorkId, answer: Answer },
    /// The result was handed to the core. `produced` when it came out of
    /// this adapter's own pipeline, after its `ResultReady`; a result
    /// presented from outside (`present_result`) was produced by no store.
    ResultDelivered {
        id: WorkId,
        answer: Answer,
        produced: bool,
    },
    /// An armed fault was reached and its action applied.
    FaultHit {
        fault: FaultId,
        point: FaultPoint,
        action: FaultAction,
        /// The matching passage it was reached at, counted from one.
        occurrence: u64,
        id: WorkId,
        operation: Option<OperationId>,
    },
    /// A result answered no work in flight. It was refused (ADR 0003).
    UncorrelatedResult {
        id: WorkId,
        operation: Option<OperationId>,
        reason: Uncorrelated,
    },
    /// The adapter read one page of the recovery inventory, in the data
    /// set whose last opened epoch was `run_epoch`. `page` counts from
    /// zero within one inventory.
    RecoveryPageRead {
        run_epoch: RunEpoch,
        page: u64,
        last: bool,
        facts: Vec<RecoveredFact>,
    },
    /// The command or the result a fault held was released.
    HeldItemReleased { fault: FaultId },
}

/// Why a result answered no work in flight.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Uncorrelated {
    /// No acceptance it answers is in flight: none under its identity,
    /// or only a later one.
    NoWorkInFlight,
    /// Work is in flight under its identity, for another operation.
    OperationMismatch,
}

/// One elementary action of the scheduler on the store.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StoreAction {
    /// Move a command in transit into the writer.
    EnterWriter(WorkId),
    /// Release a command a fault holds in transit.
    ReleaseCommand(WorkId),
    /// Hand a ready result to the dispatcher.
    DeliverResult(WorkId),
    /// Release a result a fault delays.
    ReleaseResult(WorkId),
}

/// A result handed over by the dispatcher.
#[derive(PartialEq, Eq, Debug)]
pub enum Delivery {
    /// The answer to a store effect, as the input the core consumes.
    Store(Input),
    /// The answer to an opening, for `EpochOpening::observe`.
    Opening(OpeningReply),
}

/// What one action did.
#[derive(PartialEq, Eq, Debug)]
pub enum Performed {
    /// The command ran in the writer; its result is ready, or was
    /// dropped by a fault.
    Executed,
    /// A barrier was reached: the adapter is stopped at this point.
    Halted(FaultPoint),
    /// The work reached a point that holds it: it is back in transit,
    /// held, and has not changed the store.
    Held(FaultPoint),
    /// A held command or a delayed result was released.
    Released,
    /// The result was handed over. `barrier` tells that the adapter
    /// stopped right after: the core has not finished consuming it.
    Delivered { delivery: Delivery, barrier: bool },
    /// The result answered nothing in flight; it was refused and
    /// recorded.
    Uncorrelated,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ActionRefused {
    /// The adapter is stopped at a barrier.
    Halted,
    /// The action is not among the eligible ones.
    NotEligible,
    /// A durable read failed; it establishes no absence or result.
    Read(ReadError),
}

/// The bounds of the adapter.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct AdapterLimits {
    /// Commands accepted and not in the writer yet.
    pub operations_in_flight: usize,
    /// Results owed: commands in transit plus results not delivered.
    /// An armed `DuplicateResult` reserves one more until its copies are
    /// delivered; a fault that is never reached keeps it for the run.
    pub result_slots: usize,
    pub faults: usize,
    /// Events kept until they are taken. Past it, evidence is lost and
    /// the run is inconclusive.
    pub events: usize,
}

enum Work {
    Persist(Command),
    Resolve(OperationId),
    Open(OpenEpoch),
}

struct Transit {
    id: WorkId,
    ticket: u64,
    work: Work,
    /// The fault that holds it, while one does.
    held: Option<FaultId>,
    /// It passed the fence point once. Entering the writer again, it is
    /// the same item: that passage is not counted again.
    fence_passed: bool,
}

/// The inbound exchange slot a command comes from.
type Source = Option<(SessionId, InboundPacketId)>;

struct Ready {
    id: WorkId,
    ticket: u64,
    kind: WorkKind,
    source: Source,
    answer: Answer,
    /// The fault that delays it, while one does.
    delayed: Option<FaultId>,
}

struct ArmedFault {
    spec: FaultSpec,
    seen: u64,
    hits: u64,
}

/// A result on its way: the work it answers, the ticket of that work's
/// acceptance, and where it comes from.
#[derive(Clone, Copy)]
struct Origin {
    id: WorkId,
    ticket: u64,
    kind: WorkKind,
    source: Source,
}

/// A result the writer produced and that is not ready yet.
struct Produced {
    origin: Origin,
    answer: Answer,
    /// It wrote, and has not passed the point after its commit yet.
    applied: bool,
}

/// Where a barrier stopped the adapter, and what is left to do there:
/// the result it stopped on, then those of the members of its group that
/// come after it.
struct Halt {
    point: FaultPoint,
    pending: VecDeque<Produced>,
}

/// Commits several commands together and answers each, in their order,
/// as `DurableStore::apply` would have answered them one after the other:
/// as many answers as commands. `LogStore::apply_group` is one.
pub type ApplyGroup<S> = fn(&mut S, &[&Command]) -> Vec<Applied>;

/// What an adapter that commits in groups did, counted. It is evidence of
/// the bench about itself: no trace record carries it.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct GroupEvidence {
    /// Groups handed to the store, those of one command included.
    pub groups: u64,
    /// Groups of more than one command.
    pub shared: u64,
    /// Commands those groups held, in all.
    pub commands: u64,
    /// The commands of the largest group.
    pub largest: u64,
}

impl GroupEvidence {
    fn count(&mut self, members: usize) {
        let members = u64::try_from(members).unwrap_or(u64::MAX);
        self.groups = self.groups.saturating_add(1);
        self.shared = self.shared.saturating_add(u64::from(members > 1));
        self.commands = self.commands.saturating_add(members);
        self.largest = self.largest.max(members);
    }

    /// Adds what another adapter of the same run counted.
    pub fn absorb(&mut self, other: Self) {
        self.groups = self.groups.saturating_add(other.groups);
        self.shared = self.shared.saturating_add(other.shared);
        self.commands = self.commands.saturating_add(other.commands);
        self.largest = self.largest.max(other.largest);
    }
}

/// The deterministic store adapter. See the module documentation.
pub struct SimStore<S> {
    store: S,
    limits: AdapterLimits,
    transit: VecDeque<Transit>,
    ready: VecDeque<Ready>,
    /// The work in flight whose result the dispatcher still expects, the
    /// operation it names and the ticket of its acceptance.
    awaited: BTreeMap<WorkId, (Option<OperationId>, u64)>,
    /// The ticket of the next acceptance.
    next_ticket: u64,
    faults: Vec<ArmedFault>,
    halt: Option<Halt>,
    events: Vec<StoreEvent>,
    evidence_lost: bool,
    /// The number the next page of the current inventory will carry.
    recovery_page: u64,
    /// The fault reached by the last passage that reached one.
    last_hit: Option<FaultId>,
    /// How the writer commits several commands together and the most it
    /// takes at once, when the adapter commits in groups.
    group: Option<(ApplyGroup<S>, usize)>,
    /// What it committed that way, not taken yet.
    grouped: GroupEvidence,
}

/// What a crash leaves: the store and the evidence already recorded.
pub struct Crashed<S> {
    pub store: S,
    pub events: Vec<StoreEvent>,
    pub evidence_lost: bool,
}

fn describe(work: &Work) -> (WorkKind, Option<OperationId>, Source) {
    match work {
        Work::Persist(command) => match command.recipe.get() {
            Recipe::AnnotatedPublication(_) => (
                WorkKind::AnnotatedPublication,
                Some(command.recipe.operation()),
                command
                    .recipe
                    .get()
                    .admission()
                    .map(|a| (a.source.session, a.source.packet_id)),
            ),
            Recipe::WithClaims(_) => (
                WorkKind::WithClaims,
                Some(command.recipe.operation()),
                command
                    .recipe
                    .get()
                    .admission()
                    .map(|a| (a.source.session, a.source.packet_id)),
            ),
            Recipe::WillPublication(value) => {
                (WorkKind::WillPublication, Some(value.operation), None)
            }
            Recipe::ExpiringPublication(_) => (
                WorkKind::ExpiringPublication,
                Some(command.recipe.operation()),
                command
                    .recipe
                    .get()
                    .admission()
                    .map(|a| (a.source.session, a.source.packet_id)),
            ),
            Recipe::TimedReplaySubscriptions(value) => (
                WorkKind::TimedReplaySubscriptions,
                Some(value.replay.update.operation),
                None,
            ),
            Recipe::ExpireDelivery(value) => {
                (WorkKind::ExpireDelivery, Some(value.finish.operation), None)
            }
            Recipe::RetainedPublication(value) => (
                WorkKind::RetainedPublication,
                Some(value.admission.operation),
                Some((
                    value.admission.source.session,
                    value.admission.source.packet_id,
                )),
            ),
            Recipe::RetainedQos0(value) => (WorkKind::RetainedQos0, Some(value.operation), None),
            Recipe::ReplaySubscriptions(value) => (
                WorkKind::ReplaySubscriptions,
                Some(value.update.operation),
                None,
            ),
            Recipe::AdmitPublication(admit) => (
                WorkKind::AdmitPublication,
                Some(admit.operation),
                Some((admit.source.session, admit.source.packet_id)),
            ),
            Recipe::ClaimedPublication(claimed) => (
                WorkKind::ClaimedPublication,
                Some(claimed.admission.operation),
                Some((
                    claimed.admission.source.session,
                    claimed.admission.source.packet_id,
                )),
            ),
            Recipe::MultiClaimedPublication(claimed) => (
                WorkKind::MultiClaimedPublication,
                Some(claimed.admission.operation),
                Some((
                    claimed.admission.source.session,
                    claimed.admission.source.packet_id,
                )),
            ),
            Recipe::ReleaseInbound(release) => (
                WorkKind::ReleaseInbound,
                Some(release.operation),
                Some((release.source_session, release.packet_id)),
            ),
            Recipe::ChangeSubscriptions(change) => {
                (WorkKind::ChangeSubscriptions, Some(change.operation), None)
            }
            Recipe::ClaimDelivery(claim) => (WorkKind::ClaimDelivery, Some(claim.operation), None),
            Recipe::FinishDelivery(finish) => {
                (WorkKind::FinishDelivery, Some(finish.operation), None)
            }
            Recipe::PreparePubrel(delivery) => {
                (WorkKind::PreparePubrel, Some(delivery.operation), None)
            }
            Recipe::ConsumeDelivery(consume) => {
                (WorkKind::ConsumeDelivery, Some(consume.operation), None)
            }
            Recipe::UpdateSubscriptions(change) => {
                (WorkKind::UpdateSubscriptions, Some(change.operation), None)
            }
            Recipe::SessionLifecycle(change) => {
                (WorkKind::SessionLifecycle, Some(change.operation), None)
            }
            Recipe::WideAdmit(admit) => (
                WorkKind::AdmitPublication,
                Some(admit.operation),
                Some((admit.source.session, admit.source.packet_id)),
            ),
            Recipe::WideRetainedQos0(value) => {
                (WorkKind::RetainedQos0, Some(value.operation), None)
            }
            Recipe::WideWill(value) => (WorkKind::WillPublication, Some(value.operation), None),
            Recipe::ReplayPage(page) => (WorkKind::ReplaySubscriptions, Some(page.operation), None),
        },
        Work::Resolve(operation) => (WorkKind::ResolveAndFence, Some(*operation), None),
        Work::Open(_) => (WorkKind::OpenEpoch, None, None),
    }
}

fn operation_of(answer: Answer) -> Option<OperationId> {
    match answer {
        Answer::Operation { operation, .. } => Some(operation),
        Answer::Opening { .. } => None,
    }
}

impl<S: DurableStore> SimStore<S> {
    /// Wraps a store. Nothing is in flight.
    #[must_use]
    pub fn new(store: S, limits: AdapterLimits) -> Self {
        Self {
            store,
            limits,
            transit: VecDeque::new(),
            ready: VecDeque::new(),
            awaited: BTreeMap::new(),
            next_ticket: 0,
            faults: Vec::new(),
            halt: None,
            events: Vec::new(),
            evidence_lost: false,
            recovery_page: 0,
            last_hit: None,
            group: None,
            grouped: GroupEvidence::default(),
        }
    }

    /// Makes the writer commit in groups from now on: the action that
    /// moves a command into the writer takes with it the `Persist`
    /// commands waiting around it, at most `max` in all, and `apply`
    /// commits them together. A bound of zero is a bound of one.
    pub fn commit_in_groups(&mut self, apply: ApplyGroup<S>, max: usize) {
        self.group = Some((apply, max.max(1)));
    }

    /// Takes the count of what was committed in groups since the last
    /// call.
    pub fn take_group_evidence(&mut self) -> GroupEvidence {
        core::mem::take(&mut self.grouped)
    }

    /// The wrapped store, for inspection and for the commands that do
    /// not travel as effects (administration, recovery pages).
    #[must_use]
    pub fn store(&self) -> &S {
        &self.store
    }

    /// The wrapped store, mutably. Fixture set-up and availability
    /// switches go through it; they take their place in the writer's
    /// order like any other step.
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Selects the transaction barrier for an about-to-enter command.
    /// The returned event is staged: only the callback of the store may emit
    /// it, and the child must stop if that callback is never reached.
    #[cfg(feature = "kill-points")]
    pub fn transaction_barrier(&mut self, action: StoreAction) -> Option<StoreEvent> {
        let StoreAction::EnterWriter(id) = action else {
            return None;
        };
        let transit = self.transit.iter().find(|transit| transit.id == id)?;
        if !matches!(transit.work, Work::Persist(_)) {
            return None;
        }
        let (kind, operation, source) = describe(&transit.work);
        for point in [FaultPoint::CommitPrepared, FaultPoint::CommitLogged] {
            if self.pass(point, id, kind, operation, source).is_some() {
                return self.events.pop();
            }
        }
        None
    }

    /// Arms a fault. Faults are tried in arming order.
    pub fn arm(&mut self, spec: FaultSpec) -> Result<FaultId, FaultRefused> {
        if !spec.point.actions().contains(&spec.action) {
            return Err(FaultRefused::ActionNotAllowed);
        }
        if spec.occurrence == 0 {
            return Err(FaultRefused::ZeroOccurrence);
        }
        if self.faults.len() >= self.limits.faults {
            return Err(FaultRefused::TableFull);
        }
        let either = |left: Option<WorkKind>, right: Option<WorkKind>| {
            left.zip(right).is_none_or(|(left, right)| left == right)
        };
        // Two selections overlap when some passage satisfies both, and
        // they either name the same occurrence or count over different
        // sets: one names a kind or a source the other leaves open
        // (`contracts/README.md`, "One fault per item").
        let overlap = self.faults.iter().position(|armed| {
            let other = armed.spec;
            let compatible = other.point == spec.point
                && either(other.kind, spec.kind)
                && other
                    .source
                    .zip(spec.source)
                    .is_none_or(|(left, right)| left == right);
            let other_sets = other.kind.is_some() != spec.kind.is_some()
                || other.source.is_some() != spec.source.is_some();
            compatible && (other.occurrence == spec.occurrence || other_sets)
        });
        if let Some(index) = overlap {
            return Err(FaultRefused::Overlaps(FaultId(index)));
        }
        // A duplicate makes one more result than its command: that slot
        // is reserved now, and one is left for a command to reach it.
        if spec.action == FaultAction::DuplicateResult
            && self.owed().saturating_add(2) > self.limits.result_slots
        {
            return Err(FaultRefused::NoResultSlot);
        }
        self.faults.push(ArmedFault {
            spec,
            seen: 0,
            hits: 0,
        });
        Ok(FaultId(self.faults.len() - 1))
    }

    /// The results owed now: commands in transit plus results ready and
    /// not delivered, copies included. Never more than `result_slots`.
    #[must_use]
    pub fn results_owed(&self) -> usize {
        self.transit.len().saturating_add(self.ready.len())
    }

    /// How many times a fault was reached.
    #[must_use]
    pub fn hits(&self, fault: FaultId) -> u64 {
        self.faults.get(fault.0).map_or(0, |armed| armed.hits)
    }

    /// Takes the evidence recorded so far.
    pub fn take_events(&mut self) -> Vec<StoreEvent> {
        core::mem::take(&mut self.events)
    }

    /// Whether an event could not be kept. The run is then inconclusive.
    #[must_use]
    pub fn evidence_lost(&self) -> bool {
        self.evidence_lost
    }

    /// The barrier the adapter is stopped at, if any.
    #[must_use]
    pub fn halted_at(&self) -> Option<FaultPoint> {
        self.halt.as_ref().map(|halt| halt.point)
    }

    fn record(&mut self, event: StoreEvent) {
        if self.events.len() >= self.limits.events {
            self.evidence_lost = true;
        } else {
            self.events.push(event);
        }
    }

    /// Counts one passage at `point` and returns the action of the first
    /// fault reached there. A counter that cannot advance never reaches
    /// its occurrence again; nothing wraps.
    fn pass(
        &mut self,
        point: FaultPoint,
        id: WorkId,
        kind: WorkKind,
        operation: Option<OperationId>,
        source: Source,
    ) -> Option<FaultAction> {
        let mut reached = None;
        for index in 0..self.faults.len() {
            let armed = &mut self.faults[index];
            let spec = armed.spec;
            let matches = spec.point == point
                && spec.kind.is_none_or(|wanted| wanted == kind)
                && spec.source.is_none_or(|wanted| Some(wanted) == source);
            if !matches {
                continue;
            }
            let Some(seen) = armed.seen.checked_add(1) else {
                continue;
            };
            armed.seen = seen;
            if seen == spec.occurrence && reached.is_none() {
                armed.hits = armed.hits.saturating_add(1);
                reached = Some(spec.action);
                self.last_hit = Some(FaultId(index));
                self.record(StoreEvent::FaultHit {
                    fault: FaultId(index),
                    point,
                    action: spec.action,
                    occurrence: seen,
                    id,
                    operation,
                });
            }
        }
        reached
    }

    /// The result slots taken: results owed, and one for each armed
    /// duplicate that has not fired. A duplicate that fired puts its copy
    /// in the slot it reserved, so `result_slots` bounds what is owed.
    fn owed(&self) -> usize {
        let reserved = self
            .faults
            .iter()
            .filter(|armed| armed.spec.action == FaultAction::DuplicateResult && armed.hits == 0)
            .count();
        self.results_owed().saturating_add(reserved)
    }

    fn room(&self) -> Result<(), SubmitBlock> {
        if self.halt.is_some() {
            return Err(SubmitBlock::Closed);
        }
        if self.transit.len() >= self.limits.operations_in_flight {
            return Err(SubmitBlock::InFlightLimit);
        }
        if self.owed() >= self.limits.result_slots {
            return Err(SubmitBlock::QueueFull);
        }
        Ok(())
    }

    /// Takes the ticket of the next acceptance; nothing wraps, and an
    /// adapter whose counter ended accepts nothing more.
    fn ticket(&mut self) -> Result<u64, SubmitBlock> {
        let ticket = self.next_ticket;
        self.next_ticket = ticket.checked_add(1).ok_or(SubmitBlock::Closed)?;
        Ok(ticket)
    }

    fn accept(&mut self, id: WorkId, ticket: u64, work: Work) {
        let (kind, operation, source) = describe(&work);
        self.awaited.insert(id, (operation, ticket));
        let opening = match &work {
            Work::Open(command) => Some(*command),
            Work::Persist(_) | Work::Resolve(_) => None,
        };
        self.record(StoreEvent::CommandSubmitted {
            id,
            kind,
            operation,
            opening,
        });
        let held = (self.pass(FaultPoint::CommandTransit, id, kind, operation, source)
            == Some(FaultAction::HoldCommand))
        .then_some(self.last_hit)
        .flatten();
        self.transit.push_back(Transit {
            id,
            ticket,
            work,
            held,
            fence_passed: false,
        });
    }

    /// The opening of this start-up: for the data set behind the
    /// adapter, which start-up verified by reading its ledger, and with
    /// the nonce this start-up drew.
    pub fn begin_opening(&self, startup: StartupNonce) -> Result<EpochOpening, ReadError> {
        Ok(EpochOpening::new(
            self.store.ledger()?.incarnation(),
            startup,
        ))
    }

    /// Submits the opening of an epoch. It travels like a command: in
    /// transit, through the writer, then as a ready result, which
    /// carries the whole command back.
    pub fn submit_opening(&mut self, command: OpenEpoch) -> Result<(), SubmitBlock> {
        self.room()?;
        let id = WorkId::Opening(command.attempt);
        if self.awaited.contains_key(&id) {
            return Err(SubmitBlock::Closed);
        }
        let ticket = self.ticket()?;
        self.accept(id, ticket, Work::Open(command));
        Ok(())
    }

    /// The actions the scheduler may choose now, in a fixed order:
    /// commands in transit in their order of acceptance, then results in
    /// their order of readiness. Empty while a barrier holds.
    #[must_use]
    pub fn eligible(&self) -> Vec<StoreAction> {
        if self.halt.is_some() {
            return Vec::new();
        }
        let mut actions = Vec::new();
        for transit in &self.transit {
            actions.push(if transit.held.is_some() {
                StoreAction::ReleaseCommand(transit.id)
            } else {
                StoreAction::EnterWriter(transit.id)
            });
        }
        let mut seen = Vec::new();
        for ready in &self.ready {
            // Of two copies of one result only the first is eligible.
            if seen.contains(&ready.id) {
                continue;
            }
            seen.push(ready.id);
            actions.push(if ready.delayed.is_some() {
                StoreAction::ReleaseResult(ready.id)
            } else {
                StoreAction::DeliverResult(ready.id)
            });
        }
        actions
    }

    /// Performs one eligible action.
    pub fn perform(&mut self, action: StoreAction) -> Result<Performed, ActionRefused> {
        if self.halt.is_some() {
            return Err(ActionRefused::Halted);
        }
        if !self.eligible().contains(&action) {
            return Err(ActionRefused::NotEligible);
        }
        match action {
            StoreAction::ReleaseCommand(id) => {
                let mut released = Vec::new();
                for transit in &mut self.transit {
                    if transit.id == id
                        && let Some(fault) = transit.held.take()
                    {
                        released.push(fault);
                    }
                }
                for fault in released {
                    self.record(StoreEvent::HeldItemReleased { fault });
                }
                Ok(Performed::Released)
            }
            StoreAction::ReleaseResult(id) => {
                let released = self
                    .ready
                    .iter_mut()
                    .find(|ready| ready.id == id)
                    .and_then(|ready| ready.delayed.take());
                if let Some(fault) = released {
                    self.record(StoreEvent::HeldItemReleased { fault });
                }
                Ok(Performed::Released)
            }
            StoreAction::EnterWriter(id) => {
                let index = self
                    .transit
                    .iter()
                    .position(|transit| transit.id == id)
                    .ok_or(ActionRefused::NotEligible)?;
                if let Some((apply, members)) = self.group_around(index) {
                    return self.run_group(apply, members);
                }
                let transit = self
                    .transit
                    .remove(index)
                    .ok_or(ActionRefused::NotEligible)?;
                self.run(transit)
            }
            StoreAction::DeliverResult(id) => {
                let index = self
                    .ready
                    .iter()
                    .position(|ready| ready.id == id)
                    .ok_or(ActionRefused::NotEligible)?;
                let ready = self.ready.remove(index).ok_or(ActionRefused::NotEligible)?;
                let origin = Origin {
                    id: ready.id,
                    ticket: ready.ticket,
                    kind: ready.kind,
                    source: ready.source,
                };
                Ok(self.deliver(ready.id, ready.answer, Some(origin)))
            }
        }
    }

    /// The group the command at `index` of the transit enters the writer
    /// with, when the adapter commits in groups and that command is a
    /// `Persist` no fault holds: the consecutive commands of that kind
    /// around it, in their order of acceptance, at most the bound, the
    /// command itself among them.
    fn group_around(&self, index: usize) -> Option<(ApplyGroup<S>, core::ops::Range<usize>)> {
        let (apply, max) = self.group?;
        let member = |index: usize| {
            self.transit.get(index).is_some_and(|transit| {
                transit.held.is_none() && matches!(transit.work, Work::Persist(_))
            })
        };
        if !member(index) {
            return None;
        }
        let mut start = index;
        while start > 0 && member(start - 1) {
            start -= 1;
        }
        let mut end = index + 1;
        while member(end) {
            end += 1;
        }
        // A run longer than the bound is cut to hold the chosen command.
        if end - start > max {
            start = start.max((index + 1).saturating_sub(max));
            end = start + max;
        }
        Some((apply, start..end))
    }

    /// Runs the commands of `members` in the writer as one group: one
    /// call of the store, then the evidence of each member, every commit
    /// before any result.
    fn run_group(
        &mut self,
        apply: ApplyGroup<S>,
        members: core::ops::Range<usize>,
    ) -> Result<Performed, ActionRefused> {
        let commands: Vec<&Command> = self
            .transit
            .range(members.clone())
            .filter_map(|transit| match &transit.work {
                Work::Persist(command) => Some(command),
                Work::Resolve(_) | Work::Open(_) => None,
            })
            .collect();
        if commands.len() != members.len() {
            return Err(ActionRefused::NotEligible);
        }
        let applied = apply(&mut self.store, &commands);
        // A store that answers another number of members than it was
        // given broke `ApplyGroup`: nothing can be attributed.
        if applied.len() != commands.len() {
            return Err(ActionRefused::Read(ReadError::InvalidData));
        }
        self.grouped.count(commands.len());
        let entered: Vec<Transit> = self.transit.drain(members).collect();
        let mut produced = VecDeque::with_capacity(entered.len());
        for (transit, applied) in entered.iter().zip(applied) {
            let (kind, operation, source) = describe(&transit.work);
            let Some(named) = operation else {
                continue;
            };
            if applied.committed_now() {
                self.record(StoreEvent::CommitStable {
                    id: transit.id,
                    operation,
                    opened: None,
                });
            }
            produced.push_back(Produced {
                origin: Origin {
                    id: transit.id,
                    ticket: transit.ticket,
                    kind,
                    source,
                },
                answer: Answer::Operation {
                    operation: named,
                    reply: applied.reply(),
                },
                applied: applied.wrote(),
            });
        }
        Ok(self.finish(produced))
    }

    /// Makes the results of the writer ready, in order. Each one that
    /// wrote passes the point after its commit first, once; a barrier
    /// there stops the adapter with that result and those after it left
    /// to do.
    fn finish(&mut self, mut produced: VecDeque<Produced>) -> Performed {
        while let Some(mut next) = produced.pop_front() {
            if next.applied {
                next.applied = false;
                let Origin {
                    id, kind, source, ..
                } = next.origin;
                if self.pass(
                    FaultPoint::CommitApplied,
                    id,
                    kind,
                    operation_of(next.answer),
                    source,
                ) == Some(FaultAction::Barrier)
                {
                    produced.push_front(next);
                    self.halt = Some(Halt {
                        point: FaultPoint::CommitApplied,
                        pending: produced,
                    });
                    return Performed::Halted(FaultPoint::CommitApplied);
                }
            }
            self.make_ready(next.origin, next.answer);
        }
        Performed::Executed
    }

    /// Runs one command in the writer and makes its result ready.
    fn run(&mut self, mut transit: Transit) -> Result<Performed, ActionRefused> {
        let id = transit.id;
        let (kind, operation, source) = describe(&transit.work);
        // A resolution that reads an absence reaches the fence point
        // before its fence is written, once. A held fence that enters
        // the writer again reads again and fences only an operation
        // still absent; it is the same item, so that passage is not
        // counted again and takes no occurrence of another fault.
        let mut refuse_fence = false;
        if let Work::Resolve(resolved) = &transit.work
            && !transit.fence_passed
            && self
                .store
                .established(*resolved)
                .map_err(ActionRefused::Read)?
                .is_none()
        {
            transit.fence_passed = true;
            match self.pass(FaultPoint::FenceTransit, id, kind, operation, source) {
                Some(FaultAction::HoldCommand) => {
                    transit.held = self.last_hit;
                    self.transit.push_back(transit);
                    return Ok(Performed::Held(FaultPoint::FenceTransit));
                }
                Some(FaultAction::RefuseFence) => refuse_fence = true,
                _ => {}
            }
        }
        let origin = Origin {
            id,
            ticket: transit.ticket,
            kind,
            source,
        };
        // What this run made durable: the effect of the work (recorded
        // as `CommitStable`), or a rejection receipt or a fence. Each is
        // a committed transaction with no result yet.
        let mut opened = None;
        let (answer, committed_now, wrote) = match &transit.work {
            Work::Persist(command) => {
                let applied = self.store.apply(command);
                let operation = command.recipe.operation();
                (
                    Answer::Operation {
                        operation,
                        reply: applied.reply(),
                    },
                    applied.committed_now(),
                    applied.wrote(),
                )
            }
            Work::Resolve(operation) => {
                let resolved = if refuse_fence {
                    self.record(StoreEvent::FenceRefused {
                        id,
                        operation: *operation,
                    });
                    Resolved {
                        outcome: StoreOutcome::PendingOrUnknown,
                        fenced_now: false,
                    }
                } else {
                    self.store.resolve_and_fence(*operation)
                };
                if resolved.fenced_now {
                    self.record(StoreEvent::FenceStable {
                        id,
                        operation: *operation,
                    });
                }
                (
                    Answer::Operation {
                        operation: *operation,
                        reply: StoreReply::Outcome(resolved.outcome),
                    },
                    false,
                    resolved.fenced_now,
                )
            }
            Work::Open(command) => {
                // A commit happened now when this run wrote the ledger.
                // The outcome does not say so: the command that opened
                // the last epoch is answered `Committed` again and
                // writes nothing.
                let before = self.store.ledger().map_err(ActionRefused::Read)?;
                let outcome = self
                    .store
                    .open_epoch(command)
                    .map_err(ActionRefused::Read)?;
                let after = self.store.ledger().map_err(ActionRefused::Read)?;
                let wrote = after != before;
                if wrote {
                    opened = Some(EpochOpened {
                        incarnation: after.incarnation(),
                        epoch: after.last_opened(),
                    });
                }
                (
                    Answer::Opening {
                        command: *command,
                        outcome,
                    },
                    wrote,
                    wrote,
                )
            }
        };
        if committed_now {
            self.record(StoreEvent::CommitStable {
                id,
                operation,
                opened,
            });
        }
        Ok(self.finish(VecDeque::from([Produced {
            origin,
            answer,
            applied: wrote,
        }])))
    }

    fn make_ready(&mut self, origin: Origin, answer: Answer) {
        let Origin {
            id,
            ticket,
            kind,
            source,
        } = origin;
        self.record(StoreEvent::ResultReady { id, answer });
        let operation = operation_of(answer);
        let ready = |delayed| Ready {
            id,
            ticket,
            kind,
            source,
            answer,
            delayed,
        };
        match self.pass(FaultPoint::ResultReady, id, kind, operation, source) {
            Some(FaultAction::DropResult) => {
                // The result is gone: nothing will ever answer this work.
                self.awaited.remove(&id);
            }
            Some(FaultAction::DelayResult) => self.ready.push_back(ready(self.last_hit)),
            Some(FaultAction::DuplicateResult) => {
                self.ready.push_back(ready(None));
                self.ready.push_back(ready(None));
            }
            Some(FaultAction::HoldCommand | FaultAction::Barrier | FaultAction::RefuseFence)
            | None => {
                self.ready.push_back(ready(None));
            }
        }
    }

    /// The dispatcher: hands a result over when it answers work in
    /// flight, for the operation that work named. Otherwise refuses it
    /// and records the refusal. `origin` is known for a result of this
    /// adapter's own pipeline; such a result also answers only the
    /// acceptance it was produced for.
    fn deliver(&mut self, id: WorkId, answer: Answer, origin: Option<Origin>) -> Performed {
        let operation = operation_of(answer);
        let delivery = match (id, answer) {
            (WorkId::Effect(effect), Answer::Operation { operation, reply }) => {
                Some(Delivery::Store(Input::StoreResult {
                    effect,
                    operation,
                    reply,
                }))
            }
            // An opening is identified by the attempt of the command its
            // answer carries: the adapter builds both from one command.
            (WorkId::Opening(_), Answer::Opening { command, outcome }) => {
                Some(Delivery::Opening(OpeningReply { command, outcome }))
            }
            (WorkId::Effect(_), Answer::Opening { .. })
            | (WorkId::Opening(_), Answer::Operation { .. }) => None,
        };
        let reason = match self.awaited.get(&id) {
            Some((awaited, _)) if *awaited != operation => Some(Uncorrelated::OperationMismatch),
            Some((_, ticket)) if origin.is_none_or(|origin| origin.ticket == *ticket) => None,
            _ => Some(Uncorrelated::NoWorkInFlight),
        };
        let (Some(delivery), None) = (delivery, reason) else {
            self.record(StoreEvent::UncorrelatedResult {
                id,
                operation,
                reason: reason.unwrap_or(Uncorrelated::OperationMismatch),
            });
            return Performed::Uncorrelated;
        };
        self.awaited.remove(&id);
        self.record(StoreEvent::ResultDelivered {
            id,
            answer,
            produced: origin.is_some(),
        });
        let barrier = origin.is_some_and(|origin| {
            self.pass(
                FaultPoint::ResultConsume,
                id,
                origin.kind,
                operation,
                origin.source,
            ) == Some(FaultAction::Barrier)
        });
        if barrier {
            self.halt = Some(Halt {
                point: FaultPoint::ResultConsume,
                pending: VecDeque::new(),
            });
        }
        Performed::Delivered { delivery, barrier }
    }

    /// Presents a result that did not come out of this adapter's own
    /// pipeline. It goes through the same dispatcher: it is handed over
    /// only when it answers work in flight (ADR 0003). An identity the
    /// bench remembered answers nothing and is refused here. Nothing is
    /// handed to the core while a barrier holds.
    pub fn present_result(
        &mut self,
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
    ) -> Result<Performed, ActionRefused> {
        if self.halt.is_some() {
            return Err(ActionRefused::Halted);
        }
        Ok(self.deliver(
            WorkId::Effect(effect),
            Answer::Operation { operation, reply },
            None,
        ))
    }

    /// Reads one page of the recovery inventory through the adapter,
    /// which is the only builder of recovery facts (ADR 0003).
    pub fn recover(
        &mut self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        let run_epoch = self
            .store
            .ledger()
            .map_err(RecoveryRefused::Read)?
            .last_opened();
        let page = self.store.recover(cursor, limit)?;
        let number = match cursor {
            None => 0,
            Some(_) => self.recovery_page,
        };
        self.recovery_page = number.saturating_add(1);
        self.record(StoreEvent::RecoveryPageRead {
            run_epoch,
            page: number,
            last: page.next.is_none(),
            facts: page.facts.as_slice().to_vec(),
        });
        Ok(page)
    }

    /// Leaves a barrier and goes on from the point it stopped at. The
    /// results left to do there are made ready in order; one of them may
    /// reach a barrier of its own, and the adapter is then stopped again.
    pub fn resume(&mut self) -> Option<FaultPoint> {
        let halt = self.halt.take()?;
        let _ = self.finish(halt.pending);
        Some(halt.point)
    }

    /// Crashes the process around the store. Commands in transit, ready
    /// results, correlations, armed faults and the barrier are lost; the
    /// store and the evidence already recorded remain.
    #[must_use]
    pub fn crash(self) -> Crashed<S> {
        Crashed {
            store: self.store,
            events: self.events,
            evidence_lost: self.evidence_lost,
        }
    }
}

impl<S: DurableStore> EffectSink for SimStore<S> {
    /// Takes `Persist` and `ResolveAndFence`. Any other effect belongs
    /// to another adapter and comes back untouched, as from a closed
    /// sink; so does an effect whose identity is already in flight.
    fn offer<'o>(
        &mut self,
        offer: mqttiumd_contract::effects::EffectOffer<'o>,
    ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: mqttiumd_contract::effects::OwnedEffect| -> mqttiumd_contract::effects::SubmitResult {
        let store_effect = matches!(
            effect.effect(),
            Effect::Persist { .. } | Effect::ResolveAndFence { .. }
        );
        let id = WorkId::Effect(effect.id());
        if !store_effect || self.awaited.contains_key(&id) {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::Closed,
            };
        }
        if let Err(reason) = self.room() {
            return SubmitResult::NotSubmitted { effect, reason };
        }
        // The ticket is taken before anything is taken apart: an effect
        // that cannot be accepted comes back whole.
        let ticket = match self.ticket() {
            Ok(ticket) => ticket,
            Err(reason) => return SubmitResult::NotSubmitted { effect, reason },
        };
        let (effect_id, body) = effect.into_parts();
        let work = match body {
            Effect::Persist { command } => Work::Persist(command),
            Effect::ResolveAndFence { operation } => Work::Resolve(operation),
            // Excluded by `store_effect` above; nothing was accepted.
            other => {
                return SubmitResult::NotSubmitted {
                    effect: OwnedEffect::new(effect_id, other),
                    reason: SubmitBlock::Closed,
                };
            }
        };
        self.accept(id, ticket, work);
        SubmitResult::Accepted
    })
    }
}
