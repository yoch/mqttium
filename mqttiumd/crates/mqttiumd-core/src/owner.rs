//! The state of one logical owner and its transitions.
//!
//! Every input goes through the two functions of ADR 0006. `plan` reads
//! the state and computes everything the transition needs: the identities
//! it draws, the change of state, the effects, and nothing else. It
//! mutates nothing. `apply` consumes the plan: it checks the owner and the
//! revision the plan was computed against, then mutates and publishes
//! without a refusal left to meet.
//!
//! [`Owner::step`] orders the acquisitions so that a refusal restores
//! everything. Whatever can be checked without taking it is checked while
//! planning: the work limit, the identity counters, the tables, the
//! credits of the account. The one acquisition a plan cannot check is the
//! reservation of effect slots, and the step makes it last, in one call
//! for all the slots of the plan. When the box refuses, nothing was taken
//! and the input goes back as it came.
//!
//! An owner is built from its effect box, which it takes and keeps: a box
//! exists once, and the creation authority creates no second box for an
//! identity that is active (ADR 0009), so no path builds two owners of one
//! identity. The box is replaced through the owner, [`Owner::renew_box`],
//! and no counter or state of the owner starts again.

use alloc::collections::{BTreeMap, BTreeSet};
use core::num::{NonZeroU32, NonZeroUsize};

use crate::command::{CommandEvent, CommandPhase, OutcomeClass, Verdict};
use crate::contract::capacity::{
    AllocationFailed, BoundedQueue, BoundedVec, CapacityNeed, ExchangeSlots, PayloadBytes,
    ReceiptSlots, References, Resource, WakeCondition, WorkUnits,
};
use crate::contract::command::{
    AdmitPublication, AnnotatedPublication, ClaimedPublication, Command, Costs, DeliveryCause,
    ExpiringAdmission, ExpiringPublication, FrozenRecipe, InlineClaim, MultiClaimedPublication,
    PayloadRef, Recipe, RecipeError, ReleaseInbound, Source, TargetVec, WithClaims,
};
use crate::contract::effects::{
    CloseReason, CreateRefused, DispatchReport, Effect, EffectReservation, EffectSink, FactRank,
    FrameProgress, Input, Outbox, OwnedEffect, OwnerAuthority, RecoveredFact, RecoveryOrder,
    ReplaceRefusal, RetireRefusal,
};
use crate::contract::flat_map::{FlatMap, ScopedSeqMap, SegmentedMap, SegmentedSet, SeqMap};
use crate::contract::ids::{
    AccountId, ConnectionGeneration, ConnectionKey, ContinuationId, DeadlineToken, DeliveryId,
    EffectId, EffectSeq, ExchangeGeneration, ExchangeId, Exhausted, InboundPacketId,
    LeaseGeneration, LeaseKey, LogicalDuration, LogicalOwnerId, OperationId, OperationSeq,
    OutboundPacketId, PayloadId, PayloadSeq, PublicationId, PublicationSeq, RequestId, RequestSeq,
    Revision, RunEpoch, SessionId, StoreIncarnation,
};
use crate::contract::live::{LiveFrame, Qos0Frame};
use crate::contract::outcome::{
    CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use crate::contract::packet::{
    AckReason, InboundPacket, OutboundFrame, PubackReason, Qos, SharedBytes,
};
use crate::contract::retained::{RetainMask, RetainedPublication};
use crate::contract::step::{CoreFault, Exhaustion, Progress, StepOutcome, TurnGrant};
use crate::contract::wide::{MIN_WIDE_TARGETS, WideAdmit, WideMessage};
use crate::credits::{Credits, ReleaseOutcome};
use crate::filter_hash::FilterKey;
use crate::leases::{LeaseRefused, LeaseTable};

use crate::contract::message_digest::MessageDigest;
use crate::contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use crate::slab::{BoundedSlab, SmallIndexSet, UnorderedIndexSet};

mod broker_topics;
mod changes;
mod connections;
mod deliveries;
mod filter_tree;
mod pubsub;
mod qos0_queue;
mod queue_bound;
mod receipts;
mod receivers;
mod recovery_index;
mod replays;
mod routing;
mod sessions;
mod shard;
mod will;
pub use broker_topics::Population;
pub use changes::{ChangesInFlight, MAX_CHANGES_TOGETHER};
pub use deliveries::{Holder, OUTGOING_PI_BITMAP_BITS, Room, outgoing_pi_candidate_limit};
pub use pubsub::{
    Freed, LiveMessage, MAX_OUTGOING_WINDOW, QOS0_CONSUMED_WINDOW, QOS0_WINDOW, RECEIVER_BYTES,
};
pub use receivers::{WidePlace, WideSender};
pub use sessions::{
    LIFECYCLE_OPEN_RESERVE, LifecycleBarrier, LifecycleProfile, LifecycleRoom,
    MAX_CONCURRENT_SESSION_OPENS, PROMPT_OPEN_RESOLUTIONS, PersistRoom, ReplyRoom, ResolutionRoom,
    SessionStatus,
};
pub use shard::{
    DelegatedClaim, DelegatedInlineBatch, DelegatedQos0Batch, DelegatedQos0Target,
    InlineClaimOracle, Reader, RecoveredClaims, ShardAckProgress, ShardLimits, ShardStepOutcome,
};
pub use will::{WillDeferredReason, WillStatus};

/// The largest reservation of effect slots one transition makes. The
/// constructor of an owner refuses a box that is smaller (ADR 0006,
/// amendment).
pub const MAX_TRANSITION_SLOTS: usize = 2;
/// The opt-in lifecycle path may reserve close + persist + deadline together.
/// Historical S0 construction keeps its two-slot minimum; an insufficient
/// lifecycle box receives the existing permanent reservation refusal.
const MAX_TRANSITION_EFFECTS: usize = 3;

/// The work a turn grants an ordinary input of an owner that holds `sessions`
/// and `routes` at most, for messages to `receivers` at most: the most any input
/// is charged there, a recovery page and a sweep of expired messages aside,
/// which are granted without bound. An input charged more would be refused for
/// ever, since no turn grants more.
/// The most is charged to the page of a Will: itself, the pub/sub tables,
/// the sessions, the selection of its receivers and the page's own work
/// (`Owner::cost`). A PUBLISH that closes its connection adds less to the
/// same selection. What an input carries is charged whatever the bounds of
/// the owner: 1,024 receivers, in every grant, cover it.
#[must_use]
pub const fn turn_work(sessions: u32, routes: u32, receivers: u32) -> WorkUnits {
    WorkUnits::new(
        1 + (16 + 32)
            + 32
            + routing::max_selection_work(sessions, routes, receivers)
            + will::PAGE_WORK,
    )
}

/// The latest resolutions of one operation the owner retains.
pub const RECENT_RESOLUTIONS: usize = 2;

/// The latest landmark resolutions of one operation the owner retains: those
/// whose rank among the resolutions of the operation is a power of two.
pub const LANDMARK_RESOLUTIONS: usize = 4;

/// The bits of an exchange generation that count the exchanges of one run
/// epoch. The bits above them hold the epoch: see [`Counters`].
const GENERATION_BITS: u32 = 32;

/// The bounds of an owner. They are fixed at construction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct OwnerConfig {
    /// Persistent sessions the owner can hold.
    pub max_sessions: NonZeroU32,
    /// Route targets the owner can hold.
    pub max_routes: NonZeroU32,
    /// Inbound admissions/exchanges and outstanding QoS 1 acknowledgements
    /// the owner can hold at a time, across both QoS levels. The queue of
    /// volatile QoS 0 deliveries has this same bound independently.
    pub max_exchanges: NonZeroU32,
    /// Outgoing QoS 1 and 2 deliveries the owner can hold at a time. It
    /// is also the most a recovery reads, those queued for absent sessions
    /// included, of which it holds the claimed ones: an owner that recovers
    /// a store has room for every reference the store admits.
    pub max_deliveries: NonZeroU32,
    /// Inbound QoS 2 exchanges one session can hold at a time, across its
    /// connections: the exchanges a client can keep open, between PUBREC
    /// and its PUBREL. A QoS 2 publication that would be one more waits
    /// while the owner itself is admitting or releasing one of them, and
    /// closes its connection when every one of them awaits a PUBREL of the
    /// client (record 0061). A table of `max_sessions` times this bound
    /// cannot be filled by exchanges only clients can end.
    pub session_qos2_exchanges: NonZeroU32,
    /// The account charged for the exchanges this owner holds.
    pub account: AccountId,
    /// What the publications that this owner is admitting may count: each its
    /// payload, its topic and its properties, until the store has answered.
    /// The exchange then holds its place and no byte. What a command costs in
    /// the store is its payload (`Costs::payload_bytes`).
    pub payload_bytes: PayloadBytes,
    /// What the messages on their way to the receivers may count: those
    /// published at QoS 0, each its payload once and a part for each of its
    /// receivers (`LiveMessage::bytes`), and, apart, those loaded from the
    /// store, what the packet of each carries (`carried_bytes`).
    pub outgoing_bytes: u64,
    /// The delay after which an unanswered operation is resolved (ADR
    /// 0001). The timer adapter counts it from its acceptance of the
    /// deadline.
    pub resolution_delay: LogicalDuration,
    /// Operations that ended which the owner retains, the latest ones, so
    /// that a late result contradicting one of them is a fault. A result
    /// for an operation that ended before them is no longer seen: it is
    /// absorbed.
    pub retained_operations: NonZeroU32,
    /// Connections the owner ordered closed, or saw fail, which it
    /// retains, the latest ones: what such a connection still carries is
    /// absorbed and cannot resume a session. A connection closed before
    /// them is no longer known as closed.
    pub remembered_connections: NonZeroU32,
    /// What places the topic filters in the route index: drawn for each run
    /// of a broker, so that no client knows it.
    pub filter_key: FilterKey,
}

/// Why an owner was not constructed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OwnerRefusal {
    /// The box cannot hold the largest reservation of a transition.
    BoxTooSmall { capacity: usize, needed: usize },
    /// The places of `bound`, a field of the configuration, could not be
    /// reserved: `bytes` for `places` rows of one of its tables.
    AllocationFailed {
        bound: &'static str,
        places: u32,
        bytes: u64,
    },
    /// More claims came to a shard than its table of deliveries holds.
    TooManyClaims,
}

/// An owner that was not constructed, and the box it was given back.
#[derive(Debug)]
pub struct OwnerRefused {
    pub outbox: Outbox,
    pub reason: OwnerRefusal,
}

/// Why a box was not renewed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RenewRefused {
    /// The authority is not the one of the owner's run epoch. Nothing
    /// changed.
    ForeignAuthority,
    /// The new box could not hold the largest reservation of a transition.
    /// Nothing changed.
    BoxTooSmall { capacity: usize, needed: usize },
    /// The box could not be retired; the owner keeps it. Nothing changed.
    Retire(RetireRefusal),
    /// The new box could not be created. The owner keeps its box and the
    /// authority is unchanged: the identity stays taken (review R2).
    Create(CreateRefused),
}

/// The state of an inbound QoS 2 exchange the owner holds. A Packet
/// Identifier with no exchange is `Absent` in the registry.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExchangePhase {
    /// The admission was submitted; its commit is not known.
    AdmissionPending,
    /// The admission is known committed; PUBREL is awaited.
    AwaitPubrel,
    /// The PUBREL was received and its durable termination waits to be
    /// submitted.
    ReleaseRequested,
    /// The durable termination was submitted; its commit is not known.
    ReleasePending,
    /// The result of the admission is known and its answer waits for the
    /// answers of the publications the connection sent before it (record
    /// 0050).
    AnswerHeld,
}

/// The stored state of an inbound exchange, field for field
/// ([`Owner::raw_exchange`]). Data only, for an external checker.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RawExchangeState {
    AdmissionPending {
        operation: OperationId,
        phase: CommandPhase,
        deadline: Option<DeadlineToken>,
    },
    AwaitPubrel,
    /// The PUBREL was received; its termination is not yet submitted.
    ReleaseRequested,
    ReleasePending {
        operation: OperationId,
        phase: CommandPhase,
        deadline: Option<DeadlineToken>,
    },
    ReleaseRetry {
        refused: OperationId,
    },
    AckPending,
    /// `refusal`: the held answer is a PUBREC that refuses the publication.
    AnswerHeld {
        resent: bool,
        refusal: bool,
    },
}

/// An inbound exchange as the owner stores it ([`Owner::raw_exchange`]).
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RawExchange {
    pub exchange: ExchangeId,
    pub state: RawExchangeState,
    /// The consumed admission the exchange keeps, if any.
    pub admission: Option<OperationId>,
}

/// The next value of each identity the owner issues, or `None` once the
/// last one was drawn. They belong to the owner, not to its box.
///
/// An exchange generation must differ from every generation the session
/// ever used, in this run epoch and before it, and no durable fact says
/// how far an earlier epoch went once its exchanges are terminated. The
/// generation therefore carries the epoch above `GENERATION_BITS` and a
/// count of the exchanges of this epoch below. An epoch that does not
/// fit starts with the counter exhausted.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Counters {
    operation: Option<OperationSeq>,
    request: Option<RequestSeq>,
    publication: Option<PublicationSeq>,
    payload: Option<PayloadSeq>,
    effect: Option<EffectSeq>,
    deadline: Option<DeadlineToken>,
    generation: Option<ExchangeGeneration>,
    continuation: Option<crate::contract::ids::ContinuationId>,
}

impl Counters {
    fn new(epoch: RunEpoch) -> Self {
        let generation = (epoch.get() >> (u64::BITS - GENERATION_BITS) == 0)
            .then(|| ExchangeGeneration::new((epoch.get() << GENERATION_BITS) | 1));
        Self {
            operation: Some(OperationSeq::new(1)),
            request: Some(RequestSeq::new(1)),
            publication: Some(PublicationSeq::new(1)),
            payload: Some(PayloadSeq::new(1)),
            effect: Some(EffectSeq::new(1)),
            deadline: Some(DeadlineToken::new(1)),
            generation,
            continuation: Some(crate::contract::ids::ContinuationId::new(1)),
        }
    }
}

/// The generation after `current` within its run epoch.
fn next_generation(current: ExchangeGeneration) -> Result<ExchangeGeneration, Exhausted> {
    let next = current.checked_next()?;
    if next.get() >> GENERATION_BITS == current.get() >> GENERATION_BITS {
        Ok(next)
    } else {
        Err(Exhausted)
    }
}

/// The run epoch a generation was issued in.
fn generation_epoch(generation: ExchangeGeneration) -> u64 {
    generation.get() >> GENERATION_BITS
}

/// Draws the next value of a counter of the plan.
fn draw<T: Copy>(counter: &mut Option<T>, next: fn(T) -> Result<T, Exhausted>) -> Result<T, Stop> {
    let value = counter.ok_or(Stop::Exhausted(Exhaustion::IdentityCounter))?;
    *counter = next(value).ok();
    Ok(value)
}

/// Whether `value` was issued by a counter whose next value is `next`.
fn issued<T: PartialOrd>(value: T, next: Option<T>) -> bool {
    next.is_none_or(|next| value < next)
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Session {
    id: SessionId,
    client_id: SharedBytes,
    revision: Revision,
    /// The connection that is current for the session, if one is.
    connection: Option<ConnectionGeneration>,
    expiry: crate::contract::session::SessionExpiry,
    opened_by: Option<OperationId>,
    detached: Option<alloc::boxed::Box<crate::contract::session::SessionDetachment>>,
    /// Product closure authority carries an explicit Will disposition.
    will_managed: bool,
    /// It was opened with a Will, and has not ended since.
    will_armed: bool,
    /// The exchanges of this session whose PUBACK awaits its write on
    /// `connection`, the connection bound to it, in slot order: those its
    /// close ends besides the ones `Owner::slots_by_closing` lists under
    /// it. Entered and left where the exchange enters and leaves
    /// `AckPending` (`Owner::index_closing`), and moved to or from that
    /// index when the binding changes.
    acks: SmallIndexSet,
    /// The user the session belongs to; None is the shared anonymous
    /// principal. Compared before a takeover of the session.
    owner: Option<SharedBytes>,
    /// The session's durable QoS 1/2 obligations, committed and reserved
    /// (the per-session queue bound, kept only while one is set, or
    /// reported by a shard's owner).
    queued_messages: u32,
}

/// Where an exchange is listed for the close that ends it
/// (`Owner::closing_place`).
#[derive(Clone, Copy)]
enum ClosingPlace {
    /// Under the generation, in `Owner::slots_by_closing`.
    Listed(ConnectionGeneration),
    /// In the `acks` of the session at this row of the table.
    Session(usize),
}

impl Session {
    fn detached(&self) -> Option<crate::contract::session::SessionDetachment> {
        self.detached.as_deref().copied()
    }
    /// Whether an open ends this session and starts another in its place: it
    /// asks for it, or the session ends with its connection, or its time is
    /// over at `now`.
    fn is_replaced(&self, clean_start: bool, now: Option<u64>) -> bool {
        let over = |deadline| now.is_some_and(|now| now >= deadline);
        clean_start
            || self.expiry == crate::contract::session::SessionExpiry::OnDisconnect
            || (self.detached().and_then(|d| d.deadline)).is_some_and(over)
    }
    /// The guard, the owner, and whether a connection is bound.
    fn ownership(
        &self,
    ) -> (
        crate::contract::session::SessionGuard,
        Option<&SharedBytes>,
        bool,
    ) {
        (
            crate::contract::session::SessionGuard {
                session: self.id,
                opened_by: self.opened_by,
            },
            self.owner.as_ref(),
            self.connection.is_some(),
        )
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Route {
    topic: SharedBytes,
    target: SessionId,
    target_revision: Revision,
    max_qos: Qos,
    options: crate::contract::pubsub::SubscriptionOptions,
    /// The target may read every topic the filter matches: no read check
    /// per message (true under a policy that allows everything).
    fully_covered: bool,
}

/// The effects whose results the owner applies to one operation (ADR 0001,
/// audit F3). The invariants, for the correspondence with model M1:
///
/// - I1, bound. An operation in flight, and a terminated operation the
///   owner retains, keep at most `1 + RECENT_RESOLUTIONS +
///   LANDMARK_RESOLUTIONS` effect identifiers: the `Persist` that proposed
///   it, its `RECENT_RESOLUTIONS` latest resolutions, and its
///   `LANDMARK_RESOLUTIONS` latest landmarks, the resolutions whose rank
///   among those of the operation is a power of two.
/// - I2, nothing forged. A result is applied to an operation only when its
///   `EffectId` is of the owner and of its run epoch, was issued, and is
///   one the operation retains. Another effect (a frame, a deadline, a
///   resolution of another operation, a resolution no longer retained) is
///   absorbed and changes nothing; an effect of another epoch, or never
///   issued, is a fault.
/// - I3, progress. One resolution is emitted at each deadline of an
///   unresolved operation, whatever is retained. If the answer of each
///   resolution arrives at most `k` resolutions later, `k` finite and
///   unknown, in any order, and finitely many answers are lost, the first
///   landmark `p >= k` whose answer is not lost is still retained when it
///   arrives: it arrives by rank `p + k <= 2p`, and a landmark is retained
///   up to rank `p * 2^LANDMARK_RESOLUTIONS`. The bound `k` is uniform: it
///   holds for every resolution of the operation, and it is measured in
///   newer resolutions, not in time. Delays that are each finite but have
///   no common bound are outside I3, and the exchange may then stay
///   unresolved.
/// - I4, monotonic knowledge. A repeated result changes nothing. A result
///   that contradicts what the operation established is a fault while the
///   operation is retained; beyond the retained terminated operations it
///   is absorbed (`OwnerConfig::retained_operations`).
/// - I5, consumed. A terminated operation never goes through the
///   application path again; its late results only meet the check of I4.
///
/// Prefix-stripped answer set: all retained effects for an
/// operation belong to one `(epoch, owner)` scope, so only 8-byte `EffectSeq`
/// values plus a presence bitmask are stored inline (88 B vs 280 B).
#[derive(Clone, PartialEq, Eq, Debug)]
struct Resolutions {
    recent: [EffectSeq; RECENT_RESOLUTIONS],
    landmarks: [EffectSeq; LANDMARK_RESOLUTIONS],
    /// Resolutions emitted for the operation so far.
    emitted: u64,
    /// Bit `0..RECENT_RESOLUTIONS` = populated `recent`, next bits = `landmarks`.
    present: u8,
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Answers {
    persist: EffectId,
    resolutions: Option<alloc::boxed::Box<Resolutions>>,
}

impl Answers {
    fn new(persist: EffectId) -> Self {
        Self {
            persist,
            resolutions: None,
        }
    }

    fn names(&self, effect: EffectId) -> bool {
        if effect.epoch != self.persist.epoch || effect.owner != self.persist.owner {
            return false;
        }
        let seq = effect.sequence;
        if self.persist.sequence == seq {
            return true;
        }
        let Some(res) = self.resolutions.as_deref() else {
            return false;
        };
        for i in 0..RECENT_RESOLUTIONS {
            if (res.present & (1u8 << i)) != 0 && res.recent[i] == seq {
                return true;
            }
        }
        for i in 0..LANDMARK_RESOLUTIONS {
            if (res.present & (1u8 << (RECENT_RESOLUTIONS + i))) != 0 && res.landmarks[i] == seq {
                return true;
            }
        }
        false
    }

    /// Retains the next resolution of the operation.
    fn with(mut self, resolution: EffectId) -> Self {
        if resolution.epoch != self.persist.epoch || resolution.owner != self.persist.owner {
            return self;
        }
        let res = self.resolutions.get_or_insert_with(|| {
            alloc::boxed::Box::new(Resolutions {
                recent: [EffectSeq::new(0); RECENT_RESOLUTIONS],
                landmarks: [EffectSeq::new(0); LANDMARK_RESOLUTIONS],
                emitted: 0,
                present: 0,
            })
        });
        res.emitted = res.emitted.saturating_add(1);
        let rank = res.emitted;
        let place = |rank: u64, len: usize| {
            usize::try_from(rank % u64::try_from(len).unwrap_or(1)).unwrap_or(0)
        };
        let recent_idx = place(rank, RECENT_RESOLUTIONS);
        if let Some(slot) = res.recent.get_mut(recent_idx) {
            *slot = resolution.sequence;
            res.present |= 1u8 << recent_idx;
        }
        if rank.is_power_of_two() {
            let landmark = u64::from(rank.trailing_zeros());
            let landmark_idx = place(landmark, LANDMARK_RESOLUTIONS);
            if let Some(slot) = res.landmarks.get_mut(landmark_idx) {
                *slot = resolution.sequence;
                res.present |= 1u8 << (RECENT_RESOLUTIONS + landmark_idx);
            }
        }
        self
    }
}

/// The operation an exchange waits for.
#[derive(Clone, PartialEq, Eq, Debug)]
struct InFlight {
    operation: OperationId,
    /// `Submitted` or `Indeterminate`; `RejectedCertain` for a fenced
    /// release kept until its reissue (ADR 0071, section 4).
    phase: CommandPhase,
    /// The deadline armed for its result. Each resolution arms another.
    /// [`NO_DEADLINE`] while the store adapter answers the operation's
    /// `Persist` when it accepts it (`Owner::set_persist_answered_on_accept`):
    /// a deadline is armed only if that answer leaves the outcome unknown.
    /// Read through [`InFlight::deadline`].
    deadline: DeadlineToken,
    answers: Answers,
    /// The store has said something of it, if only that it does not know. A
    /// deadline that passes says nothing: the command may still be on its way
    /// to the store. Not kept for a session command.
    store_answered: bool,
}

/// The token of an operation for which no deadline is armed. Deadline
/// counters start at 1 and only grow, so no armed deadline has it.
const NO_DEADLINE: DeadlineToken = DeadlineToken::new(0);
/// How many sessions `Owner::reads_may_wait` looks at.
const UNREAD_LOOK: usize = 16;

impl InFlight {
    /// The deadline armed for its result, if one is.
    fn deadline(&self) -> Option<DeadlineToken> {
        (self.deadline != NO_DEADLINE).then_some(self.deadline)
    }

    /// Its outcome is not known yet. Its deadline has passed, and `resolution`
    /// brings the next answer; or the store has answered that it does not know,
    /// and the deadline that runs does, `armed` if there was none. The answers
    /// asked before still count.
    fn still_unknown(
        &mut self,
        phase: CommandPhase,
        resolution: Option<(DeadlineToken, EffectId)>,
        armed: Option<DeadlineToken>,
    ) {
        self.phase = phase;
        self.store_answered |= resolution.is_none();
        if let Some((deadline, effect)) = resolution {
            self.deadline = deadline;
            let asked = core::mem::replace(&mut self.answers, Answers::new(effect));
            self.answers = asked.with(effect);
        }
        if let Some(deadline) = armed {
            self.deadline = deadline;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DeliveryFactKind {
    Claimed,
    Finished,
    PubrelReady,
    Expired,
}

/// Prefix-stripped compact representation of `CommitFacts` for retained
/// terminal operations: zero heap allocations for hot QoS 1/2 facts.
#[derive(Clone, PartialEq, Eq, Debug)]
enum CompactFacts {
    PublicationAdmitted {
        publication_seq: PublicationSeq,
        exchange: ExchangeId,
    },
    DeliveryLocal {
        kind: DeliveryFactKind,
        packet_id: OutboundPacketId,
        index: u32,
        pub_owner: LogicalOwnerId,
        pub_seq: PublicationSeq,
        target: SessionId,
        claim_owner: LogicalOwnerId,
        claim_seq: OperationSeq,
    },
    InboundReleased {
        exchange: ExchangeId,
    },
    Boxed(alloc::boxed::Box<CommitFacts>),
}

impl CompactFacts {
    fn from_commit(operation: OperationId, facts: CommitFacts) -> Self {
        let run_scope = (operation.incarnation(), operation.epoch());
        let scope = (run_scope.0, run_scope.1, operation.owner());
        match facts {
            CommitFacts::PublicationAdmitted {
                publication,
                exchange,
            } if (
                publication.incarnation(),
                publication.epoch(),
                publication.owner(),
            ) == scope =>
            {
                Self::PublicationAdmitted {
                    publication_seq: publication.sequence(),
                    exchange,
                }
            }
            CommitFacts::InboundReleased { exchange } => Self::InboundReleased { exchange },
            CommitFacts::DeliveryClaimed {
                delivery,
                target,
                packet_id,
                claim,
            }
            | CommitFacts::DeliveryFinished {
                delivery,
                target,
                packet_id,
                claim,
            }
            | CommitFacts::DeliveryPubrelReady {
                delivery,
                target,
                packet_id,
                claim,
            }
            | CommitFacts::DeliveryExpired {
                delivery,
                target,
                packet_id,
                claim,
            } if (
                delivery.publication.incarnation(),
                delivery.publication.epoch(),
            ) == run_scope
                && (claim.incarnation(), claim.epoch()) == run_scope =>
            {
                let kind = match facts {
                    CommitFacts::DeliveryClaimed { .. } => DeliveryFactKind::Claimed,
                    CommitFacts::DeliveryFinished { .. } => DeliveryFactKind::Finished,
                    CommitFacts::DeliveryPubrelReady { .. } => DeliveryFactKind::PubrelReady,
                    CommitFacts::DeliveryExpired { .. } => DeliveryFactKind::Expired,
                    _ => panic!("matched delivery commit facts variant"),
                };
                Self::DeliveryLocal {
                    kind,
                    packet_id,
                    index: delivery.index,
                    pub_owner: delivery.publication.owner(),
                    pub_seq: delivery.publication.sequence(),
                    target,
                    claim_owner: claim.owner(),
                    claim_seq: claim.sequence(),
                }
            }
            other => Self::Boxed(alloc::boxed::Box::new(other)),
        }
    }

    fn matches(&self, operation: OperationId, facts: CommitFacts) -> bool {
        let run_scope = (operation.incarnation(), operation.epoch());
        let scope = (run_scope.0, run_scope.1, operation.owner());
        match (self, facts) {
            (
                Self::PublicationAdmitted {
                    publication_seq,
                    exchange,
                },
                CommitFacts::PublicationAdmitted {
                    publication,
                    exchange: other_ex,
                },
            ) => {
                (
                    publication.incarnation(),
                    publication.epoch(),
                    publication.owner(),
                ) == scope
                    && publication.sequence() == *publication_seq
                    && other_ex == *exchange
            }
            (
                Self::InboundReleased { exchange },
                CommitFacts::InboundReleased { exchange: other },
            ) => *exchange == other,
            (
                Self::DeliveryLocal {
                    kind,
                    packet_id,
                    index,
                    pub_owner,
                    pub_seq,
                    target,
                    claim_owner,
                    claim_seq,
                },
                other,
            ) => {
                let (other_kind, delivery, other_target, other_pi, claim) = match other {
                    CommitFacts::DeliveryClaimed {
                        delivery,
                        target,
                        packet_id,
                        claim,
                    } => (
                        DeliveryFactKind::Claimed,
                        delivery,
                        target,
                        packet_id,
                        claim,
                    ),
                    CommitFacts::DeliveryFinished {
                        delivery,
                        target,
                        packet_id,
                        claim,
                    } => (
                        DeliveryFactKind::Finished,
                        delivery,
                        target,
                        packet_id,
                        claim,
                    ),
                    CommitFacts::DeliveryPubrelReady {
                        delivery,
                        target,
                        packet_id,
                        claim,
                    } => (
                        DeliveryFactKind::PubrelReady,
                        delivery,
                        target,
                        packet_id,
                        claim,
                    ),
                    CommitFacts::DeliveryExpired {
                        delivery,
                        target,
                        packet_id,
                        claim,
                    } => (
                        DeliveryFactKind::Expired,
                        delivery,
                        target,
                        packet_id,
                        claim,
                    ),
                    _ => return false,
                };
                *kind == other_kind
                    && *packet_id == other_pi
                    && *index == delivery.index
                    && *target == other_target
                    && (
                        delivery.publication.incarnation(),
                        delivery.publication.epoch(),
                    ) == run_scope
                    && delivery.publication.owner() == *pub_owner
                    && delivery.publication.sequence() == *pub_seq
                    && (claim.incarnation(), claim.epoch()) == run_scope
                    && claim.owner() == *claim_owner
                    && claim.sequence() == *claim_seq
            }
            (Self::Boxed(stored), other) => **stored == other,
            _ => false,
        }
    }
}

/// An operation that ended, as the owner knows it: kept so that a late
/// result that contradicts it is a fault, not a stale answer.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Finished {
    operation: OperationId,
    answers: Answers,
    /// `Consumed` or `RejectedCertain`.
    phase: CommandPhase,
    /// What its commit established, when it committed.
    facts: Option<CompactFacts>,
}

impl Finished {
    fn new(
        operation: OperationId,
        answers: Answers,
        phase: CommandPhase,
        facts: Option<CommitFacts>,
    ) -> Self {
        Self {
            operation,
            answers,
            phase,
            facts: facts.map(|f| CompactFacts::from_commit(operation, f)),
        }
    }

    fn facts_match(&self, facts: CommitFacts) -> bool {
        self.facts
            .as_ref()
            .is_none_or(|established| established.matches(self.operation, facts))
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
enum SlotState {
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
struct Released {
    slot: usize,
    next: Next,
}

/// What an exchange becomes when its held answer leaves.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Next {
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
struct Seen {
    slot: usize,
    order: Option<u64>,
    serial: Option<u64>,
}

/// One bounded inbound occurrence, using the shared admission path.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Slot {
    session: SessionId,
    packet_id: InboundPacketId,
    exchange: ExchangeId,
    publication: PublicationId,
    qos: Qos,
    /// The latest PUBLISH of this active occurrence: the receipt serial
    /// its answer is correlated to. Recovery supplies no invented network
    /// ingress order.
    publish_origin: Option<(ConnectionGeneration, u64)>,
    /// The packet that the next answer of this exchange answers: only its
    /// connection gets that answer (`Owner::plan_answer_frame`).
    ///
    /// Until the PUBREL, it is the PUBLISH that places the answer in the
    /// order of its connection: the first one received on that connection. A
    /// copy received again on the same connection refreshes `publish_origin`
    /// and keeps this place; one received on another connection takes a
    /// place there; a PUBREC sent again is placed after its copy (record
    /// 0050). Then it is the PUBREL, the first one received on its connection.
    place_origin: Option<(ConnectionGeneration, u64)>,
    /// The admission of this exchange named no target: its PUBACK says
    /// that no subscription matched (record 0049). `false` for an exchange
    /// read from durable data, whose targets this owner never selected.
    unmatched: bool,
    /// A retained publication: its commit clears or replaces a retained
    /// value. `false` for an exchange read from durable data.
    retain: bool,
    /// The lease of the exchange in the account of the owner, held until
    /// the exchange ends.
    lease: LeaseKey,
    /// The admission of the exchange once it is known committed and its
    /// PUBREC was published: a consumed command. `None` for an exchange
    /// read from durable data, whose admission belongs to an older epoch.
    admission: Option<Finished>,
    /// The durable terminations of the exchange prepared so far. No bound
    /// applies: a fenced one is issued again after its delay (ADR 0071).
    release_preparations: u32,
    state: SlotState,
    /// A known durable lifecycle cut cancelled this session's own exchange.
    /// Unknown command knowledge remains here until its receipt is consumed.
    retired: bool,
    /// What the message says, to tell a copy of it from another message under
    /// the same Packet Identifier (`Owner::belongs_to`). At QoS 2 only.
    digest: Option<MessageDigest>,
    /// Another message has taken the Packet Identifier, at QoS 1: the exchange
    /// is in `slot_by_key` no more, and only waits for the answer of the store,
    /// which it tells nobody.
    replaced: bool,
}

impl Slot {
    /// Whether the Packet Identifier leads to this exchange (`slot_by_key`). It
    /// is free again once its PUBACK is on its way.
    const fn holds_identifier(&self) -> bool {
        !self.replaced && !matches!(self.state, SlotState::AckPending { .. })
    }

    /// Whether `connection` carried the last packet of this exchange. Its client
    /// knows the exchange there; on another connection it may have forgotten it.
    fn carried_by(&self, connection: ConnectionGeneration) -> bool {
        self.place_origin
            .is_some_and(|(origin, _)| origin == connection)
    }

    /// Whether the client asked for the end of this exchange (PUBREL), or
    /// another message did (`Input::ReplaceExchange`).
    const fn ends(&self) -> bool {
        matches!(
            self.state,
            SlotState::ReleaseRequested | SlotState::ReleasePending(_) | SlotState::ReleaseRetry(_)
        )
    }

    /// The reason of the PUBACK that accepts this exchange.
    const fn puback_reason(&self) -> PubackReason {
        if self.unmatched {
            PubackReason::NoMatchingSubscribers
        } else {
            PubackReason::Success
        }
    }

    /// The connection whose close ends this exchange: the one its PUBACK
    /// awaits a write on, or the one whose PUBLISH its held answer follows.
    fn closed_by(&self) -> Option<ConnectionGeneration> {
        match self.state {
            SlotState::AckPending { connection, .. } => Some(connection.generation),
            SlotState::AnswerHeld { .. } => self.publish_origin.map(|(origin, _)| origin),
            _ => None,
        }
    }

    /// The generation of the PUBACK this exchange awaits a write on.
    fn ack_pending_on(&self) -> Option<ConnectionGeneration> {
        match self.state {
            SlotState::AckPending { connection, .. } => Some(connection.generation),
            _ => None,
        }
    }

    fn in_flight(&self) -> Option<&InFlight> {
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

/// Why a plan was not computed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stop {
    Need(CapacityNeed),
    Exhausted(Exhaustion),
    Fatal(CoreFault),
}

/// No event the core can wait for gives memory back: a failed allocation
/// stops the owner.
impl From<AllocationFailed> for Stop {
    fn from(_: AllocationFailed) -> Self {
        Self::Fatal(CoreFault::AllocationFailed)
    }
}

/// An input the adapters cannot produce in this state.
const IMPOSSIBLE: Stop = Stop::Fatal(CoreFault::ImpossibleInput);
/// What a read of stored work selected while none is admitted
/// (`Owner::set_page_reads_admitted`) waits for: the room of its page, a
/// result slot the adapter's release of a page returns. A claim that finds no
/// room for its answer asks for the same (`sessions::no_reply_room`): it is
/// `Draft::page_refused` that tells a read.
const PAGE_REFUSED: CapacityNeed = CapacityNeed {
    resource: Resource::ResultSlots,
    amount: 1,
    wake: WakeCondition::ResourceReleased,
};

#[derive(Clone, Copy, Debug)]
struct InlineClaimPlan {
    target_index: u16,
    target: SessionId,
    target_revision: Revision,
    qos: Qos,
    /// The RETAIN bit of its copy.
    retain: bool,
    packet_id: OutboundPacketId,
    generation: ConnectionGeneration,
}

impl InlineClaimPlan {
    /// The claim of `packet_id` on `generation` for `selected`, the target
    /// `target_index` of a publication with RETAIN set or not (`retain`).
    fn new(
        target_index: u16,
        selected: &routing::Selected,
        retain: bool,
        (generation, packet_id): (ConnectionGeneration, OutboundPacketId),
    ) -> Self {
        Self {
            target_index,
            target: selected.session,
            target_revision: selected.revision,
            qos: selected.qos,
            retain: retain && selected.rap,
            packet_id,
            generation,
        }
    }

    fn claim(&self) -> InlineClaim {
        InlineClaim {
            target_index: self.target_index,
            packet_id: self.packet_id,
        }
    }

    /// Made with `publication`, that `operation` stores.
    fn of(&self, publication: PublicationId, operation: OperationId) -> DelegatedClaim {
        DelegatedClaim {
            delivery: DeliveryId {
                publication,
                index: u32::from(self.target_index),
            },
            target: self.target,
            target_revision: self.target_revision,
            qos: self.qos,
            retain: self.retain,
            claim_operation: operation,
            packet_id: self.packet_id,
            generation: self.generation,
        }
    }
}

#[derive(Debug)]
enum InlineClaimPlans {
    None,
    One(InlineClaimPlan),
    Many(alloc::vec::Vec<InlineClaimPlan>),
}

impl InlineClaimPlans {
    fn from_vec(plans: alloc::vec::Vec<InlineClaimPlan>) -> Self {
        match plans.len() {
            0 => Self::None,
            1 => Self::One(plans[0]),
            _ => Self::Many(plans),
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    fn as_slice(&self) -> &[InlineClaimPlan] {
        match self {
            Self::None => &[],
            Self::One(plan) => core::slice::from_ref(plan),
            Self::Many(plans) => plans,
        }
    }
}

/// The receivers for which a message, a Will too, is stored without a claim.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
struct Unclaimed {
    /// They read it from the store once it is committed.
    read: alloc::vec::Vec<FromStore>,
    /// Memory keeps it for them.
    kept: alloc::vec::Vec<Keep>,
}

impl Unclaimed {
    /// None if there is none.
    fn boxed(
        read: alloc::vec::Vec<FromStore>,
        kept: alloc::vec::Vec<Keep>,
    ) -> Option<alloc::boxed::Box<Self>> {
        (!read.is_empty() || !kept.is_empty()).then(|| alloc::boxed::Box::new(Self { read, kept }))
    }
}

/// A receiver that reads a message from the store.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct FromStore {
    session: SessionId,
    /// At which it was chosen.
    revision: Revision,
    /// It is absent, and gets the message at QoS 0 (`qos0_queue`).
    at_qos0: bool,
}

impl From<&routing::Selected> for FromStore {
    fn from(target: &routing::Selected) -> Self {
        Self {
            session: target.session,
            revision: target.revision,
            at_qos0: target.qos == Qos::AtMostOnce,
        }
    }
}

/// A message that memory keeps while it is stored (`Owner::plan_keep`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Keep {
    target_index: u32,
    target: SessionId,
    target_revision: Revision,
    qos: Qos,
    /// The RETAIN bit of its copy.
    retain: bool,
    /// It comes after a gap (`Deliveries::place_behind`).
    behind: bool,
}

#[derive(Clone, Copy, Debug)]
enum InlineSlotOutcome {
    Committed {
        slot: usize,
        emission: Option<deliveries::Sent>,
    },
    Remove(usize),
}

#[derive(Debug)]
enum InlineOutcome {
    One(InlineSlotOutcome),
    Many(alloc::vec::Vec<InlineSlotOutcome>),
}

/// The change of state of a transition. Indices name entries of the
/// tables at the revision the plan was computed against.
#[derive(Debug)]
enum Change {
    Session(alloc::boxed::Box<sessions::Change>),
    Will(alloc::boxed::Box<will::Change>),
    Receipts(alloc::boxed::Box<receipts::Change>),
    Pubsub(pubsub::Change),
    /// The input is absorbed: late, repeated, or answered by effects only.
    Nothing,
    MessageClock(MessageTime),
    /// The facts of the recovery page in the input join the state.
    Recover,
    /// The exclusive writer confirmed this durable session after the
    /// recovery inventory closed. Its table place was checked by the plan.
    Establish {
        session: alloc::boxed::Box<Session>,
    },
    /// The connection becomes the current one of the session.
    Bind {
        session: usize,
        connection: ConnectionGeneration,
    },
    /// The session has no current connection any more.
    Unbind {
        session: usize,
    },
    /// A new exchange, its admission submitted.
    Admit {
        session: SessionId,
        packet_id: InboundPacketId,
        exchange: ExchangeId,
        publication: PublicationId,
        qos: Qos,
        publish_origin: (ConnectionGeneration, u64),
        unmatched: bool,
        retain: bool,
        cost: Credits,
        in_flight: InFlight,
        inline_claims: InlineClaimPlans,
        unclaimed: Option<alloc::boxed::Box<Unclaimed>>,
    },
    /// The admission of the exchange is known committed.
    Committed {
        slot: usize,
        admission: Finished,
    },
    /// A repeated active PUBLISH keeps the same operation and refreshes
    /// only the network occurrence to which its future ACK is correlated.
    Replay {
        slot: usize,
        publish_origin: (ConnectionGeneration, u64),
    },
    AckReady {
        slot: usize,
        admission: Finished,
        effect: EffectId,
        connection: ConnectionKey,
    },
    /// The answer of the exchange is known and waits for the answers of
    /// earlier publications of its connection (record 0050). `admission`
    /// is the operation the result ended, absent when the frame repeats a
    /// PUBREC; `publish_origin` is the new occurrence of a PUBLISH
    /// received again.
    Hold {
        slot: usize,
        admission: Option<Finished>,
        frame: OutboundFrame,
        resent: bool,
        publish_origin: Option<(ConnectionGeneration, u64)>,
    },
    /// The exchange ends with the operation it waited for, and gives its
    /// lease back.
    End {
        slot: usize,
        finished: Finished,
    },
    /// The operation in flight changes phase, and, after a resolution,
    /// deadline and the effects that answer it.
    Await {
        slot: usize,
        phase: CommandPhase,
        resolution: Option<(DeadlineToken, EffectId)>,
        /// The first deadline of an operation whose `Persist` ran without
        /// one, armed because its answer left the outcome unknown.
        armed: Option<DeadlineToken>,
    },
    /// The durable termination of the exchange is submitted, after the
    /// one the store refused if there was one.
    ReleaseDeferred {
        slot: usize,
        refused: Finished,
    },
    /// A fenced release never executed and is still owed: its operation
    /// is kept, finished, until `deadline`, one resolution delay later,
    /// issues the release again under a fresh operation. So is one refused
    /// while its session ends, whose end has no answer yet.
    ReleaseKept {
        slot: usize,
        finished: Finished,
        deadline: DeadlineToken,
    },
    ReleaseWake {
        continuation: ContinuationId,
    },
    ReleaseYield,
    /// A PUBREL whose release cannot be submitted for a temporary lack:
    /// the exchange records the request (`SlotState::ReleaseRequested`),
    /// with no effect. `pubrel` is that PUBREL (`PubrelPlan::origin`).
    ReleaseRequested {
        slot: usize,
        pubrel: Option<(ConnectionGeneration, u64)>,
    },
    /// `pubrel` is the PUBREL that asks for it, absent when it is submitted
    /// later or again, and when another message asks for it.
    Release {
        resumed: bool,
        slot: usize,
        in_flight: InFlight,
        refused: Option<alloc::boxed::Box<Finished>>,
        pubrel: Option<(ConnectionGeneration, u64)>,
    },
    /// A PUBREL received again, on another connection: the PUBCOMP goes there.
    PubrelAgain {
        slot: usize,
        pubrel: (ConnectionGeneration, u64),
    },
}

/// The effects of a plan: at most `MAX_TRANSITION_EFFECTS`, in the order of
/// their publication, and after them the continuation that a close
/// (`Owner::plan_closed_qos0`) or the answer to an admission
/// (`Owner::plan_queue_answer`) may start.
#[derive(Debug)]
struct Effects {
    items: [Option<OwnedEffect>; MAX_TRANSITION_EFFECTS + 1],
    count: usize,
    /// The release a PUBREL of a known exchange planned, if any: its slot,
    /// and whether it was planned without room for its answer (`waived`).
    /// The step records the request instead (`Owner::records_release`)
    /// when a pressure on it is one the request covers. Kept here, beside
    /// the effects it qualifies; cleared when the box returns to the owner.
    pubrel: Option<PubrelPlan>,
}

/// The release a PUBREL planned (`Effects::pubrel`).
#[derive(Clone, Copy, Debug)]
struct PubrelPlan {
    slot: usize,
    /// The PUBREL (`Slot::place_origin`), or `None` when another message ends
    /// the exchange (`Input::ReplaceExchange`): the PUBCOMP has no connection.
    origin: Option<(ConnectionGeneration, u64)>,
    waived: bool,
}

impl Effects {
    const fn empty() -> Self {
        Self {
            items: [None, None, None, None],
            count: 0,
            pubrel: None,
        }
    }

    fn clear(&mut self) {
        for slot in &mut self.items[..self.count] {
            *slot = None;
        }
        self.count = 0;
    }
}

/// What a plan draws and publishes while it is computed.
#[derive(Debug)]
struct Draft {
    epoch: RunEpoch,
    owner: LogicalOwnerId,
    counters: Counters,
    effects: alloc::boxed::Box<Effects>,
    progress: Progress,
    closed: Option<ConnectionGeneration>,
    /// The continuation the close of `closed` starts (`plan_closed_qos0`).
    closed_continuation: Option<ContinuationId>,
    receipt_issued: Option<receipts::Entry>,
    receipt_consumed: Option<OperationId>,
    released: Option<Released>,
    inline_outcome: Option<InlineOutcome>,
    delegated_inline_resolved: Option<(OperationId, bool)>,
    non_inline_resolved: Option<(OperationId, bool)>,
    /// An admission whose reservations of the queue bound are settled:
    /// committed or refused.
    queue_resolved: Option<(OperationId, bool)>,
    /// What choosing an admission's receivers did to the queue bound,
    /// applied with it. Kept here, not in `Change`, whose size the
    /// publication path pays.
    queue_planned: Option<(OperationId, alloc::boxed::Box<queue_bound::QueuePlan>)>,
    /// Whether the plan is refused for the read of stored work it selected.
    page_refused: bool,
    /// Whether only the subscription changes in flight hold it.
    changes_awaited: bool,
    /// What the step does to the queues of the QoS 0 receivers.
    qos0_queues: Option<alloc::boxed::Box<qos0_queue::Step>>,
}

impl Draft {
    /// Adds the effect `make` builds under the next effect identity. It is
    /// built only once its place and identity are known, and nothing can
    /// fail between its construction and its place: inlined, it is written
    /// straight into its place of the transition, without a copy of the
    /// whole `Effect`.
    #[inline]
    fn emit(&mut self, make: impl FnOnce() -> Effect) -> Result<EffectId, Stop> {
        let Some(place) = self.effects.items.get_mut(self.effects.count) else {
            return Err(Stop::Fatal(CoreFault::ReservationOverrun));
        };
        let id = EffectId {
            epoch: self.epoch,
            owner: self.owner,
            sequence: draw(&mut self.counters.effect, EffectSeq::checked_next)?,
        };
        let effect = make();
        if matches!(
            effect,
            Effect::Persist { .. } | Effect::ResolveAndFence { .. }
        ) {
            self.progress = Progress::WaitingForEffects;
        }
        *place = Some(OwnedEffect::new(id, effect));
        self.effects.count += 1;
        Ok(id)
    }

    /// Draws the next effect identity and keeps its place for an effect
    /// the apply writes once the step is committed (`Owner::apply_draft`):
    /// one whose bytes move out of the input, which a refused step hands
    /// back whole.
    fn reserve(&mut self) -> Result<EffectId, Stop> {
        if self.effects.count >= self.effects.items.len() {
            return Err(Stop::Fatal(CoreFault::ReservationOverrun));
        }
        let id = EffectId {
            epoch: self.epoch,
            owner: self.owner,
            sequence: draw(&mut self.counters.effect, EffectSeq::checked_next)?,
        };
        self.effects.count += 1;
        Ok(id)
    }

    /// Forgets everything planned so far: the draft is again the one the
    /// step began with, `counters` being the owner's.
    #[cold]
    fn reset(&mut self, counters: Counters) {
        self.effects.clear();
        self.counters = counters;
        self.progress = Progress::Complete;
        self.closed = None;
        self.closed_continuation = None;
        self.receipt_issued = None;
        self.receipt_consumed = None;
        self.released = None;
        self.inline_outcome = None;
        self.delegated_inline_resolved = None;
        self.non_inline_resolved = None;
        self.qos0_queues = None;
        self.effects.pubrel = None;
        self.page_refused = false;
        self.changes_awaited = false;
    }

    fn frame(&mut self, connection: ConnectionKey, frame: OutboundFrame) -> Result<(), Stop> {
        self.emit(|| Effect::EmitFrame {
            connection,
            frame,
            publish_order: None,
            pubrel: None,
        })
        .map(|_| ())
    }

    /// Captures correlation while planning, before an Outbox refusal or
    /// a later reuse can change the meaning of the Packet Identifier.
    fn publish_frame(
        &mut self,
        connection: ConnectionKey,
        frame: OutboundFrame,
        publish_order: Option<u64>,
    ) -> Result<EffectId, Stop> {
        self.emit(|| Effect::EmitFrame {
            connection,
            frame,
            publish_order,
            pubrel: None,
        })
    }

    fn close(&mut self, connection: ConnectionGeneration, reason: CloseReason) -> Result<(), Stop> {
        self.end(connection)?;
        self.emit(|| Effect::CloseConnection { connection, reason })
            .map(|_| ())
    }

    /// Records the one connection the transition ends.
    fn end(&mut self, connection: ConnectionGeneration) -> Result<(), Stop> {
        if self.closed.replace(connection).is_some() {
            return Err(IMPOSSIBLE);
        }
        Ok(())
    }
}

/// One logical owner: its sessions, its routes, its inbound exchanges and
/// the counters of the identities it issues.
///
/// The start-up path builds an owner from the authority of its run epoch
/// and the one box it creates for that owner:
///
/// ```
/// # use core::num::{NonZeroU32, NonZeroUsize};
/// # use mqttiumd_core::contract::capacity::PayloadBytes;
/// # use mqttiumd_core::contract::command::StartupNonce;
/// # use mqttiumd_core::contract::effects::OwnerAuthority;
/// # use mqttiumd_core::contract::ids::{
/// #     AccountId, LogicalDuration, LogicalOwnerId, RunEpoch, StoreIncarnation,
/// # };
/// # use mqttiumd_core::contract::outcome::{
/// #     EpochOpened, EpochOpening, OpeningOutcome, OpeningReply,
/// # };
/// # use mqttiumd_core::filter_hash::FilterKey;
/// # use mqttiumd_core::owner::{Owner, OwnerConfig};
/// # let one = NonZeroU32::new(1).unwrap();
/// # let incarnation = StoreIncarnation::new(1);
/// # let mut opening = EpochOpening::new(incarnation, StartupNonce::new([1; 16]));
/// # let command = opening.submit(RunEpoch::new(1)).unwrap();
/// # let committed = EpochOpened { incarnation, epoch: RunEpoch::new(2) };
/// # let outcome = OpeningOutcome::Committed(committed);
/// # let _ = opening.observe(OpeningReply { command, outcome }).unwrap();
/// # let grant = opening.hand_over().unwrap();
/// # let config = OwnerConfig {
/// #     max_sessions: one,
/// #     max_routes: one,
/// #     max_exchanges: one,
/// #     max_deliveries: one,
/// #     session_qos2_exchanges: NonZeroU32::MAX,
/// #     account: AccountId::new(1),
/// #     outgoing_bytes: 1 << 26,
/// #     payload_bytes: PayloadBytes::new(16),
/// #     resolution_delay: LogicalDuration::new(5),
/// #     retained_operations: one,
/// #     remembered_connections: one,
/// #     filter_key: FilterKey::new([1; 16]),
/// # };
/// let mut authority = OwnerAuthority::from_grant(grant, one).unwrap();
/// let slots = NonZeroUsize::new(8).unwrap();
/// let outbox = authority.create_outbox(LogicalOwnerId::new(4), slots, one).unwrap();
/// let owner = Owner::new(config, outbox).unwrap();
/// # let _ = owner;
/// ```
///
/// The owner takes its box: no second owner can be built from it (audit
/// F4). This does not compile:
///
/// ```compile_fail,E0382
/// # use core::num::{NonZeroU32, NonZeroUsize};
/// # use mqttiumd_core::contract::capacity::PayloadBytes;
/// # use mqttiumd_core::contract::command::StartupNonce;
/// # use mqttiumd_core::contract::effects::OwnerAuthority;
/// # use mqttiumd_core::contract::ids::{
/// #     AccountId, LogicalDuration, LogicalOwnerId, RunEpoch, StoreIncarnation,
/// # };
/// # use mqttiumd_core::contract::outcome::{
/// #     EpochOpened, EpochOpening, OpeningOutcome, OpeningReply,
/// # };
/// # use mqttiumd_core::filter_hash::FilterKey;
/// # use mqttiumd_core::owner::{Owner, OwnerConfig};
/// # let one = NonZeroU32::new(1).unwrap();
/// # let incarnation = StoreIncarnation::new(1);
/// # let mut opening = EpochOpening::new(incarnation, StartupNonce::new([1; 16]));
/// # let command = opening.submit(RunEpoch::new(1)).unwrap();
/// # let committed = EpochOpened { incarnation, epoch: RunEpoch::new(2) };
/// # let outcome = OpeningOutcome::Committed(committed);
/// # let _ = opening.observe(OpeningReply { command, outcome }).unwrap();
/// # let grant = opening.hand_over().unwrap();
/// # let config = OwnerConfig {
/// #     max_sessions: one,
/// #     max_routes: one,
/// #     max_exchanges: one,
/// #     max_deliveries: one,
/// #     session_qos2_exchanges: NonZeroU32::MAX,
/// #     account: AccountId::new(1),
/// #     outgoing_bytes: 1 << 26,
/// #     payload_bytes: PayloadBytes::new(16),
/// #     resolution_delay: LogicalDuration::new(5),
/// #     retained_operations: one,
/// #     remembered_connections: one,
/// #     filter_key: FilterKey::new([1; 16]),
/// # };
/// let mut authority = OwnerAuthority::from_grant(grant, one).unwrap();
/// let slots = NonZeroUsize::new(8).unwrap();
/// let outbox = authority.create_outbox(LogicalOwnerId::new(4), slots, one).unwrap();
/// let owner = Owner::new(config, outbox).unwrap();
/// let twin = Owner::new(config, outbox).unwrap();
/// ```
#[derive(Debug)]
pub struct Owner {
    id: LogicalOwnerId,
    incarnation: StoreIncarnation,
    epoch: RunEpoch,
    /// Advanced by every applied transition.
    revision: Revision,
    counters: Counters,
    /// The order of the inventory read so far, while the owner recovers.
    recovery: Option<RecoveryOrder>,
    /// What the recovery applied that no other table indexes; empty once
    /// the inventory is closed.
    recovered: recovery_index::RecoveryIndex,
    epoch_recovered: bool,
    limits: Option<ShardLimits>,
    route_revision: Option<Revision>,
    routes: BoundedVec<Route>,
    route_index: routing::RouteIndex,
    /// The place in `routes` of each route, those of a session together.
    route_by_key: BTreeMap<(SessionId, SharedBytes), usize>,
    sessions: BoundedVec<Session>,
    session_by_id: SegmentedMap<SessionId, usize>,
    session_by_client: BTreeMap<SharedBytes, usize>,
    session_by_conn: SegmentedMap<ConnectionGeneration, usize>,
    /// The connections bound to a session or unbound from one since they
    /// were last taken (`take_rebound`); `None` until they are asked for
    /// (`watch_bindings`), so that an owner nobody asks keeps none.
    rebound: Option<alloc::vec::Vec<ConnectionKey>>,
    /// The subscriptions owed the values of the broker's topics since they were
    /// last taken (`broker_topics`); `None` where nobody publishes them.
    new_broker_readers: Option<alloc::vec::Vec<(SessionId, SharedBytes)>>,
    slots: BoundedSlab<Slot>,
    slot_by_key: SegmentedMap<(SessionId, InboundPacketId), usize>,
    slot_by_op: ScopedSeqMap<OperationId, usize>,
    slot_by_deadline: SeqMap<DeadlineToken, usize>,
    slot_by_effect: ScopedSeqMap<EffectId, usize>,
    slots_by_session: SegmentedMap<SessionId, UnorderedIndexSet>,
    /// The exchanges the close of a connection generation ends that its
    /// session's own exchanges do not list: those whose answer is held
    /// after a PUBLISH it received, and those whose PUBACK awaits its write
    /// on a generation no longer bound to their session. A PUBACK awaited
    /// on the generation bound to its session is kept in that session's
    /// `acks` (`closing_slots`): a healthy QoS 1 exchange enters and
    /// leaves no map here. In slot order, the order a close ends them.
    slots_by_closing: SegmentedMap<ConnectionGeneration, SmallIndexSet>,
    /// Told the work of some transitions; nothing reads it back.
    work: alloc::boxed::Box<dyn crate::work::WorkObserver>,
    held_answers: usize,
    /// Total slots currently in `AdmissionPending` or `AnswerHeld`.
    unanswered_slots: usize,
    /// The slots in `AdmissionPending` of whose command the store has said
    /// nothing yet: it names the routes.
    unanswered_admissions: usize,
    /// How many messages may be with the store at once
    /// (`Owner::set_messages_in_flight`).
    messages_most: usize,
    /// Set when the last applied `Input::ObservedPuback` did not match a live
    /// delivery on the connection, so the runtime can emit `puback_ignored`
    /// without a redundant pre-step `puback_target` lookup.
    last_observed_puback_ignored: bool,
    /// Conservative hint: false only when the last applied transition provably
    /// could not make new outbound pub/sub work ready for its target session.
    last_step_may_unblock_work: bool,
    /// Set when the last applied transition was `Change::Nothing` and
    /// emitted no effect: its input (a stale, repeated or unretained
    /// result, for one) was absorbed.
    last_step_absorbed: bool,
    /// If the last applied `PublicationAdmitted` / `RejectedCertain` resolved
    /// one or more inline claims (or unclaimed targets) that may still have
    /// ready work, holds the first target inline and any additional targets in
    /// `last_inline_ready_extra`.
    last_inline_ready_target: Option<SessionId>,
    last_inline_ready_extra: alloc::vec::Vec<SessionId>,
    /// See `OwnerConfig::session_qos2_exchanges`.
    session_qos2_exchanges: usize,
    release_retry_slots: BTreeSet<usize>,
    /// The exchanges in `SlotState::ReleaseRequested`, and the slot after
    /// the last one a wake submitted: the next wake serves the first one
    /// from there, in turn (`Owner::requested_release`).
    release_requested_slots: BTreeSet<usize>,
    release_cursor: usize,
    /// The exchanges of sessions that ended while their command was in
    /// flight (`Slot::retired`).
    retired_slots: BTreeSet<usize>,
    leases: LeaseTable,
    /// The latest operations that ended; see `OwnerConfig`.
    finished: BoundedQueue<Finished>,
    /// Optional lookup index used only when `retained_operations > 256`; for
    /// small rings (e.g. production `128`), `remember_finished` is an O(1)
    /// overwrite with zero hashing or cloning, and cold late-result lookups
    /// scan the small ring directly.
    finished_by_op: Option<ScopedSeqMap<OperationId, (Finished, u32)>>,
    /// The latest connections that were closed; see `OwnerConfig`.
    closed: BoundedQueue<ConnectionGeneration>,
    closed_set: BTreeSet<ConnectionGeneration>,
    resolution_delay: LogicalDuration,
    /// Delay after which an unanswered session open gets its one prompt
    /// resolution (ADR 0071), defaulting to `resolution_delay` and updated
    /// via [`Owner::set_open_resolution_delay`].
    open_resolution_delay: LogicalDuration,
    /// The store adapter answers a business `Persist` when it accepts it,
    /// before any later input: no deadline runs for it (record 0001).
    persist_answered_on_accept: bool,
    /// The adapter's room for the answers of lifecycle resolutions, as it
    /// last said (`set_resolution_room`).
    resolution_room: ResolutionRoom,
    /// The adapter's room for the `Persist`s of lifecycle operations, as it
    /// last said (`set_persist_room`).
    persist_room: PersistRoom,
    /// The adapter's room for the answers of its business lane, as it
    /// last said (`set_reply_room`).
    reply_room: ReplyRoom,
    /// Whether a read of stored work may be emitted now
    /// (`Owner::set_page_reads_admitted`).
    page_reads_admitted: bool,
    /// See `Owner::set_page_reads_wait`.
    page_reads_wait: bool,
    /// See `Owner::take_qos0_lack`.
    qos0_lack: Option<Room>,
    /// See `Owner::last_step_page_refused`.
    last_step_page_refused: bool,
    /// See `Owner::last_page_read`.
    last_page_read: Option<EffectId>,
    pubsub: pubsub::State,
    replays: replays::Replays,
    receipts: receipts::State,
    wills: will::State,
    lifecycle: alloc::vec::Vec<sessions::Flight>,
    /// Session ends whose operation was fenced, each issued again at its
    /// deadline under a fresh operation (at most
    /// [`sessions::MAX_CONCURRENT_SESSION_OPENS`]).
    fenced_ends: alloc::vec::Vec<sessions::FencedEnd>,
    /// The drain barrier (ADR 0069): a route admission waits for the
    /// lifecycle to empty, so nothing joins a live lifecycle.
    lifecycle_barrier: LifecycleBarrier,
    lifecycle_enabled: bool,
    inline_claim_enabled: bool,
    delegated_deliveries: bool,
    delegated_inline_by_op: ScopedSeqMap<OperationId, DelegatedInlineBatch>,
    delegated_inline_by_session: SegmentedMap<SessionId, usize>,
    /// The delegated inline admissions whose outcome is unknown: their
    /// claims may still commit, and the committed claims of their targets
    /// wait for them (`Self::delegated_inline_unknown`).
    delegated_inline_unknown: SegmentedSet<OperationId>,
    /// On a delivery shard, the sessions it does not read from the store
    /// now: the coordinator may still owe them a committed inline claim
    /// (`Self::shard_fence_scans`).
    scan_fences: SegmentedSet<SessionId>,
    last_delegated_committed: Option<DelegatedInlineBatch>,
    last_delegated_rejected: Option<DelegatedInlineBatch>,
    last_delegated_qos0: Option<DelegatedQos0Batch>,
    last_finished_delivery: Option<(SessionId, Option<OutboundPacketId>)>,
    non_inline_targets_by_op: ScopedSeqMap<OperationId, (PublicationId, Unclaimed)>,
    /// How many of them have too many targets for the listed kinds
    /// (`Self::wide_commands_full`).
    wide_admissions: usize,
    /// How many wide commands of messages have gone to the store
    /// (`Self::wide_commands`).
    wide_commands: u64,
    /// Whose turn it is for the next of them.
    wide_place: WidePlace,
    /// The per-session bound on queued messages (`queue_bound.rs`).
    queue: queue_bound::QueueBound,
    /// The order of what a client publishes on a topic (`qos0_queue.rs`).
    qos0_queues: qos0_queue::Qos0Queues,
    message_now: Option<MessageTime>,
    release_continuation: Option<ContinuationId>,
    release_continuations_started: bool,
    /// Last priority control attempts confirmed absent from `outbox` so
    /// steady-state `Owner::dispatch` avoids rotating the entire outbox.
    receipt_priority_dispatched: Option<(EffectId, DeadlineToken)>,
    lifecycle_dispatch_dirty: bool,
    /// Reusable effect staging buffer borrowed by `Draft` during a step so the
    /// stack never zero-initializes ~900 bytes of `[Option<OwnedEffect>; 3]`.
    scratch_effects: Option<alloc::boxed::Box<Effects>>,
    /// The one box of this owner. A renewal replaces it in place.
    outbox: Outbox,
}

fn table<T>(bound: NonZeroU32) -> Result<BoundedVec<T>, AllocationFailed> {
    BoundedVec::with_capacity(usize::try_from(bound.get()).map_err(|_| AllocationFailed)?)
}

fn slab<T>(bound: NonZeroU32) -> Result<BoundedSlab<T>, AllocationFailed> {
    BoundedSlab::with_capacity(usize::try_from(bound.get()).map_err(|_| AllocationFailed)?)
}

fn ring<T>(bound: NonZeroU32) -> Result<BoundedQueue<T>, AllocationFailed> {
    BoundedQueue::with_capacity(usize::try_from(bound.get()).map_err(|_| AllocationFailed)?)
}

/// What `made` reserved for the `places` of `bound`, `row` bytes for each, or
/// the refusal that names them.
fn reserved<T>(
    bound: &'static str,
    places: NonZeroU32,
    row: usize,
    made: Result<T, AllocationFailed>,
) -> Result<T, OwnerRefusal> {
    made.map_err(|AllocationFailed| OwnerRefusal::AllocationFailed {
        bound,
        places: places.get(),
        bytes: u64::from(places.get()).saturating_mul(capacity_of(row)),
    })
}

/// A bound of the configuration as a number of entries.
fn entries(bound: NonZeroU32) -> usize {
    usize::try_from(bound.get()).unwrap_or(usize::MAX)
}

fn capacity_of(bound: usize) -> u64 {
    u64::try_from(bound).unwrap_or(u64::MAX)
}

/// Compact, `Copy` step result returned by the in-place step entry points
/// (`Owner::step_in_place`, `Owner::step_and_dispatch_in_place`).
///
/// Unlike [`StepOutcome`], it does not embed the 160-byte [`Input`] by value:
/// on `NeedCapacity` or `Exhausted`, the caller's `&mut Option<Input>` keeps
/// the original input intact without stack copies. So it does when it is
/// applied in part (`Progress::ContinuationScheduled`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StepResult {
    Applied {
        work_used: WorkUnits,
        progress: Progress,
    },
    NeedCapacity {
        need: CapacityNeed,
        work_used: WorkUnits,
    },
    Exhausted {
        exhaustion: Exhaustion,
        work_used: WorkUnits,
    },
    Fatal(CoreFault),
}

impl StepResult {
    fn into_outcome(self, input: &mut Option<Input>) -> StepOutcome {
        match self {
            Self::Applied {
                work_used,
                progress,
            } => {
                debug_assert!(input.is_none(), "applied in part: step it in place");
                StepOutcome::Applied {
                    work_used,
                    progress,
                }
            }
            Self::NeedCapacity { need, work_used } => StepOutcome::NeedCapacity {
                input: input.take().expect("input retained on NeedCapacity"),
                need,
                work_used,
            },
            Self::Exhausted {
                exhaustion,
                work_used,
            } => StepOutcome::Exhausted {
                input: input.take().expect("input retained on Exhausted"),
                exhaustion,
                work_used,
            },
            Self::Fatal(fault) => StepOutcome::Fatal(fault),
        }
    }

    fn reservation_refused(
        refusal: crate::contract::effects::ReserveRefused,
        work_used: WorkUnits,
    ) -> Self {
        match refusal {
            crate::contract::effects::ReserveRefused::Need(need) => {
                Self::NeedCapacity { need, work_used }
            }
            crate::contract::effects::ReserveRefused::TableExhausted => Self::Exhausted {
                exhaustion: Exhaustion::ReservationTable,
                work_used,
            },
            crate::contract::effects::ReserveRefused::LargerThanBox {
                requested,
                capacity,
            } => Self::Fatal(CoreFault::BoxTooSmall {
                requested,
                capacity,
            }),
        }
    }
}

impl Owner {
    /// An owner that recovers: it accepts recovery pages and nothing else
    /// until the page that closes the inventory.
    ///
    /// The owner, the data set and the run epoch are those of `outbox`,
    /// which only a creation authority builds (ADR 0009). The owner takes
    /// the box and keeps it; a refusal gives it back.
    #[expect(
        clippy::result_large_err,
        reason = "a refusal hands the box back by value, as the retirement of a box does"
    )]
    pub fn new(config: OwnerConfig, outbox: Outbox) -> Result<Self, OwnerRefused> {
        Self::with_exchanges(config, config.max_exchanges, outbox)
    }

    /// `Self::new`, with the places of `exchanges` exchanges:
    /// `max_exchanges` then bounds the volatile QoS 0 deliveries alone.
    #[expect(
        clippy::result_large_err,
        reason = "a refusal hands the box back by value, matching Owner::new"
    )]
    fn with_exchanges(
        config: OwnerConfig,
        exchanges: NonZeroU32,
        outbox: Outbox,
    ) -> Result<Self, OwnerRefused> {
        if outbox.capacity() < MAX_TRANSITION_SLOTS {
            let reason = OwnerRefusal::BoxTooSmall {
                capacity: outbox.capacity(),
                needed: MAX_TRANSITION_SLOTS,
            };
            return Err(OwnerRefused { outbox, reason });
        }
        let id = outbox.id();
        let credit = Credits::new(
            config.payload_bytes,
            ExchangeSlots::new(u64::from(exchanges.get())),
        );
        let (operations, connections) = (config.retained_operations, config.remembered_connections);
        let tables = (|| {
            Ok::<_, OwnerRefusal>((
                reserved(
                    "max_routes",
                    config.max_routes,
                    size_of::<Route>(),
                    table(config.max_routes),
                )?,
                reserved(
                    "max_sessions",
                    config.max_sessions,
                    size_of::<Session>(),
                    table(config.max_sessions),
                )?,
                reserved(
                    "max_exchanges",
                    exchanges,
                    BoundedSlab::<Slot>::ROW,
                    slab(exchanges),
                )?,
                reserved(
                    "max_exchanges",
                    exchanges,
                    LeaseTable::ROW,
                    LeaseTable::new(config.account, credit, exchanges),
                )?,
                reserved(
                    "retained_operations",
                    operations,
                    size_of::<Finished>(),
                    ring(operations),
                )?,
                reserved(
                    "remembered_connections",
                    connections,
                    size_of::<ConnectionGeneration>(),
                    ring(connections),
                )?,
                pubsub::State::new(config)?,
                reserved(
                    "receipts",
                    NonZeroU32::MIN,
                    size_of::<receipts::State>(),
                    receipts::State::new(crate::contract::receipts::ReceiptOrigin {
                        incarnation: id.incarnation(),
                        epoch: id.epoch(),
                        owner: id.owner(),
                    }),
                )?,
            ))
        })();
        let (routes, sessions, slots, leases, finished, closed, pubsub, receipts) = match tables {
            Ok(tables) => tables,
            Err(reason) => return Err(OwnerRefused { outbox, reason }),
        };
        let max_sessions = entries(config.max_sessions);
        let max_exchanges = entries(exchanges);
        let operations = (id.incarnation(), id.epoch(), id.owner());
        Ok(Self {
            id: id.owner(),
            incarnation: id.incarnation(),
            epoch: id.epoch(),
            revision: Revision::new(0),
            counters: Counters::new(id.epoch()),
            recovery: Some(RecoveryOrder::new()),
            recovered: recovery_index::RecoveryIndex::default(),
            epoch_recovered: false,
            limits: None,
            route_revision: None,
            routes,
            route_index: routing::RouteIndex::new(config.filter_key, entries(config.max_routes)),
            route_by_key: BTreeMap::new(),
            sessions,
            session_by_id: SegmentedMap::with_limit(max_sessions),
            session_by_client: BTreeMap::new(),
            session_by_conn: SegmentedMap::with_limit(max_sessions),
            rebound: None,
            new_broker_readers: None,
            slots,
            slot_by_key: SegmentedMap::with_limit(max_exchanges),
            slot_by_op: ScopedSeqMap::with_scope(operations, max_exchanges),
            slot_by_deadline: SeqMap::with_limit(max_exchanges),
            slot_by_effect: ScopedSeqMap::with_scope((id.epoch(), id.owner()), max_exchanges),
            slots_by_session: SegmentedMap::with_limit(max_sessions),
            slots_by_closing: SegmentedMap::with_limit(max_exchanges),
            work: alloc::boxed::Box::new(crate::work::Unobserved),
            held_answers: 0,
            unanswered_slots: 0,
            unanswered_admissions: 0,
            messages_most: usize::MAX,
            last_observed_puback_ignored: false,
            last_step_may_unblock_work: true,
            last_step_absorbed: false,
            last_inline_ready_target: None,
            last_inline_ready_extra: alloc::vec::Vec::new(),
            session_qos2_exchanges: usize::try_from(config.session_qos2_exchanges.get())
                .unwrap_or(usize::MAX),
            release_retry_slots: BTreeSet::new(),
            release_requested_slots: BTreeSet::new(),
            release_cursor: 0,
            retired_slots: BTreeSet::new(),
            leases,
            finished,
            finished_by_op: (config.retained_operations.get() > 256)
                .then(|| ScopedSeqMap::with_scope(operations, entries(config.retained_operations))),
            closed,
            closed_set: BTreeSet::new(),
            resolution_delay: config.resolution_delay,
            open_resolution_delay: config.resolution_delay,
            persist_answered_on_accept: false,
            resolution_room: ResolutionRoom::UNBOUNDED,
            persist_room: PersistRoom::UNBOUNDED,
            reply_room: ReplyRoom::UNBOUNDED,
            page_reads_admitted: true,
            page_reads_wait: false,
            qos0_lack: None,
            last_step_page_refused: false,
            last_page_read: None,
            pubsub,
            replays: replays::Replays::default(),
            receipts,
            wills: will::State::new(),
            lifecycle: alloc::vec::Vec::new(),
            fenced_ends: alloc::vec::Vec::new(),
            lifecycle_barrier: LifecycleBarrier::Down,
            lifecycle_enabled: false,
            inline_claim_enabled: false,
            delegated_deliveries: false,
            delegated_inline_by_op: ScopedSeqMap::with_scope(operations, max_exchanges),
            delegated_inline_by_session: SegmentedMap::with_limit(max_sessions),
            delegated_inline_unknown: SegmentedSet::with_limit(max_exchanges),
            scan_fences: SegmentedSet::with_limit(max_sessions),
            last_delegated_committed: None,
            last_delegated_rejected: None,
            last_delegated_qos0: None,
            last_finished_delivery: None,
            non_inline_targets_by_op: ScopedSeqMap::with_scope(operations, max_exchanges),
            wide_admissions: 0,
            wide_commands: 0,
            wide_place: WidePlace::Anyone,
            queue: queue_bound::QueueBound::new(max_sessions, max_exchanges),
            qos0_queues: qos0_queue::Qos0Queues::new(max_exchanges),
            message_now: None,
            release_continuation: None,
            release_continuations_started: false,
            receipt_priority_dispatched: None,
            lifecycle_dispatch_dirty: false,
            scratch_effects: Some(alloc::boxed::Box::new(Effects::empty())),
            outbox,
        })
    }

    /// Enables retained publication and session-lifecycle admission paths on an
    /// owner whose sessions were pre-installed from a fixture rather than opened
    /// via `Input::OpenSession`.
    pub fn enable_session_lifecycle(&mut self) {
        self.lifecycle_enabled = true;
    }

    /// Enables atomic online admission + claim (`Recipe::ClaimedPublication`)
    /// when a live publication targets a single caught-up online subscriber.
    pub fn enable_inline_claims(&mut self) {
        self.inline_claim_enabled = true;
    }

    /// Sets the delay after which an unanswered session open gets its one
    /// prompt resolution (ADR 0071). Defaults to `OwnerConfig::resolution_delay`.
    pub fn set_open_resolution_delay(&mut self, delay: LogicalDuration) {
        self.open_resolution_delay = delay;
    }

    /// Sets the adapter's room for the answers of lifecycle resolutions,
    /// before a step that may ask for one: a resolution is emitted only with
    /// room for its answer, so that none waits in the box for room that only
    /// later effects of the box can return.
    pub fn set_resolution_room(&mut self, room: ResolutionRoom) {
        self.resolution_room = room;
    }

    /// Sets the adapter's room for the `Persist`s of lifecycle operations,
    /// before a step that may emit one: such a `Persist` is emitted only with
    /// room for its answer, so that none waits in the box for room that only
    /// later effects of the box can return.
    pub fn set_persist_room(&mut self, room: PersistRoom) {
        self.persist_room = room;
    }

    /// Sets the adapter's room for the answers its business lane keeps
    /// (business `Persist`s, resolutions, Will reads), before a step: such
    /// an effect is emitted only with room for its answer, so that none
    /// waits in the box for room that only later effects of the box can
    /// return.
    #[inline]
    pub fn set_reply_room(&mut self, room: ReplyRoom) {
        self.reply_room = room;
    }

    /// The box of the owner. It is always present: a renewal replaces it
    /// in place, and a refused renewal keeps it (review R2).
    #[must_use]
    pub fn outbox(&self) -> &Outbox {
        &self.outbox
    }

    /// Hands effects to `sink` with the receipt and lifecycle control lanes.
    /// A transport refusal preserves write order on its generation. A command
    /// that the store refuses holds what waits for the store, and nothing else.
    /// The command that ends a session stays while it waits for the store's
    /// first answers (`command_waits`), and holds nothing.
    pub fn dispatch(&mut self, sink: &mut dyn EffectSink) -> DispatchReport {
        if self.outbox.is_empty() {
            return DispatchReport::default();
        }
        let priority = self.receipts.priority().and_then(|key| {
            if !self.outbox.has_receipt_control() && self.receipt_priority_dispatched == Some(key) {
                return None;
            }
            let report = self.outbox.dispatch_receipt_controls(sink, key.0, key.1);
            if report.blocked.is_none() {
                self.receipt_priority_dispatched = Some(key);
            }
            Some(report)
        });
        self.release_held_commands();
        let lifecycle = if self.lifecycle_enabled {
            if !self.outbox.has_session_control()
                && (self.lifecycle.is_empty() || !self.lifecycle_dispatch_dirty)
            {
                None
            } else {
                let flights = &self.lifecycle;
                let report = self.outbox.dispatch_session_controls_matching(
                    sink,
                    !flights.is_empty(),
                    |op| flights.iter().any(|f| f.in_flight.operation == op),
                    |token| {
                        flights
                            .iter()
                            .find(|f| f.in_flight.deadline() == Some(token))
                            .map(|f| f.in_flight.operation)
                    },
                    |op| {
                        flights
                            .iter()
                            .any(|f| f.held && f.in_flight.operation == op)
                    },
                );
                if report.blocked.is_none() {
                    self.lifecycle_dispatch_dirty = false;
                }
                Some(report)
            }
        } else {
            None
        };
        let blocked = lifecycle.as_ref().and_then(|control| control.blocked);
        let mut report = if blocked.is_some() {
            DispatchReport {
                blocked,
                ..self.outbox.dispatch_past_the_store(sink)
            }
        } else if self.lifecycle.iter().any(|flight| flight.held) {
            let flights = &self.lifecycle;
            self.outbox.dispatch_beside(sink, |effect| match effect {
                Effect::Persist { command } => {
                    let operation = command.recipe.operation();
                    flights
                        .iter()
                        .any(|f| f.held && f.in_flight.operation == operation)
                }
                Effect::ArmDeadline { token, .. } => flights
                    .iter()
                    .any(|f| f.held && f.in_flight.deadline() == Some(*token)),
                _ => false,
            })
        } else {
            self.outbox.dispatch(sink)
        };
        if let Some(control) = lifecycle {
            report.accepted += control.accepted;
        }
        if let Some(priority) = priority {
            report.accepted += priority.accepted;
        }
        report
    }

    /// Replaces the box of the owner under `authority` by a new one for
    /// the same identity, at once (ADR 0009, review R2): the owner keeps a
    /// box and its identity stays taken throughout. The counters and the
    /// state of the owner are kept. On any refusal the owner keeps its box
    /// and the authority is unchanged; the replacement is refused while an
    /// effect waits or a reservation lives.
    pub fn renew_box(
        &mut self,
        authority: &mut OwnerAuthority,
        capacity: NonZeroUsize,
        max_reservations: NonZeroU32,
    ) -> Result<(), RenewRefused> {
        if authority.incarnation() != self.incarnation || authority.epoch() != self.epoch {
            return Err(RenewRefused::ForeignAuthority);
        }
        let needed = MAX_TRANSITION_SLOTS + if self.receipts.enabled { 2 } else { 0 };
        if capacity.get() < needed {
            return Err(RenewRefused::BoxTooSmall {
                capacity: capacity.get(),
                needed,
            });
        }
        authority
            .replace_outbox(&mut self.outbox, capacity, max_reservations)
            .map_err(|refusal| match refusal {
                ReplaceRefusal::Retire(reason) => RenewRefused::Retire(reason),
                ReplaceRefusal::Create(reason) => RenewRefused::Create(reason),
            })?;
        self.receipt_priority_dispatched = None;
        self.lifecycle_dispatch_dirty = !self.lifecycle.is_empty();
        Ok(())
    }

    /// The owner.
    #[must_use]
    pub fn id(&self) -> LogicalOwnerId {
        self.id
    }

    /// The revision of the state: the number of transitions applied.
    #[must_use]
    pub fn revision(&self) -> Revision {
        self.revision
    }

    /// Whether the inventory of the recovery is still open.
    #[must_use]
    pub fn is_recovering(&self) -> bool {
        self.recovery.is_some()
    }

    /// The current connection of a session, if the owner holds the
    /// session and it has one.
    #[must_use]
    pub fn connection_of(&self, session: SessionId) -> Option<ConnectionGeneration> {
        self.session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .and_then(|held| held.connection)
    }

    /// Whether the settings of `connection` were applied, and not yet its
    /// close: before them the owner knows nothing of it.
    #[must_use]
    pub fn knows_connection(&self, connection: ConnectionGeneration) -> bool {
        self.pubsub.connection(connection).is_some()
    }

    /// The session bound to `connection`, if any, in O(log S).
    #[must_use]
    pub fn session_for_connection(&self, connection: ConnectionGeneration) -> Option<SessionId> {
        self.session_by_conn
            .get(&connection)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .map(|held| held.id)
    }

    /// Every session that has a connection, with that connection: what
    /// [`Owner::connection_of`] answers for each of them, in one pass.
    pub fn connections(&self) -> impl Iterator<Item = (SessionId, ConnectionGeneration)> + '_ {
        self.session_by_conn
            .iter()
            .filter_map(|(&connection, &idx)| {
                self.sessions
                    .as_slice()
                    .get(idx)
                    .map(|held| (held.id, connection))
            })
    }

    /// Keeps from now on the connections bound to a session or unbound
    /// from one, for [`Owner::take_rebound`].
    pub fn watch_bindings(&mut self) {
        self.rebound.get_or_insert_default();
    }

    /// Moves to `into`, in the order they came, the connections bound to a
    /// session or unbound from one since the last call: what
    /// [`Owner::connection_of`] answers can differ for their sessions only.
    pub fn take_rebound(&mut self, into: &mut alloc::vec::Vec<ConnectionKey>) {
        if let Some(rebound) = self.rebound.as_mut() {
            into.append(rebound);
        }
    }

    /// `connection` was bound to `session`, or unbound from it.
    fn note_rebound(&mut self, session: SessionId, generation: ConnectionGeneration) {
        if let Some(rebound) = self.rebound.as_mut() {
            rebound.push(ConnectionKey {
                session,
                generation,
            });
        }
    }

    fn is_closed(&self, connection: ConnectionGeneration) -> bool {
        self.closed_set.contains(&connection)
    }

    fn remember_closed(&mut self, connection: ConnectionGeneration) -> Result<(), CoreFault> {
        if self.closed.len() == self.closed.capacity()
            && let Some(evicted) = self.closed.pop_front()
            && !self.closed.iter().any(|&g| g == evicted)
        {
            self.closed_set.remove(&evicted);
        }
        self.closed
            .try_push_back(connection)
            .map_err(|_| CoreFault::ReservationOverrun)?;
        self.closed_set.insert(connection);
        Ok(())
    }

    fn remember_finished(&mut self, item: Finished) -> Result<(), CoreFault> {
        let Some(index) = self.finished_by_op.as_mut() else {
            if self.finished.len() == self.finished.capacity() {
                let _ = self.finished.pop_front();
            }
            return self
                .finished
                .try_push_back(item)
                .map_err(|_| CoreFault::ReservationOverrun);
        };
        if self.finished.len() == self.finished.capacity()
            && let Some(evicted) = self.finished.pop_front()
            && let Some((_, count)) = index.get_mut(&evicted.operation)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                index.remove(&evicted.operation);
            }
        }
        let op = item.operation;
        self.finished
            .try_push_back(item.clone())
            .map_err(|_| CoreFault::ReservationOverrun)?;
        match index.get_mut(&op) {
            Some((stored, count)) => {
                *stored = item;
                *count = count.saturating_add(1);
            }
            None => {
                index.insert(op, (item, 1));
            }
        }
        Ok(())
    }

    fn index_session(&mut self, index: usize) {
        let session = &self.sessions.as_slice()[index];
        self.session_by_id.insert(session.id, index);
        self.session_by_client
            .insert(session.client_id.clone(), index);
        let session_id = session.id;
        if let Some(conn) = session.connection {
            self.session_by_conn.insert(conn, index);
            self.note_rebound(session_id, conn);
            self.bind_acks(index, conn);
        }
    }

    fn unindex_session(&mut self, index: usize) {
        let session = &self.sessions.as_slice()[index];
        self.session_by_id.remove(&session.id);
        self.session_by_client.remove(&session.client_id);
        let session_id = session.id;
        if let Some(conn) = session.connection {
            self.session_by_conn.remove(&conn);
            self.note_rebound(session_id, conn);
            self.unbind_acks(index, conn);
        }
    }

    fn push_session(&mut self, session: Session) -> Result<(), CoreFault> {
        let index = self.sessions.len();
        self.sessions
            .try_push(session)
            .map_err(|_| CoreFault::StalePlan)?;
        self.index_session(index);
        Ok(())
    }

    fn replace_session(&mut self, index: usize, session: Session) -> Result<(), CoreFault> {
        if index >= self.sessions.len() {
            return Err(CoreFault::StalePlan);
        }
        self.unindex_session(index);
        self.sessions.as_mut_slice()[index] = session;
        self.index_session(index);
        Ok(())
    }

    fn set_session_connection(
        &mut self,
        index: usize,
        connection: Option<ConnectionGeneration>,
    ) -> Result<(), CoreFault> {
        let held = self
            .sessions
            .as_mut_slice()
            .get_mut(index)
            .ok_or(CoreFault::StalePlan)?;
        let session = held.id;
        let replaced = held.connection.filter(|old| Some(*old) != connection);
        let unbound = held.connection;
        if let Some(old) = unbound {
            self.session_by_conn.remove(&old);
        }
        held.connection = connection;
        if let Some(old) = unbound {
            self.note_rebound(session, old);
            self.unbind_acks(index, old);
        }
        if let Some(old) = replaced {
            self.keep_discovery_of(session, old);
            // What it held goes with it, but for a message whose store has not
            // answered yet: the next one reads it back.
            self.pubsub.deliveries.evict_session(session, None, 0);
        }
        if let Some(new) = connection {
            self.session_by_conn.insert(new, index);
            self.note_rebound(session, new);
            self.bind_acks(index, new);
            self.hand_discovery_owed(session);
        }
        Ok(())
    }

    fn remove_session_at(&mut self, index: usize) -> Result<Session, CoreFault> {
        let last = self
            .sessions
            .len()
            .checked_sub(1)
            .ok_or(CoreFault::StalePlan)?;
        if index > last {
            return Err(CoreFault::StalePlan);
        }
        self.unindex_session(index);
        if index != last {
            self.sessions.as_mut_slice().swap(index, last);
        }
        let removed = self.sessions.pop().ok_or(CoreFault::StalePlan)?;
        self.pubsub.drop_session_cache(removed.id);
        self.pubsub.discovery_owed.remove(&removed.id);
        self.replays.forget(removed.id);
        self.pubsub.qos0_holds.remove(&removed.id);
        if index != last {
            self.moved_session(index);
        }
        Ok(removed)
    }

    /// `session` has ended, or ends: its set of exchanges goes with the last of
    /// them.
    fn forget_empty_set(&mut self, session: SessionId) {
        if self
            .slots_by_session
            .get(&session)
            .is_some_and(UnorderedIndexSet::is_empty)
        {
            self.slots_by_session.remove(&session);
        }
    }

    /// The session now at `index` was moved there from another row of the
    /// table: its indexes name its new row. Its binding does not change,
    /// and neither does anything indexed under it.
    fn moved_session(&mut self, index: usize) {
        let session = &self.sessions.as_slice()[index];
        self.session_by_id.insert(session.id, index);
        if let Some(row) = self.session_by_client.get_mut(&session.client_id) {
            *row = index;
        }
        if let Some(conn) = session.connection {
            self.session_by_conn.insert(conn, index);
        }
    }

    /// Whether the store has said nothing yet of a command that names the
    /// routes: a message, a Will. Or a subscription change has no last answer.
    fn has_pending_route_admissions(&self) -> bool {
        self.unanswered_admissions > 0
            || self.pubsub.retained.any_unanswered()
            || !self.pubsub.changes.is_empty()
            || self.wills.awaits_first_answer()
    }

    /// Whether the store has said nothing yet of a message that `session`
    /// published. Its command names the session.
    fn messages_unanswered(&self, session: SessionId) -> bool {
        self.pubsub.retained.any_unanswered_of(session)
            || self.slots_by_session.get(&session).is_some_and(|slots| {
                slots.iter().any(|index| {
                    matches!(
                        &self.slots[index].state,
                        SlotState::AdmissionPending(in_flight, _) if !in_flight.store_answered
                    )
                })
            })
    }

    /// Whether a live session command removes routes. What names them waits
    /// for its answer.
    #[must_use]
    pub fn lifecycle_mutates_routes(&self) -> bool {
        self.lifecycle.iter().any(|flight| flight.mutates_routes)
    }

    /// Where the slot at `index` is listed for the close that ends it:
    /// in the `acks` of its own session when it is a PUBACK awaited on the
    /// generation bound to that session, under the generation in
    /// `slots_by_closing` otherwise. `None` when no close ends it.
    #[inline]
    fn closing_place(&self, index: usize) -> Option<ClosingPlace> {
        let slot = self.slots.get(index)?;
        let generation = slot.closed_by()?;
        if slot.ack_pending_on().is_some()
            && let Some(row) = self.session_of(generation)
            && self.sessions.as_slice()[row].id == slot.session
        {
            return Some(ClosingPlace::Session(row));
        }
        Some(ClosingPlace::Listed(generation))
    }

    /// Enters the slot at `index` where the close that ends it finds it.
    fn index_closing(&mut self, index: usize) {
        match self.closing_place(index) {
            Some(ClosingPlace::Session(row)) => {
                self.sessions.as_mut_slice()[row].acks.insert(index);
            }
            Some(ClosingPlace::Listed(generation)) => {
                self.slots_by_closing
                    .get_or_insert_default(generation)
                    .insert(index);
            }
            None => {}
        }
    }

    fn unindex_closing(&mut self, index: usize) {
        match self.closing_place(index) {
            Some(ClosingPlace::Session(row)) => {
                self.sessions.as_mut_slice()[row].acks.remove(&index);
            }
            Some(ClosingPlace::Listed(generation)) => {
                if let Some(set) = self.slots_by_closing.get_mut(&generation) {
                    set.remove(&index);
                    if set.is_empty() {
                        self.slots_by_closing.remove(&generation);
                    }
                }
            }
            None => {}
        }
    }

    /// `generation` is now bound to the session at `row`: that session's
    /// PUBACKs awaited on it leave `slots_by_closing` for its `acks`. Only
    /// the slots listed under the generation are examined.
    fn bind_acks(&mut self, row: usize, generation: ConnectionGeneration) {
        let Some(listed) = self.slots_by_closing.get_mut(&generation) else {
            return;
        };
        self.work
            .note(crate::work::Work::BindingSlotExamined, listed.len());
        let id = self.sessions.as_slice()[row].id;
        let slots = &self.slots;
        let adopted = listed.take_where(|index| {
            slots
                .get(index)
                .is_some_and(|slot| slot.session == id && slot.ack_pending_on() == Some(generation))
        });
        if adopted.is_empty() {
            return;
        }
        if listed.is_empty() {
            self.slots_by_closing.remove(&generation);
        }
        // The adopted ones were counted where they were listed.
        let adopted_count = adopted.len();
        let visited = self.sessions.as_mut_slice()[row].acks.merge(adopted);
        self.work.note(
            crate::work::Work::BindingSlotExamined,
            visited - adopted_count,
        );
    }

    /// `generation` is no longer bound to the session at `row`: the
    /// PUBACKs that session awaited on it go to `slots_by_closing`.
    fn unbind_acks(&mut self, row: usize, generation: ConnectionGeneration) {
        let acks = core::mem::take(&mut self.sessions.as_mut_slice()[row].acks);
        if acks.is_empty() {
            return;
        }
        let visited = self
            .slots_by_closing
            .get_or_insert_default(generation)
            .merge(acks);
        self.work
            .note(crate::work::Work::BindingSlotExamined, visited);
    }

    /// The exchanges the close of `connection` ends, in slot order, taken
    /// from where they are listed: under the generation in
    /// `slots_by_closing`, and in the `acks` of the session it is bound
    /// to. No other exchange is examined. `None` when there is none.
    fn closing_slots(&mut self, connection: ConnectionGeneration) -> Option<SmallIndexSet> {
        let mut candidates = self.slots_by_closing.remove(&connection);
        let mut examined = candidates.as_ref().map_or(0, SmallIndexSet::len);
        if let Some(row) = self.session_of(connection) {
            let acks = core::mem::take(&mut self.sessions.as_mut_slice()[row].acks);
            examined += acks.len();
            match candidates.as_mut() {
                _ if acks.is_empty() => {}
                None => candidates = Some(acks),
                Some(listed) => {
                    listed.merge(acks);
                }
            }
        }
        self.work.note(crate::work::Work::ClosedSlot, examined);
        candidates
    }

    fn index_slot_state(&mut self, index: usize) {
        self.index_closing(index);
        let slot = &self.slots[index];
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
                self.unanswered_slots += 1;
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
                self.unanswered_slots += 1;
            }
            SlotState::AwaitPubrel => {}
        }
    }

    fn unindex_slot_state(&mut self, index: usize) {
        self.unindex_closing(index);
        let slot = &self.slots[index];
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
                self.unanswered_slots = self.unanswered_slots.saturating_sub(1);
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
                self.unanswered_slots = self.unanswered_slots.saturating_sub(1);
            }
            SlotState::AwaitPubrel => {}
        }
    }

    fn index_slot(&mut self, index: usize) {
        let session = self.slots[index].session;
        self.slots_by_session
            .get_or_insert_default(session)
            .insert(index);
        self.index_slot_state(index);
    }

    fn unindex_slot(&mut self, index: usize) {
        let session = self.slots[index].session;
        if let Some(set) = self.slots_by_session.get_mut(&session) {
            set.remove(&index);
        }
        if self.slots[index].retired {
            self.retired_slots.remove(&index);
            self.forget_empty_set(session);
        }
        self.unindex_slot_state(index);
    }

    /// Adds the slot `make` builds, in its place of the table.
    fn push_slot(&mut self, make: impl FnOnce() -> Slot) -> Result<(), CoreFault> {
        let index = self
            .slots
            .insert_with(make)
            .map_err(|_| CoreFault::StalePlan)?;
        self.index_slot(index);
        Ok(())
    }

    /// Removes the slot at `index` and returns its admission, the one field
    /// its callers keep; the rest of the row is dropped in place.
    fn remove_slot_at(&mut self, index: usize) -> Result<Option<Finished>, CoreFault> {
        if self.slots.get(index).is_none() {
            return Err(CoreFault::StalePlan);
        }
        self.unindex_slot(index);
        let admission = self.slots[index].admission.take();
        self.slots.discard(index);
        Ok(admission)
    }

    /// The exchange the session holds under this Packet Identifier, and
    /// its state; `None` is the `Absent` of the registry.
    #[must_use]
    pub fn exchange(
        &self,
        session: SessionId,
        packet_id: InboundPacketId,
    ) -> Option<(ExchangeId, ExchangePhase)> {
        let slot = self.slots.get(self.slot_of(session, packet_id)?)?;
        let phase = match slot.state {
            SlotState::AdmissionPending(..) => ExchangePhase::AdmissionPending,
            SlotState::AwaitPubrel => ExchangePhase::AwaitPubrel,
            SlotState::ReleaseRequested => ExchangePhase::ReleaseRequested,
            SlotState::ReleasePending(_) | SlotState::ReleaseRetry(_) => {
                ExchangePhase::ReleasePending
            }
            SlotState::AnswerHeld { .. } => ExchangePhase::AnswerHeld,
            SlotState::AckPending { .. } => return None,
        };
        Some((slot.exchange, phase))
    }

    /// The stored fields of the exchange the session holds under this Packet
    /// Identifier, as they are: data for an external checker, with no
    /// judgement. Unlike [`Self::exchange`] it keeps apart the states that
    /// phase merges (a held answer sent again or not, a fenced release kept
    /// for its reissue) and names the operation a pending state waits for.
    /// The product does not read it.
    #[doc(hidden)]
    #[must_use]
    pub fn raw_exchange(
        &self,
        session: SessionId,
        packet_id: InboundPacketId,
    ) -> Option<RawExchange> {
        let slot = self.slots.get(self.slot_of(session, packet_id)?)?;
        let state = match &slot.state {
            SlotState::AdmissionPending(in_flight, _) => RawExchangeState::AdmissionPending {
                operation: in_flight.operation,
                phase: in_flight.phase,
                deadline: in_flight.deadline(),
            },
            SlotState::AwaitPubrel => RawExchangeState::AwaitPubrel,
            SlotState::ReleaseRequested => RawExchangeState::ReleaseRequested,
            SlotState::ReleasePending(in_flight) => RawExchangeState::ReleasePending {
                operation: in_flight.operation,
                phase: in_flight.phase,
                deadline: in_flight.deadline(),
            },
            SlotState::ReleaseRetry(refused) => RawExchangeState::ReleaseRetry {
                refused: refused.operation,
            },
            SlotState::AckPending { .. } => RawExchangeState::AckPending,
            SlotState::AnswerHeld { frame, resent } => RawExchangeState::AnswerHeld {
                resent: *resent,
                refusal: matches!(
                    frame,
                    OutboundFrame::Pubrec { reason, .. } if *reason != AckReason::Success
                ),
            },
        };
        Some(RawExchange {
            exchange: slot.exchange,
            state,
            admission: slot.admission.as_ref().map(|admission| admission.operation),
        })
    }

    /// Whether a PUBREL of `packet_id` on `session` is owed an answer: its
    /// exchange awaits the PUBREL, or holds a PUBREC sent again behind the
    /// answers of earlier publications (a held repeat: the client may
    /// already hold the first one). Not an exchange whose first answer is
    /// not out (its admission unanswered, or its first PUBREC held), one
    /// already released, nor an identifier of no exchange. `exchange`
    /// reports a held repeat and a held first answer alike (`AnswerHeld`).
    #[must_use]
    pub fn awaits_release(&self, session: SessionId, packet_id: InboundPacketId) -> bool {
        self.slot_of(session, packet_id)
            .and_then(|slot| self.slots.get(slot))
            .is_some_and(|slot| {
                matches!(
                    slot.state,
                    SlotState::AwaitPubrel | SlotState::AnswerHeld { resent: true, .. }
                )
            })
    }

    /// Whether a release of an exchange of `session` is unresolved: its
    /// PUBREL recorded and its termination not yet submitted, submitted
    /// and its answer not yet applied, or fenced and owed again. The
    /// logical close of the session's connection, its end and the open of
    /// a session taking it over wait for none to be left. The revocation of
    /// a session (`Input::RevokeSession`) is the one end that does not: a
    /// removed user is out at once. The deadline of a release that was
    /// fenced, or refused behind that end, then gives back its place
    /// (`ended_release_kept_until`).
    #[must_use]
    pub fn releases_unresolved(&self, session: SessionId) -> bool {
        self.slots_by_session.get(&session).is_some_and(|indices| {
            indices.iter().any(|index| {
                matches!(
                    self.slots[index].state,
                    SlotState::ReleaseRequested
                        | SlotState::ReleasePending(_)
                        | SlotState::ReleaseRetry(_)
                )
            })
        })
    }

    /// Whether `token` is the deadline of a release that is kept and whose
    /// session ended meanwhile (`plan_fenced_release_reissue`): its step gives back
    /// the place of the exchange, and no answer of the store says so.
    #[must_use]
    pub fn ended_release_kept_until(&self, token: DeadlineToken) -> bool {
        self.slot_by_deadline.get(&token).is_some_and(|&index| {
            let slot = &self.slots[index];
            slot.retired
                && slot.in_flight().is_some_and(|held| {
                    held.phase == CommandPhase::RejectedCertain && held.deadline() == Some(token)
                })
        })
    }

    /// The exchanges whose PUBREL waits for its termination to be
    /// submitted (`ExchangePhase::ReleaseRequested`).
    #[must_use]
    pub fn releases_requested(&self) -> usize {
        self.release_requested_slots.len()
    }

    /// Whether a requested release needs a wake: one waits and no wake is
    /// outstanding. The adapter then asks for one (`Input::MaintainReceipts`)
    /// once the room, the receipt or the effect slot it waited for may be
    /// back.
    #[must_use]
    pub fn release_wake_owed(&self) -> bool {
        !self.release_requested_slots.is_empty() && self.release_continuation.is_none()
    }

    /// The requested release a wake serves: the first from the slot after
    /// the last one served, in turn, so that each is served within one round.
    fn requested_release(&self) -> Option<usize> {
        self.release_requested_slots
            .range(self.release_cursor..)
            .next()
            .or_else(|| self.release_requested_slots.first())
            .copied()
    }

    /// The invariants of requested releases, checked in test builds after
    /// each transition that records or submits one: the index holds exactly
    /// the exchanges in `ReleaseRequested`, each one a known QoS 2 exchange
    /// with no operation in flight (none was issued before its submission).
    fn requested_releases_consistent(&self) -> bool {
        self.release_requested_slots.iter().all(|&index| {
            self.slots.get(index).is_some_and(|slot| {
                slot.state == SlotState::ReleaseRequested
                    && slot.qos == Qos::ExactlyOnce
                    && slot.in_flight().is_none()
                    && self.slot_by_key.get(&(slot.session, slot.packet_id)) == Some(&index)
            })
        }) && self
            .slots
            .values()
            .filter(|slot| slot.state == SlotState::ReleaseRequested)
            .count()
            == self.release_requested_slots.len()
    }

    /// Whether any inbound exchange currently has an answer held behind an
    /// earlier unanswered PUBLISH on the same connection.
    #[must_use]
    pub fn has_held_answers(&self) -> bool {
        self.held_answers != 0
    }

    /// Whether the last applied transition could have unblocked outbound
    /// pub/sub work (returns `false` only when provably no work became ready).
    #[must_use]
    pub fn last_step_may_unblock_work(&self) -> bool {
        self.last_step_may_unblock_work
    }

    /// Whether the last step absorbed its input: it was applied with
    /// `Change::Nothing`, emitted no effect and recorded nothing else (no
    /// remembered close, release, receipt, claim outcome or drawn
    /// identity), as for a result the owner judged stale, repeated or no
    /// longer retained. Nothing waits on such a step. `false` claims
    /// nothing: a step that changed anything, that was not applied, or that
    /// cannot prove it absorbed its input reads `false`.
    ///
    /// Every step of the owner (`step*`, an empty in-place slot included,
    /// `step_shard_inline_committed`, `step_shard_qos0`) resets it first, so
    /// it describes only the most recent step: a caller reads it before
    /// anything that can step this owner again (ADR 0073).
    ///
    /// ```
    /// use mqttiumd_core::contract::effects::Input;
    /// use mqttiumd_core::contract::step::{StepOutcome, TurnGrant};
    /// use mqttiumd_core::owner::Owner;
    ///
    /// /// Steps `input` and says whether the step absorbed it. The outcome
    /// /// is handed back whole: on `NeedCapacity` or `Exhausted` it holds
    /// /// the input, which the caller keeps to present again.
    /// fn step_judged(owner: &mut Owner, input: Input, grant: TurnGrant) -> (StepOutcome, bool) {
    ///     let outcome = owner.step(input, grant);
    ///     // Read at once, before anything can step the owner again.
    ///     let absorbed = owner.last_step_absorbed();
    ///     (outcome, absorbed)
    /// }
    ///
    /// /// Only an applied step that was not absorbed may move work on.
    /// fn moves_work(judged: &(StepOutcome, bool)) -> bool {
    ///     matches!(judged, (StepOutcome::Applied { .. }, false))
    /// }
    /// ```
    #[must_use]
    pub fn last_step_absorbed(&self) -> bool {
        self.last_step_absorbed
    }

    /// First session the last step may have made ready: a target of an
    /// inline-claimed admission resolved, or a session whose window or
    /// queue the step changed (a row finished, refused, requeued, expired
    /// by the sweep or evicted by the clock) and which still has work. An
    /// adapter wakes every session named here and in
    /// [`Self::last_inline_ready_extra`], read right after the step
    /// (ADR 0073): no periodic scan finds one it missed.
    #[must_use]
    pub fn last_inline_ready_target(&self) -> Option<SessionId> {
        self.last_inline_ready_target
    }

    /// The other sessions (beyond [`Self::last_inline_ready_target`]) the
    /// last step may have made ready, each named once.
    #[must_use]
    pub fn last_inline_ready_extra(&self) -> &[SessionId] {
        &self.last_inline_ready_extra
    }

    /// Names `session` among the targets of this step whose work may have
    /// become ready, unless it is already named; the step may unblock work.
    fn push_ready_target_once(&mut self, session: SessionId) {
        if self.last_inline_ready_target == Some(session)
            || self.last_inline_ready_extra.contains(&session)
        {
            return;
        }
        self.push_inline_ready_target(session);
        self.last_step_may_unblock_work = true;
    }

    fn push_inline_ready_target(&mut self, session: SessionId) {
        if self.last_inline_ready_target.is_none() {
            self.last_inline_ready_target = Some(session);
        } else {
            self.last_inline_ready_extra.push(session);
        }
    }

    /// Whether the owner's effect outbox is currently empty.
    #[must_use]
    pub fn outbox_is_empty(&self) -> bool {
        self.outbox.is_empty()
    }

    /// Whether the last applied `Input::ObservedPuback` did not match any
    /// current delivery occurrence on its connection.
    #[must_use]
    pub fn last_observed_puback_ignored(&self) -> bool {
        self.last_observed_puback_ignored
    }

    /// States, for the run, that the store adapter answers every `Persist`
    /// of a business command (not a session lifecycle command) when
    /// it accepts it, before any later input of this owner. The owner then
    /// arms no deadline for such a `Persist`: none could fire before its
    /// answer. An answer that leaves the outcome unknown arms one.
    pub fn set_persist_answered_on_accept(&mut self, answered: bool) {
        self.persist_answered_on_accept = answered;
    }

    #[doc(hidden)]
    pub fn persist_answered_on_accept(&self) -> bool {
        self.persist_answered_on_accept
    }

    /// States whether a step may emit a read of a session's stored work
    /// (`Effect::LoadWork`): the adapter admits the read before it exists,
    /// having reserved the room of its page. Admitted until stated
    /// otherwise. A step whose plan selects such a read while none is
    /// admitted hands its input back whole, before any effect is
    /// published or the read correlated (`Self::last_step_page_refused`);
    /// work the same input finds first (a finish, a claim, a frame) is
    /// planned as usual.
    pub fn set_page_reads_admitted(&mut self, admitted: bool) {
        self.page_reads_admitted = admitted;
    }

    /// States whether sessions wait to read stored work. While they do, no
    /// message is claimed with its admission: it would take the room they
    /// wait for. It is stored, and its session reads it after them.
    pub fn set_page_reads_wait(&mut self, wait: bool) {
        self.page_reads_wait = wait;
    }

    /// Whether a session may wait for the room of messages that are written: it
    /// has something to read, and between two steps no read in flight, though
    /// its window is not full. A report that a message was written may be left
    /// unread otherwise, until the adapter has another reason to look. Past
    /// `UNREAD_LOOK` such sessions, one of them is said to wait.
    #[must_use]
    pub fn reads_may_wait(&self) -> bool {
        let mut unread = self.pubsub.connections.unread();
        unread.len() > UNREAD_LOOK
            || unread.any(|c| self.pubsub.active(c.generation) < usize::from(c.receive_maximum))
    }

    /// Whether the last step handed its input back because the read of
    /// stored work it selected was not admitted
    /// (`Self::set_page_reads_admitted`), or found no room for its page
    /// (`Resource::PayloadBytes`, with the bytes it takes). Read right after
    /// the step.
    #[must_use]
    pub fn last_step_page_refused(&self) -> bool {
        self.last_step_page_refused
    }

    /// The read of stored work the last step emitted, if any: the effect
    /// of its `LoadWork`, whose page the adapter has reserved room for.
    /// Read right after the step.
    #[must_use]
    pub fn last_page_read(&self) -> Option<EffectId> {
        self.last_page_read
    }

    fn new_draft(&mut self) -> Draft {
        let effects = self
            .scratch_effects
            .take()
            .unwrap_or_else(|| alloc::boxed::Box::new(Effects::empty()));
        Draft {
            epoch: self.epoch,
            owner: self.id,
            counters: self.counters,
            effects,
            progress: Progress::Complete,
            closed: None,
            closed_continuation: None,
            receipt_issued: None,
            receipt_consumed: None,
            released: None,
            inline_outcome: None,
            delegated_inline_resolved: None,
            non_inline_resolved: None,
            queue_resolved: None,
            queue_planned: None,
            page_refused: false,
            changes_awaited: false,
            qos0_queues: None,
        }
    }

    fn return_scratch_effects(&mut self, mut effects: alloc::boxed::Box<Effects>) {
        if effects.count != 0 {
            effects.clear();
        }
        effects.pubrel = None;
        self.scratch_effects = Some(effects);
    }

    /// Applies `input` entirely, or hands it back intact (DEM-006).
    ///
    /// A refusal keeps the input, the state, the identity counters, the
    /// account, the reservations held and the content of the box as they
    /// were.
    pub fn step(&mut self, input: Input, grant: TurnGrant) -> StepOutcome {
        let mut slot = Some(input);
        let (result, _) =
            self.step_in_place_with_sink_and_oracle::<dyn EffectSink>(&mut slot, grant, None, None);
        result.into_outcome(&mut slot)
    }

    /// In-place variant of [`Self::step`]: avoids moving the input or returning
    /// it inside a large `StepOutcome`. On `NeedCapacity`/`Exhausted`, `input`
    /// remains `Some(...)`.
    pub fn step_in_place(&mut self, input: &mut Option<Input>, grant: TurnGrant) -> StepResult {
        self.step_in_place_with_sink_and_oracle::<dyn EffectSink>(input, grant, None, None)
            .0
    }

    /// Applies `input` and, when the outbox is empty and has no live
    /// reservations, dispatches the transition's effects straight into `sink`
    /// without passing them through the outbox queue. Refused effects fall back
    /// into the outbox in exact FIFO order.
    pub fn step_and_dispatch(
        &mut self,
        input: Input,
        grant: TurnGrant,
        sink: &mut dyn EffectSink,
    ) -> (StepOutcome, usize) {
        let mut slot = Some(input);
        let (result, accepted) =
            self.step_in_place_with_sink_and_oracle(&mut slot, grant, Some(sink), None);
        (result.into_outcome(&mut slot), accepted)
    }

    /// Monomorphized, in-place variant of [`Self::step_and_dispatch`] for
    /// concrete sinks: avoids both vtable dispatch and copying `Input`/`StepOutcome`.
    pub fn step_and_dispatch_in_place<S: EffectSink>(
        &mut self,
        input: &mut Option<Input>,
        grant: TurnGrant,
        sink: &mut S,
    ) -> (StepResult, usize) {
        self.step_in_place_with_sink_and_oracle(input, grant, Some(sink), None)
    }

    pub(super) fn step_with_sink_and_oracle<'o, S: EffectSink + ?Sized>(
        &mut self,
        input: Input,
        grant: TurnGrant,
        sink: Option<&mut S>,
        oracle: Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> (StepOutcome, usize) {
        let mut slot = Some(input);
        let (result, accepted) =
            self.step_in_place_with_sink_and_oracle(&mut slot, grant, sink, oracle);
        (result.into_outcome(&mut slot), accepted)
    }

    pub(super) fn step_in_place_with_sink_and_oracle<'o, S: EffectSink + ?Sized>(
        &mut self,
        input: &mut Option<Input>,
        grant: TurnGrant,
        sink: Option<&mut S>,
        oracle: Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> (StepResult, usize) {
        let mut draft = self.new_draft();
        let outcome = self.step_with_draft(&mut draft, input, grant, sink, oracle);
        self.return_scratch_effects(draft.effects);
        outcome
    }

    fn step_with_draft<'o, S: EffectSink + ?Sized>(
        &mut self,
        draft: &mut Draft,
        input_slot: &mut Option<Input>,
        grant: TurnGrant,
        sink: Option<&mut S>,
        mut oracle: Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> (StepResult, usize) {
        // Every hint describes this step from here on, an empty slot
        // included.
        self.last_observed_puback_ignored = false;
        self.last_step_may_unblock_work = true;
        self.last_step_absorbed = false;
        self.last_step_page_refused = false;
        self.last_page_read = None;
        self.last_inline_ready_target = None;
        if !self.last_inline_ready_extra.is_empty() {
            self.last_inline_ready_extra.clear();
        }
        self.last_finished_delivery = None;
        let Some(input) = input_slot.as_ref() else {
            return (StepResult::Fatal(CoreFault::ImpossibleInput), 0);
        };
        let planned_work = self.cost(input);
        if let Some(missing) = planned_work.checked_sub(grant.work_limit)
            && missing > WorkUnits::ZERO
        {
            return (
                StepResult::NeedCapacity {
                    need: CapacityNeed {
                        resource: Resource::Work,
                        amount: missing.get(),
                        wake: WakeCondition::TurnGranted,
                    },
                    work_used: WorkUnits::ZERO,
                },
                0,
            );
        }
        let stopped = |stop| match stop {
            Stop::Need(need) => StepResult::NeedCapacity {
                need,
                work_used: planned_work,
            },
            Stop::Exhausted(exhaustion) => StepResult::Exhausted {
                exhaustion,
                work_used: planned_work,
            },
            Stop::Fatal(fault) => StepResult::Fatal(fault),
        };
        // The plan reads `&self`: the revision it leads to is the one the
        // apply installs. The change stays where the plan returned it: the
        // checks below read it there, and the apply takes it out once.
        let Ok(revision) = self.revision.checked_next() else {
            return (stopped(Stop::Exhausted(Exhaustion::IdentityCounter)), 0);
        };
        let mut planned = self.plan_change(input, draft, &mut oracle);
        let change = match &mut planned {
            Ok(change) => change,
            Err(stop) => {
                self.last_step_page_refused = draft.page_refused;
                if draft.changes_awaited {
                    self.close_changes();
                }
                return (stopped(*stop), 0);
            }
        };
        if let Some(closed) = draft.closed
            && let Err(stop) = self.plan_closed_qos0(closed, draft)
        {
            Self::rollback_delegated_change(change, &mut oracle);
            return (stopped(stop), 0);
        }
        let cleanup = if draft.closed.is_some() {
            capacity_of(self.slots.capacity())
                .min(32)
                .saturating_mul(3)
                .saturating_add(capacity_of(self.sessions.capacity()).min(16))
                .saturating_add(self.pubsub.close_work())
        } else {
            0
        };
        let work_used = WorkUnits::new(planned_work.get().saturating_add(cleanup));
        if let Some(missing) = work_used.checked_sub(grant.work_limit)
            && missing > WorkUnits::ZERO
        {
            Self::rollback_delegated_change(change, &mut oracle);
            return (
                StepResult::NeedCapacity {
                    need: CapacityNeed {
                        resource: Resource::Work,
                        amount: missing.get(),
                        wake: WakeCondition::TurnGranted,
                    },
                    work_used: planned_work,
                },
                0,
            );
        }
        if self.receipts.enabled
            && !self.receipts.maintenance_input(input)
            && draft.effects.count > 0
            && self.outbox.free_slots() < draft.effects.count.saturating_add(2)
        {
            let need = CapacityNeed {
                resource: Resource::EffectSlots,
                amount: u64::try_from(
                    draft.effects.count.saturating_add(2) - self.outbox.free_slots(),
                )
                .unwrap_or(u64::MAX),
                wake: WakeCondition::EffectAccepted,
            };
            if let Some(requested) = self.pubrel_refused(&Stop::Need(need), draft) {
                *change = requested;
            } else {
                Self::rollback_delegated_change(change, &mut oracle);
                return (
                    StepResult::NeedCapacity {
                        need,
                        work_used: planned_work,
                    },
                    0,
                );
            }
        }
        // A PUBREL planned without room for its answer: its request is
        // recorded once its effects find room, or when the pressure on them
        // is covered too (`records_release`); otherwise it is handed back.
        if let Some(plan) = draft.effects.pubrel
            && plan.waived
        {
            if let Some(slots) = NonZeroUsize::new(draft.effects.count)
                && let Err(refusal) = self.outbox.check_reserve(slots)
                && self.pubrel_reservation_refused(&refusal, draft).is_none()
            {
                return (StepResult::reservation_refused(refusal, planned_work), 0);
            }
            *change = self.release_requested(plan.slot, plan.origin, draft);
        }
        let direct_sink =
            sink.filter(|_| self.outbox.is_empty() && !self.outbox.has_live_reservations());
        let reservation = match (
            NonZeroUsize::new(draft.effects.count),
            direct_sink.is_some(),
        ) {
            (None, _) => None,
            (Some(slots), true) => {
                if let Err(refusal) = self.outbox.check_reserve(slots) {
                    let Some(requested) = self.pubrel_reservation_refused(&refusal, draft) else {
                        Self::rollback_delegated_change(change, &mut oracle);
                        return (StepResult::reservation_refused(refusal, planned_work), 0);
                    };
                    *change = requested;
                }
                None
            }
            (Some(slots), false) => match self.outbox.reserve(slots) {
                Ok(key) => Some(key),
                Err(refusal) => {
                    let Some(requested) = self.pubrel_reservation_refused(&refusal, draft) else {
                        Self::rollback_delegated_change(change, &mut oracle);
                        return (StepResult::reservation_refused(refusal, planned_work), 0);
                    };
                    *change = requested;
                    None
                }
            },
        };
        if matches!(input, Input::ObservedPuback { .. })
            && matches!(change, Change::Nothing)
            && draft.closed.is_none()
        {
            self.last_observed_puback_ignored = true;
        }
        // The delegated batches are those of the last applied step: a
        // refused step above leaves them to be taken.
        self.last_delegated_committed = None;
        self.last_delegated_rejected = None;
        self.last_delegated_qos0 = None;
        let progress = match self.apply_draft(
            draft,
            change,
            revision,
            input_slot,
            reservation,
            direct_sink.is_some(),
            &mut oracle,
        ) {
            Ok(progress) => progress,
            Err(fault) => return (StepResult::Fatal(fault), 0),
        };
        if progress != Progress::ContinuationScheduled {
            *input_slot = None;
        }
        let mut accepted = 0;
        let effect_count = draft.effects.count;
        if effect_count > 0 {
            self.last_step_absorbed = false;
            if let Some(sink) = direct_sink {
                match self
                    .outbox
                    .dispatch_immediate(&mut draft.effects.items[..effect_count], sink)
                {
                    Ok(n) => accepted = n,
                    Err(_) => return (StepResult::Fatal(CoreFault::ReservationOverrun), 0),
                }
            } else if let Some(key) = reservation {
                for slot in &mut draft.effects.items[..effect_count] {
                    if let Some(effect) = slot.take()
                        && self.outbox.publish(key, effect).is_err()
                    {
                        return (StepResult::Fatal(CoreFault::ReservationOverrun), 0);
                    }
                }
            }
            draft.effects.count = 0;
        }
        (
            StepResult::Applied {
                work_used,
                progress,
            },
            accepted,
        )
    }

    /// Writes the QoS 0 emission a committed plan reserved
    /// (`plan_qos0_packet`): the bytes of the PUBLISH move into it.
    fn emit_lent_qos0(
        draft: &mut Draft,
        effect: EffectId,
        connection: ConnectionKey,
        frame: LiveFrame,
        input: &mut Option<Input>,
    ) -> Result<(), CoreFault> {
        let Some(Input::Packet {
            packet:
                InboundPacket::Publish {
                    topic,
                    payload,
                    expiry,
                    properties,
                    ..
                },
            ..
        }) = input.take()
        else {
            return Err(CoreFault::StalePlan);
        };
        let place = draft.effects.items[..draft.effects.count]
            .iter_mut()
            .find(|place| place.is_none())
            .ok_or(CoreFault::StalePlan)?;
        *place = Some(OwnedEffect::new(
            effect,
            Effect::EmitQos0 {
                connection,
                frame: Qos0Frame::Live(frame),
                cause: DeliveryCause::LiveExact,
                retain: false,
                topic,
                payload,
                expiry: expiry.map(alloc::boxed::Box::new),
                properties,
            },
        ));
        Ok(())
    }

    /// Gives the admission's command the `digest` of the PUBLISH and its
    /// payload, which `plan_admission` left to the committed step: moved when
    /// `last` (nothing reads the input after it), shared otherwise.
    fn lend_admitted_payload(
        draft: &mut Draft,
        persist: EffectId,
        input: &mut Option<Input>,
        digest: Option<MessageDigest>,
        last: bool,
    ) -> Result<(), CoreFault> {
        let payload = if last {
            let Some(Input::Packet {
                packet: InboundPacket::Publish { payload, .. },
                ..
            }) = input.take()
            else {
                return Err(CoreFault::StalePlan);
            };
            payload
        } else {
            let Some(Input::Packet {
                packet: InboundPacket::Publish { payload, .. },
                ..
            }) = input.as_ref()
            else {
                return Err(CoreFault::StalePlan);
            };
            payload.clone()
        };
        let place = draft.effects.items[..draft.effects.count]
            .iter_mut()
            .find(|place| place.as_ref().is_some_and(|effect| effect.id() == persist))
            .ok_or(CoreFault::StalePlan)?;
        let Some((id, Effect::Persist { mut command })) = place.take().map(OwnedEffect::into_parts)
        else {
            return Err(CoreFault::StalePlan);
        };
        command.payload = Some(payload);
        command.digest = digest;
        *place = Some(OwnedEffect::new(id, Effect::Persist { command }));
        Ok(())
    }

    /// What the PUBLISH of `input` says.
    fn digest_of(input: &Option<Input>) -> Option<MessageDigest> {
        let Some(Input::Packet {
            packet:
                InboundPacket::Publish {
                    topic,
                    payload,
                    retain,
                    properties,
                    ..
                },
            ..
        }) = input
        else {
            return None;
        };
        let (topic, payload) = (topic.as_slice(), payload.as_slice());
        Some(MessageDigest::new(
            topic,
            payload,
            *retain,
            properties.as_deref(),
        ))
    }

    /// `roll_back_claims`, for the claims of a planned `change` that is not
    /// applied.
    fn rollback_delegated_change<'o>(
        change: &Change,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) {
        match change {
            Change::Admit { inline_claims, .. } => Self::roll_back_claims(oracle, inline_claims),
            Change::Will(change) => {
                if let will::Change::Submit { claims, .. } = &**change {
                    Self::roll_back_claims(oracle, claims);
                }
            }
            _ => {}
        }
    }

    /// The work an input costs: one unit, plus bounded pub/sub table work
    /// when the product profile is enabled. For a recovery page, a bound
    /// of the comparisons its checks make. A fact is compared with the
    /// table it joins: a route with the routes, a session with the
    /// sessions, an exchange with the sessions and the exchanges. The page
    /// that closes the inventory compares every route with every session.
    fn cost(&self, input: &Input) -> WorkUnits {
        if matches!(input, Input::MessageClock { .. }) {
            return WorkUnits::ZERO;
        }
        let Input::Recovery { facts, last } = input else {
            return WorkUnits::new(
                1u64.saturating_add(self.pubsub.work_bound(input))
                    .saturating_add(self.session_work_bound(input))
                    .saturating_add(self.routing_work_bound(input))
                    .saturating_add(self.retained_work_bound(input))
                    .saturating_add(self.receipts.work(input))
                    .saturating_add(self.will_work_bound(input))
                    .saturating_add(
                        if self.receipts.enabled
                            && matches!(input, Input::MaintainReceipts | Input::Continue { .. })
                        {
                            16
                        } else {
                            0
                        },
                    ),
            );
        };
        let routes = capacity_of(self.routes.capacity());
        let sessions = capacity_of(self.sessions.capacity());
        let slots = capacity_of(self.slots.capacity());
        let deliveries = capacity_of(self.pubsub.deliveries.capacity());
        let mut work: u64 = 0;
        for fact in facts.as_slice() {
            let compared = match fact.rank() {
                FactRank::Route => routes,
                FactRank::Session => sessions,
                FactRank::InboundExchange => sessions.saturating_add(slots),
                FactRank::OutboundDelivery => sessions.saturating_add(deliveries),
                FactRank::Epoch
                | FactRank::Limits
                | FactRank::RouteTable
                | FactRank::ReplayStream
                | FactRank::ReceiptFrontier
                | FactRank::Operation => 0,
            };
            work = work.saturating_add(compared.saturating_add(1));
        }
        if *last {
            work = work.saturating_add(routes.saturating_mul(sessions).saturating_add(1));
        }
        WorkUnits::new(work)
    }

    fn plan_change<'o>(
        &self,
        input: &Input,
        draft: &mut Draft,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> Result<Change, Stop> {
        if let Input::MessageClock { now } = input {
            if self.message_now.is_some_and(|before| before > *now) {
                return Err(IMPOSSIBLE);
            }
            return Ok(Change::MessageClock(*now));
        }
        if self.recovery.is_some() {
            return match input {
                Input::Recovery { facts, last } => self.plan_recovery(facts.as_slice(), *last),
                _ => Err(IMPOSSIBLE),
            };
        }
        match input {
            Input::OpenSessionWillAt {
                owner,
                connection,
                client_id,
                clean_start,
                expiry,
                now,
                will,
            } => self.plan_session_will_open(
                *connection,
                client_id,
                *clean_start,
                *expiry,
                *now,
                will.as_ref(),
                owner.as_ref(),
                draft,
            ),
            Input::EndSessionWill {
                connection,
                opened_by,
                expiry,
                observed_at,
                publish,
            } => self.plan_session_will_end(
                *connection,
                *opened_by,
                *expiry,
                *observed_at,
                *publish,
                draft,
            ),
            Input::DiscoverWills => self.plan_will_discover(draft),
            Input::WillPage {
                effect,
                items,
                next,
            } => self.plan_will_page(*effect, items.as_slice(), *next, draft, oracle),
            Input::MessageClock { .. } => Err(IMPOSSIBLE),
            Input::MessagesExpired { deliveries } => {
                self.plan_messages_expired(deliveries.as_slice())
            }
            Input::MaintainReceipts => self.plan_receipt_maintenance(draft),
            Input::OpenSession {
                connection,
                client_id,
                clean_start,
                expiry,
            } => self.plan_session_open(
                *connection,
                client_id,
                *clean_start,
                *expiry,
                None,
                None,
                None,
                draft,
            ),
            Input::OpenSessionAt {
                connection,
                client_id,
                clean_start,
                expiry,
                now,
            } => self.plan_session_open(
                *connection,
                client_id,
                *clean_start,
                *expiry,
                Some(*now),
                None,
                None,
                draft,
            ),
            Input::DetachSession {
                connection,
                opened_by,
                expiry,
                observed_at,
            } => self.plan_session_detach(*connection, *opened_by, *expiry, *observed_at, draft),
            Input::ExpireSession {
                guard,
                detached,
                now,
            } => self.plan_session_expire(*guard, *detached, *now, draft),
            Input::RevokeSession { guard } => self.plan_session_revoke(*guard, draft),
            Input::EndSession {
                connection,
                opened_by,
                reason,
            } => self.plan_session_end(*connection, *opened_by, *reason, draft),
            Input::ReceiptsCollected {
                effect,
                collection,
                reply,
            } => self.plan_receipt_result(*effect, *collection, *reply),
            Input::Qos0EmitRefused {
                effect,
                connection,
                reason,
            } => self.plan_qos0_refusal(*effect, *connection, *reason, draft),
            Input::LiveRefused {
                connection,
                origin,
                bytes,
                reason,
            } => self.plan_live_refused(*connection, *origin, *bytes, *reason, draft),
            Input::OutputGone {
                connection,
                gone,
                waited,
            } => self.plan_output_gone(*connection, *gone, *waited, draft),
            Input::ConnectionSettings {
                connection,
                receive_maximum,
                maximum_packet_size,
            } => self.plan_settings(*connection, *receive_maximum, *maximum_packet_size, draft),
            Input::WorkPage {
                effect,
                session,
                items,
                next,
                left_out,
                frontier,
                read_rev: _,
            } => {
                let items = items.as_slice();
                self.plan_work_page(*effect, *session, items, *next, *left_out, *frontier)
            }
            Input::SessionEstablished {
                connection,
                session,
                client_id,
                revision,
                session_present,
            } => self.plan_established(
                *connection,
                *session,
                client_id,
                *revision,
                *session_present,
                draft,
            ),
            Input::ConnectionClosed { connection } => {
                self.plan_connection_closed(*connection, draft)
            }
            Input::Continue { continuation, .. } => self.plan_continue(*continuation, draft),
            Input::Recovery { .. } => Err(IMPOSSIBLE),
            // A wake-up carries no authority, and this perimeter keeps no
            // work behind one.
            Input::WorkAvailable { session } => self.plan_work(*session, draft),
            Input::ObservedPuback {
                connection,
                packet_id,
                reason,
                target,
            } => self.plan_observed_puback(*connection, *packet_id, *reason, *target, draft),
            Input::ObservedQos2Ack {
                connection,
                kind,
                packet_id,
                reason,
                target,
            } => {
                self.plan_observed_qos2_ack(*connection, *kind, *packet_id, *reason, *target, draft)
            }
            Input::Packet {
                connection,
                ingress_order,
                packet,
            } => self.plan_packet(*connection, *ingress_order, packet, draft, oracle),
            Input::ReplaceExchange {
                connection,
                packet_id,
            } => self.plan_replaced(*connection, *packet_id, draft),
            Input::StoreResult {
                effect,
                operation,
                reply,
            } => {
                let planned = self.plan_result(*effect, *operation, reply, draft);
                // The message of an ordinary command is in no queue.
                if draft.qos0_queues.is_some() && planned.is_ok() {
                    self.plan_queue_answer(draft)?;
                }
                planned
            }
            Input::Deadline { token, .. } => self.plan_deadline(*token, draft),
            Input::FrameResult {
                effect,
                connection,
                progress,
            } => self.plan_frame_result(*effect, *connection, *progress, draft),
        }
    }

    fn session_of(&self, connection: ConnectionGeneration) -> Option<usize> {
        self.session_by_conn.get(&connection).copied()
    }

    fn slot_of(&self, session: SessionId, packet_id: InboundPacketId) -> Option<usize> {
        self.slot_by_key.get(&(session, packet_id)).copied()
    }

    /// Whether a PUBLISH, received on `connection`, belongs to the exchange
    /// `held` that has its Packet Identifier, or is another message (record
    /// 0001).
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
    fn belongs_to(held: &Slot, connection: ConnectionGeneration, packet: &InboundPacket) -> bool {
        let InboundPacket::Publish {
            qos,
            topic,
            payload,
            retain,
            properties,
            ..
        } = packet
        else {
            return false;
        };
        held.carried_by(connection)
            || (*qos == Qos::ExactlyOnce
                && held.qos == *qos
                && !held.ends()
                && held.digest.is_none_or(|digest| {
                    let (topic, payload) = (topic.as_slice(), payload.as_slice());
                    digest == MessageDigest::new(topic, payload, *retain, properties.as_deref())
                }))
    }

    /// What the adapter gives the owner before it tries again a packet that the
    /// owner handed back for want of an exchange (`Resource::ExchangeSlots`):
    /// the end of the exchange at QoS 2 whose Packet Identifier the packet has
    /// for another message. `None` if the packet waits for something else, or if
    /// the end of that exchange was asked for already.
    #[must_use]
    pub fn replaced_by(&self, packet: &Input) -> Option<Input> {
        let Input::Packet {
            connection,
            packet:
                InboundPacket::Publish {
                    packet_id: Some(packet_id),
                    ..
                },
            ..
        } = packet
        else {
            return None;
        };
        self.replaceable(*connection, *packet_id)
            .map(|_| Input::ReplaceExchange {
                connection: *connection,
                packet_id: *packet_id,
            })
    }

    /// The exchange at QoS 2 that a new message on `connection` can end: it was
    /// carried by an earlier connection, and waits for a PUBREL that its client
    /// has forgotten. One that is still being stored is waited for.
    fn replaceable(
        &self,
        connection: ConnectionGeneration,
        packet_id: InboundPacketId,
    ) -> Option<usize> {
        let session = self.sessions.as_slice()[self.session_of(connection)?].id;
        self.slot_of(session, packet_id).filter(|&slot| {
            let held = &self.slots[slot];
            held.state == SlotState::AwaitPubrel && !held.carried_by(connection)
        })
    }

    /// The release of an exchange for the new message that has its Packet
    /// Identifier. It is that of a PUBREL, but for the PUBCOMP: the exchange has
    /// no connection to answer (`plan_answer_frame`).
    fn plan_replaced(
        &self,
        connection: ConnectionGeneration,
        packet_id: InboundPacketId,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        match self.replaceable(connection, packet_id) {
            Some(slot) => {
                let (Ok(change) | Err(change)) = self.plan_pubrel(slot, None, draft)?;
                Ok(change)
            }
            None => Ok(Change::Nothing),
        }
    }

    /// Installs only an exclusive writer's confirmed fact. The adapter
    /// correlates it with its session request before producing this input;
    /// no network request alone establishes a durable session.
    fn plan_established(
        &self,
        connection: Option<ConnectionGeneration>,
        session: SessionId,
        client_id: &SharedBytes,
        revision: Revision,
        session_present: bool,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let known = self
            .session_by_id
            .get(&session)
            .copied()
            .or_else(|| self.session_by_client.get(client_id).copied());
        if let Some(index) = known {
            let held = &self.sessions.as_slice()[index];
            if held.id != session || held.client_id != *client_id || held.revision != revision {
                return Err(IMPOSSIBLE);
            }
        }
        if let Some(connection) = connection
            && self
                .session_of(connection)
                .is_some_and(|index| Some(index) != known)
        {
            // One transport generation cannot denote two sessions.
            return Err(IMPOSSIBLE);
        }
        let connection = connection.filter(|connection| !self.is_closed(*connection));
        if let Some(index) = known {
            let held = &self.sessions.as_slice()[index];
            let Some(connection) = connection else {
                // A completed creation on a closed transport still joins
                // durable knowledge, but never unbinds a newer connection.
                return Ok(Change::Nothing);
            };
            if held.connection == Some(connection) {
                // Replaying the same confirmation cannot emit a second
                // CONNACK, including the result of a fresh creation.
                return Ok(Change::Nothing);
            }
            if !session_present {
                return Err(IMPOSSIBLE);
            }
            if let Some(previous) = held.connection {
                draft.close(previous, CloseReason::SessionTakenOver)?;
            }
            draft.frame(
                ConnectionKey {
                    session,
                    generation: connection,
                },
                OutboundFrame::Connack {
                    session_present: true,
                },
            )?;
            return Ok(Change::Bind {
                session: index,
                connection,
            });
        }
        // Product startup must keep the writer's session bound coherent
        // with this table. Sessions do not leave it in this perimeter, so
        // no resource-release event can make an excess fact admissible.
        if self.sessions.len() == self.sessions.capacity() {
            return Err(IMPOSSIBLE);
        }
        if let Some(generation) = connection {
            draft.frame(
                ConnectionKey {
                    session,
                    generation,
                },
                OutboundFrame::Connack { session_present },
            )?;
        }
        Ok(Change::Establish {
            session: alloc::boxed::Box::new(Session {
                owner: None,
                queued_messages: 0,
                id: session,
                client_id: client_id.clone(),
                revision,
                connection,
                expiry: crate::contract::session::SessionExpiry::Never,
                opened_by: None,
                detached: None,
                will_managed: false,
                will_armed: false,
                acks: SmallIndexSet::default(),
            }),
        })
    }

    /// The transport already closed: remember it without requesting a
    /// second close or discarding an operation the store may still commit.
    fn plan_connection_closed(
        &self,
        connection: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        if let Some(change) = self.plan_session_transport_closed(connection, draft)? {
            return Ok(change);
        }
        if self.is_closed(connection) {
            return Ok(Change::Nothing);
        }
        draft.end(connection)?;
        Ok(self
            .session_of(connection)
            .map_or(Change::Nothing, |session| Change::Unbind { session }))
    }

    /// Closes the connection of a packet the subset does not accept. The
    /// session, if the connection had one, has no current connection
    /// any more.
    fn plan_close(
        connection: ConnectionGeneration,
        session: Option<usize>,
        reason: CloseReason,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        draft.close(connection, reason)?;
        Ok(session.map_or(Change::Nothing, |session| Change::Unbind { session }))
    }

    fn plan_packet<'o>(
        &self,
        connection: ConnectionGeneration,
        ingress_order: u64,
        packet: &InboundPacket,
        draft: &mut Draft,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> Result<Change, Stop> {
        // The owner ordered this connection closed, or saw it fail: what
        // it still carries changes nothing and is not answered.
        if self.is_closed(connection) {
            return Ok(Change::Nothing);
        }
        let bound = self.session_of(connection);
        let protocol_error = |draft: &mut Draft| {
            Self::plan_close(connection, bound, CloseReason::ProtocolError, draft)
        };
        if let InboundPacket::ConnectResume { client_id } = packet {
            if bound.is_some() {
                // A second CONNECT on one connection.
                return protocol_error(draft);
            }
            let known = self.session_by_client.get(client_id).copied();
            let Some(index) = known else {
                // New durable sessions enter through SessionEstablished;
                // this packet alone can resume only a session already held.
                return protocol_error(draft);
            };
            let session = &self.sessions.as_slice()[index];
            if let Some(previous) = session.connection {
                draft.close(previous, CloseReason::SessionTakenOver)?;
            }
            let key = ConnectionKey {
                session: session.id,
                generation: connection,
            };
            draft.frame(
                key,
                OutboundFrame::Connack {
                    session_present: true,
                },
            )?;
            return Ok(Change::Bind {
                session: index,
                connection,
            });
        }
        let Some(index) = bound else {
            // A packet before CONNECT, or on a connection that was replaced.
            return protocol_error(draft);
        };
        let session = &self.sessions.as_slice()[index];
        let key = ConnectionKey {
            session: session.id,
            generation: connection,
        };
        // At QoS 0 without RETAIN the store is told nothing of it: it waits
        // for less (`plan_qos0_packet`).
        if let InboundPacket::Publish { qos, retain, .. } = packet
            && (*qos != Qos::AtMostOnce || *retain)
        {
            self.routes_at_rest(draft)?;
        }
        match packet {
            InboundPacket::Subscribe { .. }
            | InboundPacket::Unsubscribe { .. }
            | InboundPacket::Qos2Ack { .. }
            | InboundPacket::Puback { .. } => {
                self.plan_pubsub_packet(index, connection, packet, draft)
            }
            InboundPacket::ConnectResume { .. } => Err(IMPOSSIBLE),
            InboundPacket::Pingreq => {
                draft.frame(key, OutboundFrame::Pingresp)?;
                Ok(Change::Nothing)
            }
            InboundPacket::Publish {
                qos,
                retain,
                packet_id,
                topic,
                payload,
                ..
            } => {
                if *retain && !self.lifecycle_enabled {
                    return protocol_error(draft);
                }
                // A PUBLISH its client may not make is refused before any
                // admission; a copy of an exchange already open follows
                // its exchange.
                let found = packet_id.and_then(|id| self.slot_of(session.id, id));
                let open =
                    found.filter(|&slot| Self::belongs_to(&self.slots[slot], connection, packet));
                if open.is_none()
                    && let Some(reason) =
                        self.publish_refusal(session, topic.as_slice(), payload.len())
                {
                    return self.plan_refused_publish(
                        index,
                        (connection, ingress_order),
                        packet,
                        reason,
                        draft,
                    );
                }
                if *qos == Qos::AtMostOnce {
                    if *retain {
                        return self.plan_retained_qos0(
                            index,
                            (connection, ingress_order),
                            packet,
                            draft,
                        );
                    }
                    return self.plan_qos0_packet(
                        index,
                        (connection, ingress_order),
                        packet,
                        draft,
                    );
                }
                let Some(packet_id) = *packet_id else {
                    return Err(IMPOSSIBLE);
                };
                let Some(slot) = open else {
                    // Another message under the identifier of an exchange at
                    // QoS 2: the store has one row for both, so the exchange
                    // ends first (`replaced_by`). One at QoS 1 has no row, and
                    // ends on its own beside the new one.
                    if found.is_some_and(|slot| self.slots[slot].qos == Qos::ExactlyOnce) {
                        return Err(Stop::Need(CapacityNeed {
                            resource: Resource::ExchangeSlots,
                            amount: 1,
                            wake: WakeCondition::ResourceReleased,
                        }));
                    }
                    return self.plan_admission(
                        index,
                        (connection, ingress_order),
                        packet,
                        draft,
                        oracle,
                    );
                };
                let held = &self.slots[slot];
                if held.qos != *qos {
                    return protocol_error(draft);
                }
                let publish_origin = (connection, ingress_order);
                match held.state {
                    // The exchange owns its admission: the replay creates
                    // no command and no acknowledgement (ADR 0001). Its
                    // answer is correlated to this copy, whose receipt
                    // serial it refreshes without a new receive slot, and
                    // keeps the place of its first reception on this
                    // connection: an answer it preceded still waits.
                    SlotState::AdmissionPending(..) | SlotState::AnswerHeld { .. } => {
                        let place = held
                            .place_origin
                            .filter(|(origin, _)| *origin == connection)
                            .map_or(ingress_order, |(_, order)| order);
                        let seen = Seen {
                            slot,
                            order: Some(place),
                            serial: Some(ingress_order),
                        };
                        self.plan_held_release(session.id, Some(seen), draft)?;
                        Ok(Change::Replay {
                            slot,
                            publish_origin,
                        })
                    }
                    SlotState::AwaitPubrel => {
                        let frame = OutboundFrame::Pubrec {
                            packet_id,
                            reason: AckReason::Success,
                        };
                        // The PUBREC sent again waits for the answers of
                        // the publications received before this copy.
                        if self.preceded(session.id, ingress_order, None) {
                            return Ok(Change::Hold {
                                slot,
                                admission: None,
                                frame,
                                resent: true,
                                publish_origin: Some(publish_origin),
                            });
                        }
                        draft.publish_frame(key, frame, Some(ingress_order))?;
                        Ok(Change::Replay {
                            slot,
                            publish_origin,
                        })
                    }
                    // After its PUBREL a client may only resend PUBREL.
                    SlotState::ReleaseRequested
                    | SlotState::ReleasePending(_)
                    | SlotState::ReleaseRetry(_) => protocol_error(draft),
                    SlotState::AckPending { .. } => Err(IMPOSSIBLE),
                }
            }
            InboundPacket::Pubrel { packet_id } => {
                // On another connection, the exchange of a message that is being
                // stored is not that of the PUBREL: its client has no PUBREC of
                // it. The PUBREL ends one that was refused since.
                let open = self.slot_of(session.id, *packet_id).filter(|&slot| {
                    let held = &self.slots[slot];
                    held.carried_by(connection)
                        || (held.qos == Qos::ExactlyOnce
                            && !matches!(held.state, SlotState::AdmissionPending(..)))
                });
                let Some(slot) = open else {
                    let frame = OutboundFrame::Pubcomp {
                        packet_id: *packet_id,
                        reason: AckReason::PacketIdentifierNotFound,
                    };
                    draft.frame(key, frame)?;
                    return Ok(Change::Nothing);
                };
                let held = &self.slots[slot];
                let origin = Some((connection, ingress_order));
                if held.qos != Qos::ExactlyOnce {
                    return protocol_error(draft);
                }
                match held.state {
                    // No PUBREC of this exchange was ever made eligible.
                    SlotState::AdmissionPending(..)
                    | SlotState::AnswerHeld { resent: false, .. } => protocol_error(draft),
                    // The held frame repeats a PUBREC the client may hold:
                    // its PUBREL is served and the repetition never leaves.
                    // An answer this exchange preceded may leave.
                    // Short of the room for the answer of its `Persist`, of
                    // effect slots or of receipts, the exchange records the
                    // request instead (`ReleaseRequested`,
                    // `Owner::records_release`).
                    SlotState::AnswerHeld { resent: true, .. } => {
                        let change = match self.plan_pubrel(slot, origin, draft)? {
                            Ok(change) => change,
                            Err(requested) => return Ok(requested),
                        };
                        let seen = Seen {
                            slot,
                            order: None,
                            serial: None,
                        };
                        self.plan_held_release(session.id, Some(seen), draft)?;
                        Ok(change)
                    }
                    SlotState::AwaitPubrel => match self.plan_pubrel(slot, origin, draft)? {
                        Ok(change) | Err(change) => Ok(change),
                    },
                    // No second release, and no PUBCOMP before the commit:
                    // it goes to the connection of this copy.
                    SlotState::ReleaseRequested
                    | SlotState::ReleasePending(_)
                    | SlotState::ReleaseRetry(_) => {
                        if held
                            .place_origin
                            .is_some_and(|(asked, _)| asked == connection)
                        {
                            return Ok(Change::Nothing);
                        }
                        Ok(Change::PubrelAgain {
                            slot,
                            pubrel: (connection, ingress_order),
                        })
                    }
                    SlotState::AckPending { .. } => Err(IMPOSSIBLE),
                }
            }
        }
    }

    /// Submits a frozen command and arms the deadline of its result, in
    /// that order: the box dispatches in order, so the delay starts only
    /// once the store adapter accepted the command (ADR 0001).
    /// Freezes `recipe` where the caller built it and submits it. Inlined
    /// into each caller with `FrozenRecipe::freeze`, the recipe is moved
    /// once, into its `Arc`, instead of through two by-value calls.
    #[inline(always)]
    fn plan_submission(
        &self,
        operation: OperationId,
        recipe: Recipe,
        payload: Option<SharedBytes>,
        draft: &mut Draft,
    ) -> Result<InFlight, Stop> {
        let recipe = FrozenRecipe::freeze(recipe).map_err(|error| match error {
            RecipeError::AllocationFailed => Stop::from(AllocationFailed),
            _ => IMPOSSIBLE,
        })?;
        self.plan_frozen_submission(operation, recipe, payload, draft)
    }

    /// `plan_submission` whose first deadline, if one is armed, falls
    /// `delay` after the store adapter accepted the command.
    fn plan_submission_after(
        &self,
        operation: OperationId,
        recipe: Recipe,
        delay: LogicalDuration,
        draft: &mut Draft,
    ) -> Result<InFlight, Stop> {
        let recipe = FrozenRecipe::freeze(recipe).map_err(|error| match error {
            RecipeError::AllocationFailed => Stop::from(AllocationFailed),
            _ => IMPOSSIBLE,
        })?;
        self.plan_frozen_submission_after(operation, recipe, None, delay, draft)
    }

    fn plan_frozen_submission(
        &self,
        operation: OperationId,
        recipe: FrozenRecipe,
        payload: Option<SharedBytes>,
        draft: &mut Draft,
    ) -> Result<InFlight, Stop> {
        self.plan_frozen_submission_after(operation, recipe, payload, self.resolution_delay, draft)
    }

    /// `plan_frozen_submission` whose first deadline, if one is armed,
    /// falls `delay` after the store adapter accepted the command.
    #[inline(always)]
    fn plan_frozen_submission_after(
        &self,
        operation: OperationId,
        recipe: FrozenRecipe,
        payload: Option<SharedBytes>,
        delay: LogicalDuration,
        draft: &mut Draft,
    ) -> Result<InFlight, Stop> {
        self.prepare_receipt_entry(recipe.get(), draft)?;
        let Verdict::Transition(phase) = CommandPhase::Prepared.on(CommandEvent::Submit) else {
            return Err(IMPOSSIBLE);
        };
        let business = !matches!(recipe.get(), Recipe::SessionLifecycle(_));
        // A business answer is admitted before its `Persist` exists
        // (`ReplyRoom`); a lifecycle one was by its caller (`PersistRoom`).
        if business
            && !self.reply_admitted(draft)
            && !draft.effects.pubrel.is_some_and(|plan| plan.waived)
        {
            return Err(sessions::no_reply_room());
        }
        let answered = self.persist_answered_on_accept && business;
        let persist = draft.emit(|| Effect::Persist {
            command: Command {
                recipe,
                payload,
                digest: None,
            },
        })?;
        let deadline = if answered {
            NO_DEADLINE
        } else {
            self.arm_deadline_after(delay, draft)?
        };
        Ok(InFlight {
            operation,
            phase,
            deadline,
            answers: Answers::new(persist),
            store_answered: false,
        })
    }

    /// Draws a deadline token and arms it after the resolution delay.
    fn arm_deadline(&self, draft: &mut Draft) -> Result<DeadlineToken, Stop> {
        self.arm_deadline_after(self.resolution_delay, draft)
    }

    /// Draws a deadline token and arms it after `delay`.
    #[inline(always)]
    fn arm_deadline_after(
        &self,
        delay: LogicalDuration,
        draft: &mut Draft,
    ) -> Result<DeadlineToken, Stop> {
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: delay,
        })?;
        Ok(deadline)
    }

    fn operation(&self, draft: &mut Draft) -> Result<OperationId, Stop> {
        let sequence = draw(&mut draft.counters.operation, OperationSeq::checked_next)?;
        Ok(OperationId::new(
            self.incarnation,
            self.epoch,
            self.id,
            sequence,
        ))
    }

    /// A new PUBLISH: identities, hierarchical routing from the recovered
    /// routes, a frozen recipe, `Persist`.
    fn plan_admission<'o>(
        &self,
        session: usize,
        publish_origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        draft: &mut Draft,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> Result<Change, Stop> {
        let InboundPacket::Publish {
            qos,
            topic,
            packet_id: Some(packet_id),
            payload,
            retain,
            expiry,
            properties,
            ..
        } = packet
        else {
            return Err(IMPOSSIBLE);
        };
        if let Some(props) = properties
            && (props.is_empty()
                || props.check().is_err()
                || props.check_payload(payload.as_slice()).is_err())
        {
            return Err(IMPOSSIBLE);
        }
        if !self.message_goes() {
            return Err(pubsub::blocked());
        }
        let (qos, packet_id) = (*qos, *packet_id);
        let (connection, _) = publish_origin;
        let (Some(limits), Some(route_revision)) = (self.limits, self.route_revision) else {
            return Err(IMPOSSIBLE);
        };
        let never = |draft: &mut Draft| {
            Self::plan_close(
                connection,
                Some(session),
                CloseReason::CapacityExceeded,
                draft,
            )
        };
        let source = &self.sessions.as_slice()[session];
        let length = u64::try_from(payload.len()).unwrap_or(u64::MAX);
        let fits = |len: usize, max: u32| u32::try_from(len).is_ok_and(|len| len <= max);
        let mut selected = routing::Selection::empty();
        match self.route_index.select_client_into(
            self.routes.as_slice(),
            self.sessions.as_slice(),
            &self.session_by_id,
            Some(source.client_id.as_slice()),
            topic.as_slice(),
            qos,
            limits.max_targets,
            &mut selected,
        ) {
            Ok(()) => {}
            Err(routing::Refusal::Capacity) => return never(draft),
            Err(routing::Refusal::Revision) => return Err(IMPOSSIBLE),
        }
        // A QoS 1/2 receiver at its queue bound is skipped; the others
        // receive the publication and its publisher is answered as usual:
        // a publication that matched receivers is not "unmatched", even
        // when the bound skipped every one of them.
        let matched = selected.len();
        let queue = self.plan_queue(&mut selected, oracle.as_deref());
        let connected = self.take_connected(&mut selected, *retain);
        let targets = selected.len();
        if !fits(topic.len(), limits.max_topic_bytes)
            || length > limits.max_payload_bytes.get()
            || !fits(targets, limits.max_targets)
        {
            return never(draft);
        }
        let cost = Credits::new(
            PayloadBytes::new(pubsub::carried_bytes(topic, payload, properties.as_deref())),
            ExchangeSlots::new(1),
        );
        let lacking = |resource, amount| {
            Stop::Need(CapacityNeed {
                resource,
                amount,
                wake: WakeCondition::ResourceReleased,
            })
        };
        // One session holds a bounded number of QoS 2 exchanges, whatever
        // the number of its connections (record 0061): between PUBREC and
        // PUBREL only the client ends an exchange. A QoS 1 exchange ends
        // by the owner's own acknowledgement and is not counted. While the
        // owner is admitting or releasing one of the session's QoS 2
        // exchanges the publication waits for it. When every one awaits a
        // PUBREL a wait would be the client's to end: its connection is
        // closed.
        if qos == Qos::ExactlyOnce
            && let Some(held) = self.slots_by_session.get(&source.id)
        {
            let exchanges = || {
                held.iter()
                    .map(|index| &self.slots[index])
                    .filter(|slot| slot.qos == Qos::ExactlyOnce)
            };
            if exchanges().count() >= self.session_qos2_exchanges {
                let owed = |slot: &Slot| {
                    matches!(
                        slot.state,
                        SlotState::AwaitPubrel | SlotState::AnswerHeld { resent: true, .. }
                    )
                };
                if exchanges().all(owed) {
                    return never(draft);
                }
                return Err(lacking(Resource::ExchangeSlots, 1));
            }
        }
        // The lease table has one slot per entry of the exchange table and
        // every exchange holds a lease: an account that grants the lease
        // leaves room for the exchange.
        match self.leases.check(cost) {
            Ok(()) => {}
            Err(LeaseRefused::LargerThanAccount(_)) => return never(draft),
            Err(LeaseRefused::TableExhausted) => {
                return Err(Stop::Exhausted(Exhaustion::IdentityCounter));
            }
            Err(LeaseRefused::Limit { resource, missing }) => {
                return Err(lacking(resource, missing));
            }
            Err(LeaseRefused::TableFull) => return Err(lacking(Resource::ExchangeSlots, 1)),
        }
        if !self.qos0_queues.is_empty() {
            let no_room = |missing| lacking(Resource::PayloadBytes, missing);
            self.plan_queue_room(cost.bytes.get(), no_room, draft)?;
        }
        let references = u64::try_from(targets)
            .unwrap_or(u64::MAX)
            .checked_add(u64::from(*retain && !payload.is_empty()))
            .ok_or(IMPOSSIBLE)?;
        self.room_for_receivers(publish_origin.0, targets)?;

        let generation = draw(&mut draft.counters.generation, next_generation)?;
        let exchange = ExchangeId {
            session: source.id,
            generation,
        };
        let operation = self.operation(draft)?;
        if !queue.is_empty() {
            draft.queue_planned = Some((operation, alloc::boxed::Box::new(queue)));
        }
        let (incarnation, epoch, owner) = (self.incarnation, self.epoch, self.id);
        let request = RequestId::new(
            incarnation,
            epoch,
            owner,
            draw(&mut draft.counters.request, RequestSeq::checked_next)?,
        );
        let publication = PublicationId::new(
            incarnation,
            epoch,
            owner,
            draw(
                &mut draft.counters.publication,
                PublicationSeq::checked_next,
            )?,
        );
        let payload_id = PayloadId::new(
            incarnation,
            epoch,
            owner,
            draw(&mut draft.counters.payload, PayloadSeq::checked_next)?,
        );
        let source_of = Source {
            session: source.id,
            session_revision: source.revision,
            packet_id,
            exchange,
        };
        let payload_ref = PayloadRef {
            id: payload_id,
            length: PayloadBytes::new(length),
        };
        let costs = Costs {
            payload_bytes: PayloadBytes::new(length),
            references: References::new(references),
            exchange_slots: ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce)),
            receipt_slots: ReceiptSlots::new(1),
        };
        let packed = receivers::packed(targets, selected.iter(), *retain)?;
        let (inline_claims, unclaimed) = if packed.is_some() {
            // No copy is claimed with the message nor kept in memory: every
            // receiver reads its own from the store.
            (InlineClaimPlans::None, Self::unclaimed_of(&selected))
        } else {
            let bytes = || pubsub::carried_bytes(topic, payload, properties.as_deref());
            let kept = (*retain, expiry.is_some());
            self.plan_claims(&selected, kept, length, bytes, oracle)
        };
        // The command's payload is the PUBLISH's own, moved in once the step
        // is committed (`Owner::lend_admitted_payload`).
        let recipe = if let Some(targets) = packed {
            let admission = WideAdmit {
                operation,
                request,
                publication,
                source: source_of,
                route_revision,
                qos,
                retain: *retain,
                message: WideMessage {
                    topic: topic.clone(),
                    payload: payload_ref,
                    costs,
                    targets,
                },
            };
            Ok(match *expiry {
                Some(expiry) => Recipe::ExpiringPublication(ExpiringPublication {
                    admission: ExpiringAdmission::WideQos12(admission),
                    expiry,
                }),
                None => Recipe::WideAdmit(admission),
            })
        } else {
            Self::listed_targets(publication, &selected).and_then(|targets| {
                let admission = AdmitPublication {
                    operation,
                    request,
                    publication,
                    source: source_of,
                    route_revision,
                    qos,
                    retain: *retain,
                    topic: topic.clone(),
                    payload: payload_ref,
                    costs,
                    targets,
                };
                Self::admission_recipe(admission, &selected, *expiry, &inline_claims)
            })
        };
        let submitted = recipe.and_then(|recipe| {
            let recipe = match properties {
                Some(props) => Recipe::AnnotatedPublication(AnnotatedPublication {
                    inner: alloc::boxed::Box::new(recipe),
                    properties: props.clone(),
                }),
                None => recipe,
            };
            self.plan_submission(operation, recipe, None, draft)
        });
        let in_flight = match submitted {
            Ok(in_flight) => in_flight,
            Err(stop) => {
                Self::roll_back_claims(oracle, &inline_claims);
                return Err(stop);
            }
        };
        if *retain || !connected.is_empty() {
            let (generation, ingress_order) = publish_origin;
            let publisher = ConnectionKey {
                session: source.id,
                generation,
            };
            let message = pubsub::LiveMessage {
                access_revision: self.access_revision(),
                origin: qos0_queue::origin(publisher, ingress_order),
                topic: topic.clone(),
                payload: payload.clone(),
                expiry: *expiry,
                properties: properties.clone(),
            };
            Self::plan_queue_admission(
                &source.client_id,
                message,
                connected,
                (operation, *retain),
                draft,
            );
        }
        Ok(Change::Admit {
            session: source.id,
            packet_id,
            exchange,
            publication,
            qos,
            publish_origin,
            unmatched: matched == 0,
            retain: *retain,
            cost,
            in_flight,
            inline_claims,
            unclaimed,
        })
    }

    /// The copies of `publication` for those `selected`, one by one.
    fn listed_targets(
        publication: PublicationId,
        selected: &routing::Selection,
    ) -> Result<TargetVec, Stop> {
        let mut targets = TargetVec::with_capacity(selected.len()).map_err(Stop::from)?;
        for target in receivers::listed(publication, selected.iter()) {
            targets.try_push(target).map_err(|_| IMPOSSIBLE)?;
        }
        Ok(targets)
    }

    /// The recipe of `admission`, whose targets are those `selected`, with the
    /// claims its commit makes.
    fn admission_recipe(
        admission: AdmitPublication,
        selected: &routing::Selection,
        expiry: Option<MessageExpiry>,
        claims: &InlineClaimPlans,
    ) -> Result<Recipe, Stop> {
        if !admission.retain && expiry.is_none() {
            return Ok(match claims {
                InlineClaimPlans::None => Recipe::AdmitPublication(admission),
                InlineClaimPlans::One(only) => Recipe::ClaimedPublication(ClaimedPublication {
                    admission,
                    claim: only.claim(),
                }),
                InlineClaimPlans::Many(plans) => {
                    Recipe::MultiClaimedPublication(MultiClaimedPublication {
                        admission,
                        claims: Self::claims_of(plans)?,
                    })
                }
            });
        }
        let retain_targets = if admission.retain {
            receivers::flags(selected.len(), selected.iter())?
        } else {
            RetainMask::EMPTY
        };
        let retained = RetainedPublication {
            admission,
            retain_targets,
        };
        let recipe = match expiry {
            Some(expiry) => Recipe::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(retained),
                expiry,
            }),
            None => Recipe::RetainedPublication(retained),
        };
        Self::with_claims(recipe, claims)
    }

    /// The command `inner`, whose commit makes `claims`.
    fn with_claims(inner: Recipe, claims: &InlineClaimPlans) -> Result<Recipe, Stop> {
        Ok(if claims.is_empty() {
            inner
        } else {
            Recipe::WithClaims(WithClaims {
                inner: alloc::boxed::Box::new(inner),
                claims: Self::claims_of(claims.as_slice())?,
            })
        })
    }

    /// The claims that the commit of a message for `selected` makes, and the
    /// receivers without one. The message has `retain` and expires or not, its
    /// payload has `length` bytes, and it counts for `bytes`.
    fn plan_claims<'o>(
        &self,
        selected: &routing::Selection,
        (retain, expires): (bool, bool),
        length: u64,
        bytes: impl FnOnce() -> u64,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> (InlineClaimPlans, Option<alloc::boxed::Box<Unclaimed>>) {
        if !self.delegated_deliveries {
            return self.local_claims(selected, (retain, expires), bytes());
        }
        if selected.len() > 0
            && self.inline_claims_globally_allowed()
            && let Some(oracle) = oracle.as_deref_mut()
        {
            self.delegated_claims(selected, (retain, expires), length, oracle)
        } else {
            (InlineClaimPlans::None, Self::unclaimed_of(selected))
        }
    }

    /// The inline claims the shards reserve for an admission: one for
    /// each QoS 1 or 2 target that may be claimed (`session_claimable`)
    /// and whose shard grants the reservation. The other targets are read
    /// from the store after the commit.
    fn delegated_claims(
        &self,
        selected: &routing::Selection,
        (retain, expires): (bool, bool),
        length: u64,
        oracle: &mut dyn InlineClaimOracle,
    ) -> (InlineClaimPlans, Option<alloc::boxed::Box<Unclaimed>>) {
        let mut plans = alloc::vec::Vec::with_capacity(selected.len());
        let mut read = alloc::vec::Vec::new();
        for (idx, target) in selected.iter().enumerate() {
            if target.qos != Qos::AtMostOnce
                && self.session_claimable(target.session)
                && let Ok(target_index) = u16::try_from(idx)
                && let Some(place) = oracle.try_reserve(target.session, target.qos, length, expires)
            {
                plans.push(InlineClaimPlan::new(target_index, target, retain, place));
            } else {
                read.push(FromStore::from(target));
            }
        }
        (
            InlineClaimPlans::from_vec(plans),
            Unclaimed::boxed(read, alloc::vec::Vec::new()),
        )
    }

    /// The inline claims the owner plans when it keeps its deliveries:
    /// the only target when it can be claimed or, with several targets,
    /// each one that can while the delivery table has a free row and the
    /// payload budget room for it. For the others the message is stored, and
    /// memory keeps it if it can (`Self::plan_keep`). The rest read it from the
    /// store after the commit.
    fn local_claims(
        &self,
        selected: &routing::Selection,
        (retain, expires): (bool, bool),
        bytes: u64,
    ) -> (InlineClaimPlans, Option<alloc::boxed::Box<Unclaimed>>) {
        if selected.len() == 1
            && let Some(only) = selected.iter().next().copied()
            && let Some(place) = self.plan_inline_claim(only, bytes, expires)
        {
            let plan = InlineClaimPlan::new(0, &only, retain, place);
            return (InlineClaimPlans::One(plan), None);
        }
        if selected.len() == 0 || !self.inline_claims_globally_allowed() {
            return (InlineClaimPlans::None, Self::unclaimed_of(selected));
        }
        let mut remaining_slots = self.pubsub.free_rows();
        let mut running_bytes = self.pubsub.taken_bytes();
        let several = selected.len() > 1;
        let mut plans = alloc::vec::Vec::with_capacity(if several { selected.len() } else { 0 });
        let mut read = alloc::vec::Vec::new();
        let mut kept = alloc::vec::Vec::new();
        for (idx, target) in selected.iter().enumerate() {
            let room = remaining_slots > 0 && self.pubsub.has_room(running_bytes, bytes);
            // The only target was refused its claim above.
            if room
                && several
                && let Ok(target_index) = u16::try_from(idx)
                && let Some(place) =
                    self.plan_inline_claim_target(*target, (running_bytes, bytes), expires)
            {
                plans.push(InlineClaimPlan::new(target_index, target, retain, place));
            } else if room
                && remaining_slots > crate::contract::pubsub::WORK_PAGE_LIMIT as usize
                && let Ok(target_index) = u32::try_from(idx)
                && let Some(behind) = self.plan_keep(*target, (running_bytes, bytes))
            {
                kept.push(Keep {
                    target_index,
                    target: target.session,
                    target_revision: target.revision,
                    qos: target.qos,
                    retain: retain && target.rap,
                    behind,
                });
            } else {
                read.push(FromStore::from(target));
                continue;
            }
            remaining_slots -= 1;
            running_bytes = running_bytes.saturating_add(bytes);
        }
        (
            InlineClaimPlans::from_vec(plans),
            Unclaimed::boxed(read, kept),
        )
    }

    /// Every selected target, which reads the message from the store after the
    /// commit; none when nothing is selected.
    fn unclaimed_of(selected: &routing::Selection) -> Option<alloc::boxed::Box<Unclaimed>> {
        let read = selected.iter().map(FromStore::from).collect();
        Unclaimed::boxed(read, alloc::vec::Vec::new())
    }

    /// The claims of a recipe that names several inline claims.
    fn claims_of(plans: &[InlineClaimPlan]) -> Result<BoundedVec<InlineClaim>, Stop> {
        let mut claims = BoundedVec::with_capacity(plans.len())?;
        for plan in plans {
            claims.try_push(plan.claim()).map_err(|_| IMPOSSIBLE)?;
        }
        Ok(claims)
    }

    /// The command `operation` is given to the store: the copies of `message`,
    /// its topic, payload, expiry and properties, wait for its answer with their
    /// `claims`, and those `kept` in memory without one.
    fn apply_claims(
        &mut self,
        operation: OperationId,
        publication: PublicationId,
        claims: InlineClaimPlans,
        kept: &[Keep],
        message: (
            SharedBytes,
            SharedBytes,
            Option<MessageExpiry>,
            Option<alloc::sync::Arc<crate::contract::properties::PublishProperties>>,
        ),
    ) -> Result<(), CoreFault> {
        let (topic, payload, expiry, properties) = message;
        if self.delegated_deliveries {
            let plans = claims.as_slice();
            let mut claims = alloc::vec::Vec::with_capacity(plans.len());
            for plan in plans {
                *self
                    .delegated_inline_by_session
                    .get_or_insert_default(plan.target) += 1;
                claims.push(plan.of(publication, operation));
            }
            let batch = DelegatedInlineBatch {
                operation,
                topic,
                payload,
                expiry,
                properties,
                claims,
            };
            self.delegated_inline_by_op.insert(operation, batch);
            return Ok(());
        }
        for &keep in kept {
            self.apply_keep(
                operation,
                publication,
                keep,
                topic.clone(),
                payload.clone(),
                expiry,
                properties.clone(),
            )?;
            // Its claim does not wait for the answer.
            if !keep.behind {
                self.push_inline_ready_target(keep.target);
            }
        }
        match claims {
            InlineClaimPlans::None => {}
            InlineClaimPlans::One(plan) => {
                let claim = plan.of(publication, operation);
                self.apply_inline_claim_insert(claim, topic, payload, expiry, properties)?;
            }
            InlineClaimPlans::Many(plans) => {
                for plan in plans {
                    self.apply_inline_claim_insert(
                        plan.of(publication, operation),
                        topic.clone(),
                        payload.clone(),
                        expiry,
                        properties.clone(),
                    )?;
                }
            }
        }
        Ok(())
    }

    /// The claims of `operation` have an unknown outcome from now on.
    fn claims_unknown(&mut self, operation: OperationId) {
        if self.delegated_inline_by_op.contains_key(&operation) {
            self.delegated_inline_unknown.insert(operation);
        }
    }

    /// Whether the command `operation`, of a PUBLISH or of a Will, has no answer
    /// and its deadline has not passed.
    fn is_submitted(&self, operation: OperationId) -> bool {
        match self.slot_by_op.get(&operation) {
            Some(&slot) => matches!(
                &self.slots[slot].state,
                SlotState::AdmissionPending(f, _) if f.phase == CommandPhase::Submitted
            ),
            None => self.wills.is_submitted(operation),
        }
    }

    /// What the answer of `operation` does to its claims.
    fn plan_claims_answer(
        &self,
        operation: OperationId,
        committed: bool,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        draft.inline_outcome = self.plan_inline_claim_result(operation, committed, draft)?;
        if self.delegated_deliveries && self.delegated_inline_by_op.contains_key(&operation) {
            draft.delegated_inline_resolved = Some((operation, committed));
        }
        Ok(())
    }

    /// Gives back to the shards the identifiers they reserved for the
    /// inline claims of a plan that is refused. Without shards nothing
    /// was reserved.
    fn roll_back_claims<'o>(
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
        plans: &InlineClaimPlans,
    ) {
        if let Some(oracle) = oracle.as_deref_mut() {
            for plan in plans.as_slice() {
                oracle.rollback(plan.target, plan.packet_id);
            }
        }
    }

    /// A PUBREL whose release cannot be submitted for a temporary lack:
    /// whatever was planned for it is forgotten, and the exchange records
    /// the request. Nothing is issued: no operation, no receipt, no
    /// deadline, no PUBCOMP (rule `inbound_qos2.await_pubrel.pubrel.request`).
    #[cold]
    fn release_requested(
        &self,
        slot: usize,
        pubrel: Option<(ConnectionGeneration, u64)>,
        draft: &mut Draft,
    ) -> Change {
        draft.reset(self.counters);
        Change::ReleaseRequested { slot, pubrel }
    }

    /// The pressures on the release of a PUBREL of a known exchange under
    /// which the exchange records the request (`ReleaseRequested`) instead
    /// of the PUBREL being handed back. The one place that decides it:
    /// every temporary lack, alone or together with another: the room for
    /// the answer of its `Persist` (`ReplyRoom`), effect slots, receipts
    /// (rule `inbound_qos2.await_pubrel.pubrel.request`). Only a refused
    /// work grant hands it back, before anything is planned.
    #[inline]
    fn records_release(stop: &Stop) -> bool {
        matches!(stop, Stop::Need(need) if need.resource != Resource::Work)
    }

    /// The release of a PUBREL of a known exchange at `slot`: planned
    /// (`Ok(Ok)`), its request recorded at once (`Ok(Err)`), or handed back.
    /// Refused only for the room of its answer, it is planned again without
    /// that room: its step records the request, whether or not its effects
    /// find room (`Owner::pubrel_refused`).
    fn plan_pubrel(
        &self,
        slot: usize,
        origin: Option<(ConnectionGeneration, u64)>,
        draft: &mut Draft,
    ) -> Result<Result<Change, Change>, Stop> {
        draft.effects.pubrel = Some(PubrelPlan {
            slot,
            origin,
            waived: false,
        });
        match self.plan_release(slot, None, draft) {
            Ok(change) => Ok(Ok(change)),
            Err(stop) if stop == sessions::no_reply_room() => {
                draft.reset(self.counters);
                draft.effects.pubrel = Some(PubrelPlan {
                    slot,
                    origin,
                    waived: true,
                });
                self.plan_release(slot, None, draft).map(Ok)
            }
            Err(stop) if Self::records_release(&stop) => {
                Ok(Err(self.release_requested(slot, origin, draft)))
            }
            Err(stop) => Err(stop),
        }
    }

    /// `pubrel_refused` for a refused reservation.
    #[cold]
    fn pubrel_reservation_refused(
        &self,
        refusal: &crate::contract::effects::ReserveRefused,
        draft: &mut Draft,
    ) -> Option<Change> {
        match refusal {
            crate::contract::effects::ReserveRefused::Need(need) => {
                self.pubrel_refused(&Stop::Need(*need), draft)
            }
            _ => None,
        }
    }

    /// The step of a PUBREL whose release meets `stop` for its effects:
    /// the request recorded instead, when `records_release` covers it.
    #[cold]
    fn pubrel_refused(&self, stop: &Stop, draft: &mut Draft) -> Option<Change> {
        let plan = draft.effects.pubrel?;
        Self::records_release(stop).then(|| self.release_requested(plan.slot, plan.origin, draft))
    }

    /// One counted wake represents all deferred known-fenced releases and
    /// all requested releases. A fenced one is scheduled only after an
    /// absolute confirmed prefix leaves room; a requested one whenever the
    /// adapter asks, once what it waited for may be back.
    fn plan_release_wake(&self, draft: &mut Draft) -> Result<Option<Change>, Stop> {
        if self.release_continuation.is_some() {
            return Ok(None);
        }
        let fenced = self.receipts.enabled
            && self.receipts.control_available()
            && (!self.release_retry_slots.is_empty() || self.has_control_work());
        if !fenced && self.release_requested_slots.is_empty() {
            return Ok(None);
        }
        let continuation = draw(
            &mut draft.counters.continuation,
            ContinuationId::checked_next,
        )?;
        draft.emit(|| Effect::Continue { continuation })?;
        Ok(Some(Change::ReleaseWake { continuation }))
    }

    fn plan_continue(
        &self,
        continuation: ContinuationId,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        if self.release_continuation == Some(continuation) {
            let control = self.receipts.control_available();
            if control
                && let Some((slot, refused)) =
                    self.release_retry_slots.first().copied().and_then(|slot| {
                        match &self.slots[slot].state {
                            SlotState::ReleaseRetry(refused) => Some((slot, (**refused).clone())),
                            _ => None,
                        }
                    })
            {
                return self.plan_release(slot, Some(refused), draft);
            }
            // A requested release is submitted as a PUBREL with room would
            // have been. Refused, this wake waits for what it lacks.
            if let Some(slot) = self.requested_release() {
                let change = self.plan_release(slot, None, draft)?;
                self.plan_held_release(self.slots[slot].session, None, draft)?;
                return Ok(change);
            }
            // Another control may have used the available room since the
            // wake. Consume this wake without spinning or losing the work;
            // a subsequent confirmed prefix makes it eligible again.
            if !control {
                return Ok(Change::ReleaseYield);
            }
            return Ok(self
                .plan_pubsub_control_work(None, draft)?
                .unwrap_or(Change::ReleaseYield));
        }
        if self.release_continuations_started
            && self.pubsub.continuation != Some(continuation)
            && issued(continuation, self.counters.continuation)
        {
            return Ok(Change::Nothing);
        }
        self.plan_qos0_continue(continuation, draft)
    }

    /// PUBREL, or a release the store certainly refused: the durable
    /// termination is submitted under a new operation.
    fn plan_release(
        &self,
        slot: usize,
        refused: Option<Finished>,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let held = &self.slots[slot];
        let operation = self.operation(draft)?;
        let recipe = Recipe::ReleaseInbound(ReleaseInbound {
            operation,
            source_session: held.session,
            packet_id: held.packet_id,
            exchange: held.exchange,
        });
        let pubrel = draft.effects.pubrel.and_then(|plan| plan.origin);
        let in_flight = self.plan_submission(operation, recipe, None, draft)?;
        Ok(Change::Release {
            resumed: matches!(
                held.state,
                SlotState::ReleaseRetry(_) | SlotState::ReleaseRequested
            ),
            slot,
            in_flight,
            refused: refused.map(alloc::boxed::Box::new),
            pubrel,
        })
    }

    /// The place of an exchange in the order of the connection that is
    /// current for its session: the ingress order of its PUBLISH, when
    /// that PUBLISH came on this connection. An exchange read from durable
    /// data, or whose PUBLISH came on a connection since replaced, has no
    /// place: it neither waits nor makes another wait (record 0050).
    fn place(&self, slot: &Slot) -> Option<u64> {
        let generation = self.connection_of(slot.session)?;
        slot.place_origin
            .filter(|(origin, _)| *origin == generation)
            .map(|(_, order)| order)
    }

    /// Whether an answer at `order` on the connection of `session` would
    /// overtake: another exchange of the session whose PUBLISH came
    /// earlier on that connection has no answer yet, its admission pending
    /// or its own answer held. `seen` replaces what the state says of the
    /// one slot the transition being planned changes.
    fn preceded(&self, session: SessionId, order: u64, seen: Option<Seen>) -> bool {
        if seen.is_none() && self.unanswered_slots == 0 {
            return false;
        }
        let Some(indices) = self.slots_by_session.get(&session) else {
            return false;
        };
        if seen.is_none() && indices.len() <= 1 {
            return false;
        }
        let Some(generation) = self.connection_of(session) else {
            return false;
        };
        indices.iter().any(|index| {
            let slot = &self.slots[index];
            let unanswered = match seen {
                Some(seen) if seen.slot == index => seen.order,
                _ if matches!(
                    slot.state,
                    SlotState::AdmissionPending(..) | SlotState::AnswerHeld { .. }
                ) =>
                {
                    slot.place_origin
                        .filter(|(origin, _)| *origin == generation)
                        .map(|(_, order)| order)
                }
                _ => None,
            };
            unanswered.is_some_and(|earlier| earlier < order)
        })
    }

    /// Whether the answer of `slot` must wait its turn.
    fn must_wait(&self, slot: &Slot) -> bool {
        let self_unanswered = matches!(
            slot.state,
            SlotState::AdmissionPending(..) | SlotState::AnswerHeld { .. }
        );
        if self.unanswered_slots <= usize::from(self_unanswered) {
            return false;
        }
        self.place(slot)
            .is_some_and(|order| self.preceded(slot.session, order, None))
    }

    /// Makes the oldest held answer of `session` eligible when nothing
    /// precedes it any more: one for each transition, beside its change,
    /// and only while the plan has room for its frame and the box could
    /// ever hold the plan with it. The receipt of the frame, or a later
    /// result of the session, is an input of its own, which releases the
    /// next (record 0050). The end of a connection ends the answers held for
    /// it (`finish_closed_ack`), so all of them are for the current one.
    fn plan_held_release(
        &self,
        session: SessionId,
        seen: Option<Seen>,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        if self.held_answers == 0
            || draft.released.is_some()
            || draft.effects.count >= MAX_TRANSITION_EFFECTS
            || draft.effects.count.saturating_add(1) > self.usable_effect_slots()
        {
            return Ok(());
        }
        let Some(generation) = self.connection_of(session) else {
            return Ok(());
        };
        let Some(indices) = self.slots_by_session.get(&session) else {
            return Ok(());
        };
        let place = |index: usize, slot: &Slot| match seen {
            Some(seen) if seen.slot == index => seen.order,
            _ => self.place(slot),
        };
        let oldest = indices
            .iter()
            // A slot the transition answers itself holds nothing to release.
            .filter(|index| !seen.is_some_and(|seen| seen.slot == *index && seen.order.is_none()))
            .filter_map(|index| {
                let slot = &self.slots[index];
                match slot.state {
                    SlotState::AnswerHeld { frame, .. } => Some((place(index, slot), index, frame)),
                    _ => None,
                }
            })
            .min_by_key(|(order, index, _)| (*order, *index));
        let Some((order, index, frame)) = oldest else {
            return Ok(());
        };
        if order.is_some_and(|order| self.preceded(session, order, seen)) {
            return Ok(());
        }
        let connection = ConnectionKey {
            session,
            generation,
        };
        // The frame carries the serial of the latest reception, not the
        // place of the first.
        let serial = match seen {
            Some(Seen {
                slot,
                serial: Some(serial),
                ..
            }) if slot == index => Some(serial),
            _ => self.slots[index]
                .publish_origin
                .filter(|(origin, _)| *origin == generation)
                .map(|(_, order)| order),
        };
        let effect = draft.publish_frame(connection, frame, serial)?;
        let next = match frame {
            OutboundFrame::Puback { .. } => Next::Ack { effect, connection },
            OutboundFrame::Pubrec {
                reason: AckReason::Success,
                ..
            } => Next::AwaitPubrel,
            _ => Next::End,
        };
        draft.released = Some(Released { slot: index, next });
        Ok(())
    }

    /// The places of the box a transition that is not receipt maintenance
    /// may ever fill: its capacity, less the two places receipt maintenance
    /// keeps when receipts are collected (the check of `step`). A plan
    /// larger than this waits for ever, even with the box empty.
    fn usable_effect_slots(&self) -> usize {
        let kept = if self.receipts.enabled { 2 } else { 0 };
        self.outbox.capacity().saturating_sub(kept)
    }

    /// `plan_answer_frame`, for an answer whose write nothing waits for.
    fn plan_answer(
        &self,
        slot: &Slot,
        frame: OutboundFrame,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        self.plan_answer_frame(slot, frame, draft).map(|_| ())
    }

    /// The frame that answers an exchange goes to the connection of the packet
    /// that it answers (`Slot::place_origin`), and to no other. If the client
    /// has left it, nothing is emitted, and the commit is reconciled all the
    /// same (ADR 0001): the client sends that packet again (MQTT-4.4.0-1), and
    /// the copy gets the answer.
    ///
    /// On the next connection, an answer that comes before the copy ends the
    /// exchange for the client, which gives the identifier to its next message.
    /// The copy arrives, then that message, which passes for another copy: the
    /// answer to the copy acknowledges it, and it is lost.
    fn plan_answer_frame(
        &self,
        slot: &Slot,
        frame: OutboundFrame,
        draft: &mut Draft,
    ) -> Result<Option<(EffectId, ConnectionKey)>, Stop> {
        let current = self.connection_of(slot.session);
        let asked = slot.place_origin.map(|(origin, _)| origin);
        let Some(generation) = current.filter(|_| current == asked) else {
            return Ok(None);
        };
        let connection = ConnectionKey {
            session: slot.session,
            generation,
        };
        let publish_order = slot
            .publish_origin
            .filter(|(origin, _)| *origin == generation)
            .map(|(_, order)| order);
        let effect = draft.publish_frame(connection, frame, publish_order)?;
        Ok(Some((effect, connection)))
    }

    fn plan_puback(
        &self,
        index: usize,
        finished: Finished,
        reason: PubackReason,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let slot = &self.slots[index];
        let frame = OutboundFrame::Puback {
            packet_id: slot.packet_id,
            reason,
        };
        if self.must_wait(slot) {
            return Ok(Change::Hold {
                slot: index,
                admission: Some(finished),
                frame,
                resent: false,
                publish_origin: None,
            });
        }
        match self.plan_answer_frame(slot, frame, draft)? {
            Some((effect, connection)) => Ok(Change::AckReady {
                slot: index,
                admission: finished,
                effect,
                connection,
            }),
            None => Ok(Change::End {
                slot: index,
                finished,
            }),
        }
    }

    /// Applies the result of a command, then lets the oldest held answer
    /// of the same session leave if the result answered or ended what
    /// preceded it (record 0050).
    fn plan_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        // Without a held answer the result plan is the plan: its change is
        // written straight into the place of this one's.
        if self.held_answers == 0 {
            return self.plan_result_change(effect, operation, reply, draft);
        }
        let planned = self.plan_result_change(effect, operation, reply, draft);
        let (index, seen) = match &planned {
            Ok(
                Change::Committed { slot, .. }
                | Change::AckReady { slot, .. }
                | Change::End { slot, .. },
            ) => (
                *slot,
                Some(Seen {
                    slot: *slot,
                    order: None,
                    serial: None,
                }),
            ),
            // The exchange stays without an answer, at its place.
            Ok(Change::Hold { slot, .. }) => (*slot, None),
            _ => return planned,
        };
        let session = self.slots[index].session;
        self.plan_held_release(session, seen, draft)?;
        planned
    }

    fn plan_result_change(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        // A result answers an effect this owner emitted in this run epoch.
        if effect.epoch != self.epoch
            || effect.owner != self.id
            || !issued(effect.sequence, self.counters.effect)
        {
            return Err(IMPOSSIBLE);
        }
        let contradiction = Stop::Fatal(CoreFault::ContradictoryOutcome { operation });
        if !self.lifecycle.is_empty()
            && let Some(change) = self.plan_session_result(effect, operation, reply, draft)?
        {
            return Ok(change);
        }
        if self.wills.has_flight()
            && let Some(change) = self.plan_will_result(effect, operation, reply, draft)?
        {
            return Ok(change);
        }
        if let Some(change) = self.plan_pubsub_result(effect, operation, reply, draft)? {
            return Ok(change);
        }
        let waiting = self.slot_by_op.get(&operation).copied();
        let Some(index) = waiting else {
            return self.plan_late_result(effect, operation, reply);
        };
        let slot = &self.slots[index];
        let Some(in_flight) = slot.in_flight() else {
            return Err(IMPOSSIBLE);
        };
        // A fenced release kept for its reissue is finished: a late answer
        // of it is judged as such, by the phase and the answers its slot
        // holds, whether or not the finished history still holds it.
        if in_flight.phase == CommandPhase::RejectedCertain {
            let kept = Finished::new(
                operation,
                in_flight.answers.clone(),
                CommandPhase::RejectedCertain,
                None,
            );
            return self.judge_late_result(&kept, effect, operation, reply);
        }
        // Only the effects emitted for this operation answer it. The answer
        // to a resolution the owner no longer retains is absorbed: the next
        // resolution answers again (ADR 0001).
        if !in_flight.answers.names(effect) {
            return Ok(Change::Nothing);
        }
        let outcome = match reply {
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
            StoreReply::Outcome(outcome) => *outcome,
        };
        let admission = matches!(slot.state, SlotState::AdmissionPending(..));
        let verdict = in_flight
            .phase
            .on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
        let finished =
            |phase, facts| Finished::new(operation, in_flight.answers.clone(), phase, facts);
        match (verdict, outcome) {
            (Verdict::Transition(CommandPhase::Committed), StoreOutcome::Committed(facts)) => {
                let expected = if admission {
                    CommitFacts::PublicationAdmitted {
                        publication: slot.publication,
                        exchange: slot.exchange,
                    }
                } else {
                    CommitFacts::InboundReleased {
                        exchange: slot.exchange,
                    }
                };
                if facts != expected {
                    return Err(contradiction);
                }
                draft.receipt_consumed = Some(operation);
                let packet_id = slot.packet_id;
                let reason = AckReason::Success;
                // The owner publishes what depends on the commit in this
                // transition: the command is consumed.
                let finished = finished(CommandPhase::Consumed, Some(facts));
                let change = if slot.retired {
                    Change::End {
                        slot: index,
                        finished,
                    }
                } else if admission {
                    if slot.qos == Qos::AtLeastOnce {
                        self.plan_puback(index, finished, slot.puback_reason(), draft)?
                    } else {
                        // PUBREC becomes eligible here and nowhere earlier.
                        let frame = OutboundFrame::Pubrec { packet_id, reason };
                        if self.must_wait(slot) {
                            Change::Hold {
                                slot: index,
                                admission: Some(finished),
                                frame,
                                resent: false,
                                publish_origin: None,
                            }
                        } else {
                            self.plan_answer(slot, frame, draft)?;
                            Change::Committed {
                                slot: index,
                                admission: finished,
                            }
                        }
                    }
                } else {
                    self.plan_answer(slot, OutboundFrame::Pubcomp { packet_id, reason }, draft)?;
                    Change::End {
                        slot: index,
                        finished,
                    }
                };
                if admission {
                    draft.queue_resolved = Some((operation, true));
                    self.queue_answered(operation, true, draft);
                    self.plan_claims_answer(operation, true, draft)?;
                    if !self.non_inline_targets_by_op.is_empty() {
                        draft.non_inline_resolved = Some((operation, true));
                    }
                }
                Ok(change)
            }
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(rejection),
            ) => {
                draft.receipt_consumed = Some(operation);
                let finished = finished(CommandPhase::RejectedCertain, None);
                if admission {
                    draft.queue_resolved = Some((operation, false));
                    self.queue_answered(operation, false, draft);
                    self.plan_claims_answer(operation, false, draft)?;
                    if !self.non_inline_targets_by_op.is_empty() {
                        draft.non_inline_resolved = Some((operation, false));
                    }
                }
                if slot.retired {
                    return Ok(Change::End {
                        slot: index,
                        finished,
                    });
                }
                if admission {
                    if slot.qos == Qos::AtLeastOnce {
                        return self.plan_puback(
                            index,
                            finished,
                            PubackReason::refusing(rejection),
                            draft,
                        );
                    }
                    // Nothing was admitted: the exchange ends and the
                    // client is told, as the protocol says.
                    let frame = OutboundFrame::Pubrec {
                        packet_id: slot.packet_id,
                        reason: AckReason::refusing(rejection),
                    };
                    if self.must_wait(slot) {
                        return Ok(Change::Hold {
                            slot: index,
                            admission: Some(finished),
                            frame,
                            resent: false,
                            publish_origin: None,
                        });
                    }
                    self.plan_answer(slot, frame, draft)?;
                    return Ok(Change::End {
                        slot: index,
                        finished,
                    });
                }
                // The exchange is still durably open and the client will
                // not send PUBREL again on a live connection. A fence that
                // a resolution of this owner set before the command arrived
                // ended the operation, not the release it was for: the
                // release is kept and issued again one resolution delay
                // later, under a fresh operation, as often as it is fenced
                // (ADR 0071, section 4). So is one that the end of its
                // session has overtaken: it ends with the session, or, if
                // that end is not committed after all, the store refuses it
                // again. Any other refusal would come back for the same
                // reason: the owner stops rather than prepare it again.
                let overtaken =
                    rejection == RejectReason::PreconditionFailed && self.is_ending(slot.session);
                if rejection != RejectReason::Fenced && !overtaken {
                    return Err(Stop::Fatal(CoreFault::ReleaseRefused {
                        operation,
                        reason: rejection,
                    }));
                }
                Ok(Change::ReleaseKept {
                    slot: index,
                    finished,
                    deadline: self.arm_deadline(draft)?,
                })
            }
            (Verdict::Transition(CommandPhase::Indeterminate), _) => Ok(Change::Await {
                slot: index,
                phase: CommandPhase::Indeterminate,
                resolution: None,
                armed: if in_flight.deadline().is_none() {
                    Some(self.arm_deadline(draft)?)
                } else {
                    None
                },
            }),
            // S0 retires no identity space: the store cannot report that
            // the detail of a result the exchange waits for is gone.
            _ => Err(IMPOSSIBLE),
        }
    }

    /// A result for an operation no exchange waits for. When the owner
    /// retains the operation, the result must agree with what it knows;
    /// otherwise it ended before the retained ones, the owner no longer
    /// sees what it established, and the result is absorbed.
    fn plan_late_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
    ) -> Result<Change, Stop> {
        let mut known: Option<&Finished> = match self.finished_by_op.as_ref() {
            Some(index) => index.get(&operation).map(|(item, _)| item),
            None => self
                .finished
                .iter()
                .filter(|item| item.operation == operation)
                .last(),
        };
        let of_a_delivery;
        if known.is_none() {
            of_a_delivery = self.pubsub.known(operation);
            known = of_a_delivery.as_ref();
        }
        let known = known.or_else(|| {
            self.slots
                .values()
                .filter_map(|slot| slot.admission.as_ref())
                .chain(self.release_retry_slots.iter().filter_map(|&idx| {
                    match &self.slots[idx].state {
                        SlotState::ReleaseRetry(finished) => Some(finished.as_ref()),
                        _ => None,
                    }
                }))
                .find(|finished| finished.operation == operation)
        });
        let Some(known) = known else {
            return Ok(Change::Nothing);
        };
        self.judge_late_result(known, effect, operation, reply)
    }

    /// Judges a late answer of `known`, an operation that finished: one
    /// it did not ask for is absorbed, one that contradicts how it
    /// finished is a fault.
    fn judge_late_result(
        &self,
        known: &Finished,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
    ) -> Result<Change, Stop> {
        if !known.answers.names(effect) {
            return Ok(Change::Nothing);
        }
        let outcome = match reply {
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
            StoreReply::Outcome(outcome) => *outcome,
        };
        if outcome == StoreOutcome::RetiredOutcomeUnavailable && self.receipts.retired(operation) {
            return Ok(Change::Nothing);
        }
        let contradiction = Stop::Fatal(CoreFault::ContradictoryOutcome { operation });
        let event = CommandEvent::StoreResult(OutcomeClass::of(&outcome));
        if known.phase.on(event) == Verdict::Fault {
            return Err(contradiction);
        }
        if let StoreOutcome::Committed(facts) = outcome
            && !known.facts_match(facts)
        {
            return Err(contradiction);
        }
        Ok(Change::Nothing)
    }

    fn plan_deadline(&self, token: DeadlineToken, draft: &mut Draft) -> Result<Change, Stop> {
        if !issued(token, self.counters.deadline) {
            return Err(IMPOSSIBLE);
        }
        if let Some(change) = self.plan_receipt_deadline(token, draft)? {
            return Ok(change);
        }
        if let Some(change) = self.plan_session_deadline(token, draft)? {
            return Ok(change);
        }
        if let Some(change) = self.plan_will_deadline(token, draft)? {
            return Ok(change);
        }
        if let Some(change) = self.plan_pubsub_deadline(token, draft)? {
            return Ok(change);
        }
        let waiting = self
            .slot_by_deadline
            .get(&token)
            .copied()
            .and_then(|index| {
                let held = self.slots[index].in_flight()?;
                (held.deadline() == Some(token)).then_some((index, held))
            });
        // A deadline of an operation that is resolved, or that a later
        // deadline replaced, is stale.
        let Some((slot, in_flight)) = waiting else {
            return Ok(Change::Nothing);
        };
        if in_flight.phase == CommandPhase::RejectedCertain {
            return self.plan_fenced_release_reissue(slot, in_flight, draft);
        }
        let Verdict::Transition(phase) = in_flight.phase.on(CommandEvent::ResultTimeout) else {
            return Err(IMPOSSIBLE);
        };
        // Each resolution has its own effect identity and arms the next
        // deadline, so that a resolution whose answer is held or lost is
        // followed by another. Its answer is admitted first (`ReplyRoom`).
        if !self.reply_admitted(draft) {
            return Err(sessions::no_reply_room());
        }
        let resolution = draft.emit(|| Effect::ResolveAndFence {
            operation: in_flight.operation,
        })?;
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: self.resolution_delay,
        })?;
        Ok(Change::Await {
            slot,
            phase,
            resolution: Some((deadline, resolution)),
            armed: None,
        })
    }

    /// Issues a kept fenced release again, one resolution delay after its
    /// fence, under a fresh operation; when no receipt control room is
    /// left, it waits for room as before. The exchange of a session that
    /// ended meanwhile goes, nothing being owed to it.
    fn plan_fenced_release_reissue(
        &self,
        slot: usize,
        fenced: &InFlight,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let refused = Finished::new(
            fenced.operation,
            fenced.answers.clone(),
            CommandPhase::RejectedCertain,
            None,
        );
        if self.slots[slot].retired {
            return Ok(Change::End {
                slot,
                finished: refused,
            });
        }
        if self.receipts.enabled && !self.receipts.control_available() {
            return Ok(Change::ReleaseDeferred { slot, refused });
        }
        self.plan_release(slot, Some(refused), draft)
    }

    fn plan_frame_result(
        &self,
        effect: EffectId,
        connection: ConnectionKey,
        progress: FrameProgress,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        if let Some(change) = self.plan_qos0_or_pubsub_frame(effect, connection, progress, draft)? {
            return Ok(change);
        }
        let failed = matches!(progress, FrameProgress::Failed);
        let completed = matches!(
            progress,
            FrameProgress::Written { confirmed, total } if total > 0 && confirmed == total
        );
        let ended = self.slot_by_effect.get(&effect).copied().and_then(|index| {
            let slot = &self.slots[index];
            let SlotState::AckPending {
                effect: held,
                connection: destination,
            } = slot.state
            else {
                return None;
            };
            (held == effect && destination == connection).then(|| (index, slot.admission.clone()))
        });
        // The receipt of a frame of the current connection is where the
        // next held answer of its session leaves (record 0050): each
        // acknowledgement released brings such a receipt.
        //
        // A failed write is terminal for its frame only. The connection
        // ends when its transport's close is applied (at K >= 1, on a
        // shard, at the detach fence), after the packets already read
        // from it: an acknowledgement read before the failure is still
        // received (MQTT-4.3.2-3, MQTT-4.4.0-1).
        let current = self.connection_of(connection.session) == Some(connection.generation);
        if (failed || completed)
            && let Some((slot, Some(finished))) = ended
        {
            if completed && current {
                self.plan_held_release(connection.session, None, draft)?;
            }
            return Ok(Change::End { slot, finished });
        }
        if current && !failed {
            self.plan_held_release(connection.session, None, draft)?;
        }
        Ok(Change::Nothing)
    }

    /// Checks a recovery page against the state and against itself. The
    /// application then cannot be refused.
    ///
    /// Each check looks a fact up in the table it joins, held and read so
    /// far: the indexes of the owner and of the recovery for what is held
    /// (`recovery_index`), and a `PageIndex` of the earlier facts of the
    /// page, built here and dropped with the check. The size of the table
    /// is checked first. `Owner::cost` still counts a comparison of each
    /// fact with every row of its table, a bound of this work.
    fn plan_recovery(&self, facts: &[RecoveredFact], last: bool) -> Result<Change, Stop> {
        let Some(mut order) = self.recovery.clone() else {
            return Err(IMPOSSIBLE);
        };
        let mut epoch_recovered = self.epoch_recovered;
        let mut limits = self.limits.is_some();
        let mut route_table = self.route_revision.is_some();
        let mut page = recovery_index::PageIndex::default();
        let held = &self.recovered;
        for fact in facts {
            order.admit(fact).map_err(|_| IMPOSSIBLE)?;
            let valid = match fact {
                RecoveredFact::ReceiptFrontier(closure) => {
                    closure.origin.incarnation == self.incarnation
                        && closure.origin.epoch < self.epoch
                }
                RecoveredFact::OutboundDelivery {
                    delivery,
                    target,
                    target_revision,
                    qos,
                    claim,
                    ..
                } => self.valid_outbound_fact(
                    *delivery,
                    *target,
                    *target_revision,
                    *qos,
                    *claim,
                    &page,
                ),
                RecoveredFact::Epoch { incarnation, epoch } => {
                    epoch_recovered = true;
                    *incarnation == self.incarnation && *epoch == self.epoch
                }
                RecoveredFact::Limits { .. } => {
                    limits = true;
                    true
                }
                RecoveredFact::RouteTable { .. } => {
                    route_table = true;
                    true
                }
                RecoveredFact::Route { topic, target, .. } => {
                    // A route twice would freeze a recipe with the same
                    // target twice: one delivery would be owed twice.
                    route_table
                        && crate::contract::topic::valid_filter(topic.as_slice())
                        && self.routes.len() + page.routes < self.routes.capacity()
                        && !self.route_by_key.contains_key(&(*target, topic.clone()))
                        && !page.route_keys.contains(&(*target, topic.as_slice()))
                }
                RecoveredFact::Session {
                    session,
                    client_id,
                    expiry,
                    detached,
                    ..
                } => {
                    self.session_metadata_valid(*expiry, *detached)
                        && self.sessions.len() + page.sessions < self.sessions.capacity()
                        && !self.session_by_id.contains_key(session)
                        && !self.session_by_client.contains_key(client_id)
                        && !page.session_ids.contains(session)
                        && !page.client_ids.contains(client_id.as_slice())
                }
                // A replay lasts no longer than the route of its filter, and
                // a filter has one at most.
                RecoveredFact::ReplayStream {
                    session, filter, ..
                } => {
                    let key = (*session, filter.as_slice());
                    (page.route_keys.contains(&key)
                        || self.route_by_key.contains_key(&(*session, filter.clone())))
                        && !self.replays.holds(*session, filter)
                        && !page.replays.contains(&key)
                }
                RecoveredFact::InboundExchange {
                    exchange,
                    packet_id,
                    ..
                } => {
                    // A generation of this epoch would meet one the owner
                    // is about to issue.
                    let older = generation_epoch(exchange.generation) < self.epoch.get();
                    self.slots.len() + page.exchanges < self.slots.capacity()
                        && (self.session_by_id.contains_key(&exchange.session)
                            || page.session_ids.contains(&exchange.session))
                        && !held.exchanges.contains(exchange)
                        && !self
                            .slot_by_key
                            .contains_key(&(exchange.session, *packet_id))
                        && !page.exchange_ids.contains(exchange)
                        && !page.exchange_keys.contains(&(exchange.session, *packet_id))
                        && older
                }
                RecoveredFact::Operation { operation, .. } => {
                    operation.incarnation() == self.incarnation && operation.epoch() < self.epoch
                }
            };
            if !valid {
                return Err(IMPOSSIBLE);
            }
            page.note(fact);
        }
        if last {
            // An inventory is closed only when it named the run epoch, the
            // limits and the route table: an admission needs all three.
            if !(epoch_recovered && limits && route_table) {
                return Err(IMPOSSIBLE);
            }
            // Every route leads to a session of the inventory.
            let named = |target: SessionId| {
                self.session_by_id.contains_key(&target) || page.session_ids.contains(&target)
            };
            let held_routes = self.routes.as_slice().iter().map(|route| route.target);
            let read_routes = facts.iter().filter_map(|fact| match fact {
                RecoveredFact::Route { target, .. } => Some(*target),
                _ => None,
            });
            if !held_routes.chain(read_routes).all(named) {
                return Err(IMPOSSIBLE);
            }
        }
        Ok(Change::Recover)
    }

    /// Applies a planned transition's state mutations. The caller dispatches or
    /// publishes `draft.effects` immediately afterward so this body stays
    /// non-generic across concrete sinks.
    #[expect(
        clippy::too_many_arguments,
        reason = "the step hands the apply its plan, revision, input and dispatch mode explicitly"
    )]
    fn apply_draft<'o>(
        &mut self,
        draft: &mut Draft,
        change: &mut Change,
        revision: Revision,
        input: &mut Option<Input>,
        reservation: Option<EffectReservation>,
        use_direct_sink: bool,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> Result<Progress, CoreFault> {
        // The draft's fields are read where the plan left them: nothing
        // below writes the draft.
        let effect_count = draft.effects.count;
        let mut inline_outcome = draft.inline_outcome.take();
        if !use_direct_sink {
            let reserved = match reservation {
                Some(key) => self
                    .outbox
                    .remaining(key)
                    .map_err(|_| CoreFault::ReservationOverrun)?,
                None => 0,
            };
            if reserved != effect_count {
                return Err(CoreFault::ReservationOverrun);
            }
        }

        // A release that leaves its slot in place is applied first: the
        // change may remove a slot and move the last one. One that removes
        // its slot is applied after the change, unless the change removes
        // a slot of a smaller index: the larger index is removed first, so
        // that neither removal moves the slot of the other.
        let after = match (draft.released, &*change) {
            (
                Some(Released {
                    slot,
                    next: Next::End,
                }),
                Change::End { slot: ended, .. },
            ) => slot < *ended,
            (
                Some(Released {
                    next: Next::End, ..
                }),
                _,
            ) => true,
            _ => false,
        };
        if !after && let Some(released) = draft.released {
            self.apply_release(released)?;
        }
        let lent = match &*change {
            Change::Pubsub(pubsub::Change::Qos0Direct {
                effect,
                publication,
                to,
                bytes,
                ..
            }) => {
                let (publication, bytes) = (*publication, *bytes);
                Some((*effect, *to, LiveFrame::Whole { publication, bytes }))
            }
            _ => None,
        };
        // An inline claim takes the PUBLISH's bytes when it is applied, and so
        // does a message that memory keeps: the command then shares them.
        let admitted = match &*change {
            Change::Admit {
                in_flight,
                inline_claims,
                unclaimed,
                ..
            } => {
                let kept = unclaimed.as_ref().is_some_and(|u| !u.kept.is_empty());
                Some((in_flight.answers.persist, inline_claims.is_empty() && !kept))
            }
            _ => None,
        };
        // Of the command and of the slot.
        let digest = match &*change {
            Change::Admit { qos, .. } if *qos == Qos::ExactlyOnce => Self::digest_of(input),
            _ => None,
        };
        if let Some((persist, false)) = admitted {
            Self::lend_admitted_payload(draft, persist, input, digest, false)?;
        }
        // That one knows its connection, on the usual path.
        let known = matches!(change, Change::Pubsub(pubsub::Change::Written { .. }));
        let passed = match input.as_ref() {
            Some(&Input::FrameResult {
                effect,
                connection,
                progress,
            }) if !known && !matches!(progress, FrameProgress::Failed) => {
                Some((connection, effect))
            }
            _ => None,
        };
        // The answer of a Will frees more than the places of its copies.
        let of_will = matches!(&*change, Change::Will(_));
        self.apply_change(change, digest, input, oracle)?;
        if let Some((connection, effect)) = passed {
            self.frames_passed(connection, effect);
        }
        if let Some((operation, queue)) = draft.queue_planned.take() {
            self.apply_queue(operation, *queue, oracle);
        }
        if let Some((effect, connection, frame)) = lent {
            Self::emit_lent_qos0(draft, effect, connection, frame, input)?;
        }
        if let Some((persist, true)) = admitted {
            Self::lend_admitted_payload(draft, persist, input, digest, true)?;
        }
        // `Change::Nothing` absorbed the input only if the plan recorded
        // nothing else in the draft either: a close (a generation closed
        // before it was bound is remembered), a release, a receipt, a
        // claim outcome or a drawn identity is applied all the same.
        if self.last_step_absorbed
            && (draft.closed.is_some()
                || draft.released.is_some()
                || inline_outcome.is_some()
                || draft.delegated_inline_resolved.is_some()
                || draft.non_inline_resolved.is_some()
                || draft.receipt_issued.is_some()
                || draft.receipt_consumed.is_some()
                || draft.counters != self.counters)
        {
            self.last_step_absorbed = false;
        }
        let has_non_inline = of_will
            || draft
                .non_inline_resolved
                .as_ref()
                .is_some_and(|(op, _)| self.non_inline_targets_by_op.contains_key(op));
        if let Some(outcome) = inline_outcome.take() {
            self.apply_inline_claim_outcome(outcome, has_non_inline)?;
        }
        if let Some((operation, committed)) = draft.delegated_inline_resolved
            && let Some(batch) = self.delegated_inline_by_op.remove(&operation)
        {
            if !self.delegated_inline_unknown.is_empty() {
                self.delegated_inline_unknown.remove(&operation);
            }
            for claim in &batch.claims {
                if let Some(count) = self.delegated_inline_by_session.get_mut(&claim.target) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        self.delegated_inline_by_session.remove(&claim.target);
                    }
                }
            }
            if committed {
                self.last_delegated_committed = Some(batch);
                if !has_non_inline {
                    self.last_step_may_unblock_work = false;
                }
            } else {
                if let Some(oracle_ref) = oracle.as_deref_mut() {
                    for claim in &batch.claims {
                        oracle_ref.rollback(claim.target, claim.packet_id);
                    }
                }
                self.last_delegated_rejected = Some(batch);
            }
        }
        if let Some((operation, committed)) = draft.non_inline_resolved
            && let Some((publication, Unclaimed { read, kept })) =
                self.non_inline_targets_by_op.remove(&operation)
        {
            self.wide_admissions -= usize::from(read.len() >= MIN_WIDE_TARGETS);
            self.pubsub
                .close_stored(publication, read.iter().map(|to| to.session));
            for FromStore {
                session: target,
                at_qos0,
                ..
            } in read
            {
                if at_qos0 {
                    self.pubsub.stored_qos0.remove_one(target);
                    if self.session_by_id.contains_key(&target) {
                        self.stored_qos0_known(target, committed);
                    }
                }
                if committed {
                    if self.delegated_deliveries
                        && let Some(oracle_ref) = oracle.as_deref_mut()
                    {
                        oracle_ref.mark_ineligible(target);
                    }
                    // A target retired meanwhile owes nothing.
                    if self.session_by_id.contains_key(&target) {
                        self.mark_session_dirty_from(target, publication);
                        self.push_inline_ready_target(target);
                        self.last_step_may_unblock_work = true;
                    }
                }
            }
            for keep in kept {
                self.kept_answered(operation, publication, keep, committed);
            }
        }
        if after && let Some(released) = draft.released {
            self.apply_release(released)?;
        }
        if let Some((operation, committed)) = draft.queue_resolved {
            self.settle_queue(operation, committed);
            self.retained_decided(operation, committed);
        }
        if let Some(step) = draft.qos0_queues.take() {
            self.apply_queues(*step);
        }
        self.receipts.apply_issued(draft.receipt_issued)?;
        self.receipts.consume(draft.receipt_consumed)?;
        if let Some(connection) = draft.closed {
            for flight in &mut self.lifecycle {
                if flight.connection == connection {
                    flight.connection_closed = true;
                }
            }
            // Closing a generation is terminal for its queued/emitting
            // ACKs, even if the adapter never accepted their Outbox effect.
            // Uncertain admissions are deliberately kept for reconciliation.
            self.finish_closed_acks(connection)?;
            if let Some(index) = self.session_of(connection) {
                let session = self.sessions.as_slice()[index].id;
                self.keep_discovery_of(session, connection);
            }
            for (_, _, done) in self.pubsub.close(connection, &*self.work) {
                self.remember_finished(done)?;
            }
            self.pubsub.start_continuation(draft.closed_continuation);
            if let Some(session) = self.session_of(connection) {
                self.set_session_connection(session, None)?;
            }
            self.remember_closed(connection)?;
        }
        if !self.pubsub.qos0_holds_told.is_empty()
            && let Some(oracle) = oracle.as_deref_mut()
        {
            for (session, stored, awaits) in self.pubsub.qos0_holds_told.drain(..) {
                // From this step on, the session is read from the store before
                // anything of it is claimed.
                if stored {
                    oracle.mark_ineligible(session);
                }
                oracle.hold_qos0(session, stored, awaits);
            }
        }
        self.counters = draft.counters;
        self.revision = revision;
        Ok(draft.progress)
    }

    /// Applies the planned change, taken out of the place where the plan
    /// left it. `digest`: what the message of an admission at QoS 2 says.
    fn apply_change<'o>(
        &mut self,
        change: &mut Change,
        digest: Option<MessageDigest>,
        input: &mut Option<Input>,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + 'o)>,
    ) -> Result<(), CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        match core::mem::replace(change, Change::Nothing) {
            Change::Session(change) => self.apply_session(*change)?,
            Change::Receipts(change) => self.apply_receipts(*change)?,
            Change::Pubsub(change) => {
                let input_ref = input.as_mut().ok_or(STALE)?;
                self.apply_pubsub(change, input_ref)?;
                self.queue_input_applied(input_ref);
                // What the store released may let a refused Will in
                // (record 0071); with no such Will, two fields are read.
                if self.will_waits_for_stored() && Self::returns_stored(input_ref) {
                    self.will_stored_released();
                }
            }
            Change::Will(change) => self.apply_will(*change, oracle)?,
            Change::Nothing => {
                self.last_step_may_unblock_work = false;
                self.last_step_absorbed = true;
            }
            Change::MessageClock(now) => {
                // A page is asked for at an instant, so none was before this one.
                if self.message_now.replace(now).is_none() {
                    self.wake_replays();
                }
                // A copy evicted in front of a sendable one leaves its
                // session work: it is named, as every removal names it.
                for target in self.evict_expired_cache(now) {
                    if !self.session_provably_idle_work(target) {
                        self.push_ready_target_once(target);
                    }
                }
            }
            Change::Recover => {
                let Some(Input::Recovery { facts, last }) = input.as_ref() else {
                    return Err(STALE);
                };
                for fact in facts.as_slice() {
                    self.recover(fact)?;
                    self.recovered.note(fact);
                }
                if *last {
                    self.recovery = None;
                    self.recovered = recovery_index::RecoveryIndex::default();
                    self.recompute_coverage();
                }
            }
            Change::Establish { session } => {
                self.push_session(*session)?;
            }
            Change::Bind {
                session,
                connection,
            } => {
                self.set_session_connection(session, Some(connection))?;
            }
            Change::Unbind { session } => {
                self.set_session_connection(session, None)?;
            }
            Change::Admit {
                session,
                packet_id,
                exchange,
                publication,
                qos,
                publish_origin,
                unmatched,
                retain,
                cost,
                in_flight,
                inline_claims,
                unclaimed,
            } => {
                // The one that its client has forgotten, at QoS 1
                // (`belongs_to`). Its command goes on, for its receivers.
                if let Some(old) = self.slot_by_key.remove(&(session, packet_id)) {
                    debug_assert_eq!(self.slots[old].qos, Qos::AtLeastOnce);
                    self.slots[old].replaced = true;
                }
                // The plan checked the account and the table.
                let lease = self.leases.reserve(cost).map_err(|_| STALE)?;
                let op = in_flight.operation;
                let Some(Input::Packet {
                    packet: InboundPacket::Publish { topic, .. },
                    ..
                }) = input
                else {
                    return Err(STALE);
                };
                let topic = topic.clone();
                // Committed, it ends the older ones of its topic.
                if retain {
                    self.pubsub.retained.admitted_behind(&in_flight, &topic);
                } else {
                    self.pubsub.retained.awaits_later(session, &topic, op);
                }
                self.push_slot(|| Slot {
                    session,
                    packet_id,
                    exchange,
                    publication,
                    qos,
                    publish_origin: Some(publish_origin),
                    place_origin: Some(publish_origin),
                    unmatched,
                    retain,
                    lease,
                    admission: None,
                    release_preparations: 0,
                    state: SlotState::AdmissionPending(in_flight, topic),
                    retired: false,
                    digest,
                    replaced: false,
                })?;
                let Unclaimed { read, kept } =
                    unclaimed.map_or_else(Unclaimed::default, |unclaimed| *unclaimed);
                if !inline_claims.is_empty() || !kept.is_empty() {
                    let Some(Input::Packet {
                        packet:
                            InboundPacket::Publish {
                                topic,
                                payload,
                                expiry,
                                properties,
                                ..
                            },
                        ..
                    }) = input.take()
                    else {
                        return Err(STALE);
                    };
                    let message = (topic, payload, expiry, properties);
                    self.apply_claims(op, publication, inline_claims, &kept, message)?;
                }
                if !read.is_empty() {
                    for &FromStore {
                        session: target,
                        at_qos0,
                        ..
                    } in &read
                    {
                        if at_qos0 {
                            self.pubsub.stored_qos0.add_one(target);
                        }
                        if self.delegated_deliveries
                            && let Some(oracle_ref) = oracle.as_deref_mut()
                        {
                            oracle_ref.mark_ineligible(target);
                        }
                        self.mark_session_dirty(target, false);
                    }
                    self.pubsub
                        .open_stored(publication, read.iter().map(|to| to.session));
                    let wide = read.len() >= MIN_WIDE_TARGETS;
                    self.wide_admissions += usize::from(wide);
                    self.message_went(wide);
                }
                if !read.is_empty() || !kept.is_empty() {
                    self.non_inline_targets_by_op
                        .insert(op, (publication, Unclaimed { read, kept }));
                }
            }
            Change::Committed { slot, admission } => {
                if !matches!(
                    self.slots.get(slot).map(|h| &h.state),
                    Some(SlotState::AdmissionPending(..))
                ) {
                    return Err(STALE);
                }
                self.store_returned(slot, &admission);
                self.slots[slot].admission = Some(admission);
                self.await_pubrel(slot)?;
            }
            Change::Replay {
                slot,
                publish_origin,
            } => {
                // A held answer follows the PUBLISH received last.
                self.unindex_closing(slot);
                let held = self.slots.get_mut(slot).ok_or(STALE)?;
                held.publish_origin = Some(publish_origin);
                if held.place_origin.map(|(origin, _)| origin) != Some(publish_origin.0) {
                    held.place_origin = Some(publish_origin);
                }
                self.index_closing(slot);
            }
            Change::AckReady {
                slot,
                admission,
                effect,
                connection,
            } => {
                let Some(current) = self.slots.get(slot) else {
                    return Err(STALE);
                };
                if !matches!(current.state, SlotState::AdmissionPending(..))
                    || current.qos != Qos::AtLeastOnce
                {
                    return Err(STALE);
                }
                self.store_returned(slot, &admission);
                self.return_payload(slot)?;
                self.unindex_slot_state(slot);
                let held = &mut self.slots[slot];
                held.admission = Some(admission);
                held.state = SlotState::AckPending { effect, connection };
                self.index_slot_state(slot);
            }
            Change::Hold {
                slot,
                admission,
                frame,
                resent,
                publish_origin,
            } => {
                let Some(current) = self.slots.get(slot) else {
                    return Err(STALE);
                };
                // A first answer is held with the result that produced it;
                // a PUBREC sent again, for an exchange that awaits PUBREL.
                let expected = match (resent, &current.state) {
                    (false, SlotState::AdmissionPending(..)) => admission.is_some(),
                    (true, SlotState::AwaitPubrel) => admission.is_none(),
                    _ => false,
                };
                if !expected {
                    return Err(STALE);
                }
                if let Some(admission) = &admission {
                    self.store_returned(slot, admission);
                    self.return_payload(slot)?;
                }
                self.unindex_slot_state(slot);
                let held = &mut self.slots[slot];
                if admission.is_some() {
                    held.admission = admission;
                }
                if publish_origin.is_some() {
                    held.publish_origin = publish_origin;
                    held.place_origin = publish_origin;
                }
                held.state = SlotState::AnswerHeld { frame, resent };
                self.index_slot_state(slot);
            }
            Change::End { slot, finished } => {
                if matches!(input.as_ref(), Some(Input::FrameResult { .. })) {
                    self.last_step_may_unblock_work = false;
                }
                let lease = self.slots.get(slot).ok_or(STALE)?.lease;
                if self.leases.release(lease) != Ok(ReleaseOutcome::Released) {
                    return Err(STALE);
                }
                self.store_returned(slot, &finished);
                let admission = self.remove_slot_at(slot)?;
                // The operations of the exchange stay visible, the latest
                // last.
                if let Some(admission) = admission
                    && admission.operation != finished.operation
                {
                    self.remember_finished(admission)?;
                }
                self.remember_finished(finished)?;
            }
            Change::Await {
                slot,
                phase,
                resolution,
                armed,
            } => {
                if !matches!(
                    self.slots.get(slot).map(|h| &h.state),
                    Some(SlotState::AdmissionPending(..) | SlotState::ReleasePending(_))
                ) {
                    return Err(STALE);
                }
                self.unindex_slot_state(slot);
                let held = &mut self.slots[slot];
                let (SlotState::AdmissionPending(in_flight, _)
                | SlotState::ReleasePending(in_flight)) = &mut held.state
                else {
                    return Err(STALE);
                };
                let unknown_now = in_flight.phase == CommandPhase::Submitted
                    && phase == CommandPhase::Indeterminate;
                let operation = in_flight.operation;
                in_flight.still_unknown(phase, resolution, armed);
                self.index_slot_state(slot);
                if unknown_now {
                    self.claims_unknown(operation);
                }
            }
            Change::ReleaseDeferred { slot, refused } => {
                if self.slots.get(slot).is_none() {
                    return Err(STALE);
                }
                self.unindex_slot_state(slot);
                self.slots[slot].state = SlotState::ReleaseRetry(alloc::boxed::Box::new(refused));
                self.index_slot_state(slot);
            }
            Change::ReleaseKept {
                slot,
                finished,
                deadline,
            } => {
                if !matches!(
                    self.slots.get(slot).map(|h| &h.state),
                    Some(SlotState::ReleasePending(_))
                ) {
                    return Err(STALE);
                }
                self.unindex_slot_state(slot);
                if let SlotState::ReleasePending(in_flight) = &mut self.slots[slot].state {
                    in_flight.phase = CommandPhase::RejectedCertain;
                    in_flight.deadline = deadline;
                }
                self.index_slot_state(slot);
                self.remember_finished(finished)?;
            }
            Change::ReleaseWake { continuation } => {
                self.release_continuation = Some(continuation);
                self.release_continuations_started = true;
            }
            Change::ReleaseYield => self.release_continuation = None,
            Change::ReleaseRequested { slot, pubrel } => {
                if !matches!(
                    self.slots.get(slot).map(|h| &h.state),
                    Some(SlotState::AwaitPubrel | SlotState::AnswerHeld { resent: true, .. })
                ) {
                    return Err(STALE);
                }
                self.unindex_slot_state(slot);
                self.slots[slot].state = SlotState::ReleaseRequested;
                if pubrel.is_some() {
                    self.slots[slot].place_origin = pubrel;
                }
                self.index_slot_state(slot);
                debug_assert!(self.requested_releases_consistent());
            }
            Change::Release {
                resumed,
                slot,
                in_flight,
                refused,
                pubrel,
            } => {
                if self.slots.get(slot).is_none() {
                    return Err(STALE);
                }
                if self.slots[slot].state == SlotState::ReleaseRequested {
                    self.release_cursor = slot.saturating_add(1);
                }
                self.unindex_slot_state(slot);
                let held = &mut self.slots[slot];
                held.state = SlotState::ReleasePending(in_flight);
                if pubrel.is_some() {
                    held.place_origin = pubrel;
                }
                if resumed {
                    self.release_continuation = None;
                }
                held.release_preparations = held.release_preparations.saturating_add(1);
                self.index_slot_state(slot);
                debug_assert!(!resumed || self.requested_releases_consistent());
                if let Some(refused) = refused {
                    self.remember_finished(*refused)?;
                }
            }
            Change::PubrelAgain { slot, pubrel } => {
                self.slots.get_mut(slot).ok_or(STALE)?.place_origin = Some(pubrel);
            }
        }
        Ok(())
    }

    /// A command of the exchange at `slot` committed. The admission of a
    /// retained publication cleared or replaced a retained value; the release
    /// of the exchange returned the topic and the properties it kept, unless a
    /// delivery keeps them. A Will refused for message references or payload
    /// bytes may wait for either (record 0071).
    fn store_returned(&mut self, slot: usize, committed: &Finished) {
        if self.will_waits_for_stored()
            && committed.phase == CommandPhase::Consumed
            && match committed.facts {
                Some(CompactFacts::PublicationAdmitted { .. }) => self.slots[slot].retain,
                Some(CompactFacts::InboundReleased { .. }) => true,
                _ => false,
            }
        {
            self.will_stored_released();
        }
    }

    /// A held answer left: its exchange goes where the answer takes it.
    fn apply_release(&mut self, released: Released) -> Result<(), CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        let Some(current) = self.slots.get(released.slot) else {
            return Err(STALE);
        };
        if !matches!(current.state, SlotState::AnswerHeld { .. }) {
            return Err(STALE);
        }
        match released.next {
            Next::Ack { effect, connection } => {
                self.unindex_slot_state(released.slot);
                self.slots[released.slot].state = SlotState::AckPending { effect, connection };
                self.index_slot_state(released.slot);
            }
            Next::AwaitPubrel => self.await_pubrel(released.slot)?,
            Next::End => self.end_held(released.slot)?,
        }
        Ok(())
    }

    /// The exchange at `index` now awaits the PUBREL of its client.
    fn await_pubrel(&mut self, index: usize) -> Result<(), CoreFault> {
        self.return_payload(index)?;
        self.unindex_slot_state(index);
        self.slots[index].state = SlotState::AwaitPubrel;
        self.index_slot_state(index);
        Ok(())
    }

    /// The store answered the publication of the exchange at `index`, which is
    /// no longer in this process. The lease keeps the exchange and returns all
    /// its bytes, as the lease of an exchange recovered from the store
    /// holds none (record 0061): the answer may wait for a client that reads
    /// nothing, and the publications of the others need the room meanwhile.
    fn return_payload(&mut self, index: usize) -> Result<(), CoreFault> {
        let kept = Credits::new(PayloadBytes::ZERO, ExchangeSlots::new(1));
        let held = &mut self.slots[index];
        held.lease = (self.leases)
            .lighten(held.lease, kept)
            .ok_or(CoreFault::StalePlan)?;
        Ok(())
    }

    /// Ends an exchange whose answer was held: its lease returns and the
    /// operation its result ended stays visible to a late result.
    fn end_held(&mut self, index: usize) -> Result<(), CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        let lease = {
            let held = self.slots.get(index).ok_or(STALE)?;
            if held.admission.is_none() {
                return Err(STALE);
            }
            held.lease
        };
        if self.leases.release(lease) != Ok(ReleaseOutcome::Released) {
            return Err(STALE);
        }
        let finished = self.remove_slot_at(index)?.ok_or(STALE)?;
        self.remember_finished(finished)
    }

    /// Ends the exchanges the close of `connection` ends, in slot order:
    /// a held answer goes where it would have taken the exchange, and a
    /// PUBACK not yet written is dropped. Only the slots listed for the
    /// generation are examined (`closing_slots`); none is examined, and
    /// nothing allocated, for a connection that has none.
    fn finish_closed_acks(&mut self, connection: ConnectionGeneration) -> Result<(), CoreFault> {
        let Some(candidates) = self.closing_slots(connection) else {
            return Ok(());
        };
        // A bound connection ends the exchanges of its own session only.
        let session = self
            .session_of(connection)
            .map(|index| self.sessions.as_slice()[index].id);
        for (done, index) in candidates.iter().enumerate() {
            if let Err(fault) = self.finish_closed_ack(connection, session, index) {
                // The exchanges not reached stay indexed as they are.
                for later in candidates.iter().skip(done) {
                    self.index_closing(later);
                }
                return Err(fault);
            }
        }
        Ok(())
    }

    fn finish_closed_ack(
        &mut self,
        connection: ConnectionGeneration,
        session: Option<SessionId>,
        index: usize,
    ) -> Result<(), CoreFault> {
        let Some(held) = self.slots.get(index) else {
            return Ok(());
        };
        if session.is_some_and(|session| held.session != session) {
            self.index_closing(index);
            return Ok(());
        }
        match held.state {
            SlotState::AnswerHeld { frame, .. }
                if held
                    .publish_origin
                    .is_some_and(|(origin, _)| origin == connection) =>
            {
                if matches!(
                    frame,
                    OutboundFrame::Pubrec {
                        reason: AckReason::Success,
                        ..
                    }
                ) {
                    self.await_pubrel(index)?;
                } else {
                    self.end_held(index)?;
                }
            }
            SlotState::AckPending {
                connection: key, ..
            } if key.generation == connection => {
                let lease = held.lease;
                if held.admission.is_none() {
                    return Err(CoreFault::StalePlan);
                }
                if self.leases.release(lease) != Ok(ReleaseOutcome::Released) {
                    return Err(CoreFault::StalePlan);
                }
                let finished = self.remove_slot_at(index)?.ok_or(CoreFault::StalePlan)?;
                self.remember_finished(finished)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Adds one fact of a page the plan accepted.
    fn recover(&mut self, fact: &RecoveredFact) -> Result<(), CoreFault> {
        const STALE: CoreFault = CoreFault::StalePlan;
        if let Some(order) = self.recovery.as_mut() {
            order.admit(fact).map_err(|_| STALE)?;
        }
        match fact {
            RecoveredFact::OutboundDelivery {
                delivery,
                target,
                target_revision,
                qos,
                claim,
                expiry,
                cause,
                order_rev,
            } => self.add_outbound_fact(
                crate::contract::pubsub::WorkCursor {
                    order_rev: *order_rev,
                    delivery: *delivery,
                },
                *target,
                *target_revision,
                *cause,
                (*qos, *claim, *expiry),
            )?,
            RecoveredFact::Epoch { .. } => self.epoch_recovered = true,
            RecoveredFact::Limits {
                max_targets_per_admission,
                max_topic_bytes,
                max_payload_bytes,
            } => {
                self.limits = Some(ShardLimits {
                    max_targets: *max_targets_per_admission,
                    max_topic_bytes: *max_topic_bytes,
                    max_payload_bytes: *max_payload_bytes,
                });
            }
            RecoveredFact::RouteTable { revision } => self.route_revision = Some(*revision),
            RecoveredFact::Route {
                topic,
                target,
                target_revision,
                max_qos,
                options,
            } => {
                let route = Route {
                    fully_covered: true,
                    topic: topic.clone(),
                    target: *target,
                    target_revision: *target_revision,
                    max_qos: *max_qos,
                    options: *options,
                };
                self.push_route(route)?;
            }
            RecoveredFact::Session {
                session,
                client_id,
                revision,
                expiry,
                opened_by,
                detached,
                owner,
            } => {
                let session = Session {
                    owner: owner.clone(),
                    queued_messages: 0,
                    id: *session,
                    client_id: client_id.clone(),
                    revision: *revision,
                    connection: None,
                    expiry: *expiry,
                    opened_by: *opened_by,
                    detached: detached.map(alloc::boxed::Box::new),
                    will_managed: false,
                    will_armed: false,
                    acks: SmallIndexSet::default(),
                };
                self.push_session(session)?;
            }
            RecoveredFact::ReplayStream {
                session,
                filter,
                cutoff_rev,
            } => self.recover_replay(*session, filter.clone(), *cutoff_rev),
            RecoveredFact::InboundExchange {
                exchange,
                packet_id,
                publication,
                // The one durable phase: the admission is committed.
                phase: _,
                digest,
            } => {
                // One lease per durable row, in the slot of its rank. The
                // payload of the exchange never entered this process.
                let lease = LeaseKey {
                    account: self.leases.account().id(),
                    slot: u32::try_from(self.slots.len()).map_err(|_| STALE)?,
                    generation: LeaseGeneration::new(0),
                };
                let cost = Credits::new(PayloadBytes::ZERO, ExchangeSlots::new(1));
                self.leases.restore(lease, cost).map_err(|_| STALE)?;
                self.push_slot(|| Slot {
                    session: exchange.session,
                    packet_id: *packet_id,
                    exchange: *exchange,
                    publication: *publication,
                    qos: Qos::ExactlyOnce,
                    publish_origin: None,
                    place_origin: None,
                    unmatched: false,
                    retain: false,
                    lease,
                    admission: None,
                    release_preparations: 0,
                    state: SlotState::AwaitPubrel,
                    retired: false,
                    digest: Some(*digest),
                    replaced: false,
                })?;
            }
            // What an older epoch established about its operations
            // changes nothing here: a committed admission is found through
            // its exchange, and no operation of a closed epoch executes.
            RecoveredFact::Operation { .. } | RecoveredFact::ReceiptFrontier(_) => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod changes_together;
#[cfg(test)]
mod close_work;
#[cfg(test)]
mod collector_room;
#[cfg(test)]
mod grant_pins;
#[cfg(test)]
mod held_repeat;
#[cfg(test)]
mod ready_work;
#[cfg(test)]
mod recovery_reference;
#[cfg(test)]
mod registry_fidelity;
#[cfg(test)]
mod registry_guards;
#[cfg(test)]
mod release_overtaken;
#[cfg(test)]
mod release_requested;
#[cfg(test)]
mod release_wake;
#[cfg(test)]
mod route_work;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod wide_commands;
