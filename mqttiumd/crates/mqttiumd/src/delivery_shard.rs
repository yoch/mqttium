//! Resident multi-core `DeliveryShard` worker threads and lock-free
//! `InlineClaimLease` oracle (record 0066).
//!
//! Each shard owns an independent deterministic `Owner` (`LogicalOwnerId(1..=K)`),
//! a dedicated SPSC `ShardStoreHandle` to the single exclusive `Writer`, a
//! direct `ShardInbox` fed by I/O reactor threads (`PUBACK`/`PUBREC`/`PUBCOMP`
//! and shard-owned `Written` receipts), and cloneable `OutgoingHandle`s to
//! enqueue outbound `PUBLISH`/`PUBREL` frames straight onto subscriber sockets.

#[cfg(feature = "model-trace")]
pub(crate) mod lease_trace;
mod notices;

use notices::Notices;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, TryRecvError, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::sync::{
    Arc as SyncArc, AtomicBool as SyncAtomicBool, AtomicU32 as SyncAtomicU32,
    AtomicU64 as SyncAtomicU64, Mutex as SyncMutex, Ordering as SyncOrdering,
};

use mqttiumd_contract::access::SharedAccess;
use mqttiumd_contract::capacity::{BoundedVec, PayloadBytes, WorkUnits};
use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::effects::{
    CloseReason, Effect, EffectSink, FrameProgress, Input, Outbox, OwnedEffect, SubmitBlock,
    SubmitResult,
};
use mqttiumd_contract::flat_map::{ScopedFlatMap, SegmentedMap, SegmentedSet};
use mqttiumd_contract::ids::{
    AccountId, ConnectionGeneration, ConnectionKey, DeadlineToken, EffectId, LogicalDuration,
    LogicalOwnerId, LogicalTime, OperationId, OutboundPacketId, Revision, SessionId,
};
use mqttiumd_contract::live::{Freed, LiveFrame, OutputMark, Qos0Frame};
use mqttiumd_contract::message_expiry::{ExpiredDelivery, MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{InboundPacket, OutboundFrame, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
#[cfg(test)]
use mqttiumd_contract::pubsub::LiveOrigin;
use mqttiumd_contract::pubsub::{PubackTarget, Qos0DropReason, Qos0Origin};
use mqttiumd_contract::step::{StepOutcome, TurnGrant};
use mqttiumd_core::filter_hash::FilterKey;
use mqttiumd_core::owner::{
    DelegatedClaim, DelegatedInlineBatch, DelegatedQos0Batch, DelegatedQos0Target,
    InlineClaimOracle, Owner, OwnerConfig, Reader, RecoveredClaims, ShardAckProgress, ShardLimits,
    ShardStepOutcome,
};
use mqttiumd_store_api::ReadPhase;
use serde_json::json;

use crate::codec::{self, Bounds, Packet, Version};
use crate::emission::{Lent, Taken};
use crate::events::Events;
use crate::net::{
    self, OutgoingHandle, ShardInbox, ShardIoEvent, ShardIoRoute, Write, WriteExpiry, WriteReport,
    Written,
};
use crate::runtime::room::{Outputs, RoomWatch};
use crate::runtime::timers::Timers;
use crate::runtime::turns::ReadLine;
use crate::runtime::waiting_frames::{FrameLink, waiting_frames};
use crate::runtime::{Fewest, FrameKind, Limits, StopPhase, StopWait};
use crate::session_time::BrokerClock;
use crate::wake::{Signalled, Wake};
use crate::writer::{
    ControlRequest, ControlResponse, Failure, Request, Response, ShardStoreHandle,
};

/// Maximum configurable resident delivery shards (`--delivery-shards 0..=16`).
pub const MAX_DELIVERY_SHARDS: usize = 16;

pub(crate) const COORD_CHANNEL_CAP: usize = 4_096;
const IDLE_TICK: Duration = Duration::from_millis(20);
const BACKPRESSURE_TICK: Duration = Duration::from_millis(1);
const BOUNDS: Bounds = Bounds {
    max_packet: net::MAX_PACKET_BYTES,
    max_client_id: crate::writer::MAX_CLIENT,
    max_topic: crate::writer::MAX_TOPIC,
    max_filters: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS,
    max_payload: crate::writer::MAX_PAYLOAD,
    bridge: false,
};

/// Cache-line-isolated lock-free lease slot shared between Coordinator (owner
/// of `dirty_seq`, sole allocator of `used_pi` bits when eligible) and one
/// `DeliveryShard` (owner of `acked_dirty_seq` and bit release on finish).
#[repr(align(64))]
pub(crate) struct InlineClaimLease {
    dirty_seq: SyncAtomicU64,
    acked_dirty_seq: SyncAtomicU64,
    eligible_gen: SyncAtomicU64,
    in_flight: SyncAtomicU32,
    /// Twice the window of the client: as many again are claimed before they
    /// have their place.
    preclaim_cap: SyncAtomicU32,
    used_pi: [SyncAtomicU64; 8],
    /// Deliveries of the session its shard finished or expired that the
    /// coordinator has not yet taken off the session's count (the
    /// per-session queue bound): the shard only adds, the coordinator only
    /// subtracts what it read.
    completed: SyncAtomicU32,
}

#[cfg(all(loom, test))]
#[derive(Clone, Copy)]
enum ReserveMutant {
    None,
    /// Skips the `acked_dirty_seq == dirty` recheck (Harness 1b).
    SkipAckedSeqRecheck,
    /// Skips the `in_flight >= cap` check (Harness 1d).
    SkipInFlightCapCheck,
}

impl InlineClaimLease {
    fn new() -> SyncArc<Self> {
        SyncArc::new(Self {
            dirty_seq: SyncAtomicU64::new(0),
            acked_dirty_seq: SyncAtomicU64::new(0),
            eligible_gen: SyncAtomicU64::new(0),
            in_flight: SyncAtomicU32::new(0),
            preclaim_cap: SyncAtomicU32::new(0),
            used_pi: std::array::from_fn(|_| SyncAtomicU64::new(0)),
            completed: SyncAtomicU32::new(0),
        })
    }

    #[inline]
    fn mark_dirty(&self) -> u64 {
        self.eligible_gen.store(0, SyncOrdering::Release);
        self.dirty_seq.fetch_add(1, SyncOrdering::Release) + 1
    }

    #[inline]
    fn try_reserve(&self, at_once: bool) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        self.try_reserve_inner(
            at_once,
            #[cfg(all(loom, test))]
            ReserveMutant::None,
        )
    }

    #[inline]
    fn try_reserve_inner(
        &self,
        at_once: bool,
        #[cfg(all(loom, test))] mutant: ReserveMutant,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        let dirty = self.dirty_seq.load(SyncOrdering::Relaxed);
        #[cfg(feature = "model-trace")]
        lease_trace::reserve_read(dirty, 0);
        if dirty == 0 {
            return None;
        }
        #[cfg(all(loom, test))]
        let check_acked = !matches!(mutant, ReserveMutant::SkipAckedSeqRecheck);
        #[cfg(not(all(loom, test)))]
        let check_acked = true;
        let acked = self.acked_dirty_seq.load(SyncOrdering::Acquire);
        #[cfg(feature = "model-trace")]
        lease_trace::reserve_read(dirty, acked);
        if check_acked && acked != dirty {
            return None;
        }
        let generation = self.eligible_gen.load(SyncOrdering::Acquire);
        if generation == 0 {
            return None;
        }
        let cap = self.preclaim_cap.load(SyncOrdering::Relaxed);
        let cap = if at_once { cap / 2 } else { cap };
        #[cfg(all(loom, test))]
        let check_cap = !matches!(mutant, ReserveMutant::SkipInFlightCapCheck);
        // The planted defect of the `inline-lease` trace check
        // (`SkipInFlightCapCheck` on real threads): no room check.
        #[cfg(all(test, not(loom)))]
        let check_cap = !SKIP_CAP_CHECK.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let check_cap = true;
        #[cfg(feature = "model-trace")]
        {
            let in_flight = self.in_flight.load(SyncOrdering::Acquire);
            lease_trace::reserve_room(cap, in_flight);
            if check_cap && in_flight >= cap {
                return None;
            }
        }
        #[cfg(not(feature = "model-trace"))]
        if check_cap && self.in_flight.load(SyncOrdering::Acquire) >= cap {
            return None;
        }
        for (word_idx, word) in self.used_pi.iter().enumerate() {
            let val = word.load(SyncOrdering::Acquire);
            if val != u64::MAX {
                let bit = val.trailing_ones() as usize;
                let mask = 1u64 << bit;
                let prev = word.fetch_or(mask, SyncOrdering::AcqRel);
                if prev & mask == 0 {
                    self.in_flight.fetch_add(1, SyncOrdering::AcqRel);
                    let candidate = (word_idx * 64 + bit + 1) as u16;
                    return OutboundPacketId::new(candidate)
                        .map(|pi| (ConnectionGeneration::new(generation), pi));
                }
            }
        }
        None
    }

    #[inline]
    fn release_pi(&self, packet_id: OutboundPacketId) {
        let id = packet_id.get();
        if id <= 512 {
            let zb = usize::from(id - 1);
            let mask = !(1u64 << (zb % 64));
            let prev = self.used_pi[zb / 64].fetch_and(mask, SyncOrdering::Release);
            #[cfg(feature = "model-trace")]
            lease_trace::released(id, prev & (1u64 << (zb % 64)) != 0);
            if prev & (1u64 << (zb % 64)) != 0 {
                self.release_in_flight();
            }
        } else {
            #[cfg(feature = "model-trace")]
            lease_trace::released(id, false);
            // Above the 512-bit bitmap nothing tracks whether this identifier
            // was counted in `in_flight`; callers must invoke `release_pi`
            // only for completions whose claim was counted (never for an
            // arbitrary uncounted >512 identifier while another claim is live).
            // Saturating subtraction still prevents underflow when already zero.
            self.release_in_flight();
        }
    }

    #[inline]
    fn release_in_flight(&self) {
        #[cfg(feature = "model-trace")]
        lease_trace::decremented(
            self.in_flight
                .fetch_update(SyncOrdering::AcqRel, SyncOrdering::Acquire, |n| {
                    n.checked_sub(1)
                })
                .is_ok(),
        );
        #[cfg(not(feature = "model-trace"))]
        let _ = self
            .in_flight
            .fetch_update(SyncOrdering::AcqRel, SyncOrdering::Acquire, |n| {
                n.checked_sub(1)
            });
    }

    /// Invoked exclusively by the owning `DeliveryShard` when Coordinator has
    /// zero pending inline claims (`dirty_seq` barrier satisfied) and the
    /// session is caught up with zero queued/claiming deliveries.
    fn publish_eligible(
        &self,
        generation: ConnectionGeneration,
        preclaim_cap: usize,
        in_flight: usize,
        used_pi: [u64; 8],
        acked_seq: u64,
    ) {
        for (slot, bits) in self.used_pi.iter().zip(used_pi) {
            slot.store(bits, SyncOrdering::Relaxed);
        }
        self.in_flight.store(
            u32::try_from(in_flight).unwrap_or(u32::MAX),
            SyncOrdering::Relaxed,
        );
        self.preclaim_cap.store(
            u32::try_from(preclaim_cap).unwrap_or(u32::MAX),
            SyncOrdering::Relaxed,
        );
        self.eligible_gen
            .store(generation.get(), SyncOrdering::Release);
        self.acked_dirty_seq.store(acked_seq, SyncOrdering::Release);
    }
}

#[cfg(all(test, not(loom)))]
thread_local! {
    /// The planted defect of the `inline-lease` trace check: a reservation
    /// on this thread skips the `in_flight >= cap` check.
    pub(crate) static SKIP_CAP_CHECK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The access policy in force and its revision (`Owner::access_revision`),
/// which the coordinator replaces and every shard looks at. No queue holds
/// them: whatever a shard has taken, from the coordinator or from a
/// connection, it finds the rules that were set before.
pub(crate) struct CurrentAccess {
    revision: SyncAtomicU64,
    rules: SyncMutex<(SharedAccess, u64)>,
}

impl CurrentAccess {
    fn new(policy: SharedAccess, revision: u64) -> Self {
        Self {
            revision: SyncAtomicU64::new(revision),
            rules: SyncMutex::new((policy, revision)),
        }
    }

    fn set(&self, policy: SharedAccess, revision: u64) {
        *self.rules.lock().expect("access rules") = (policy, revision);
        self.revision.store(revision, SyncOrdering::Release);
    }

    /// The rules in force, unless they are those of `known`.
    fn other_than(&self, known: u64) -> Option<(SharedAccess, u64)> {
        (self.revision.load(SyncOrdering::Acquire) != known)
            .then(|| self.rules.lock().expect("access rules").clone())
    }
}

/// Control & delivery commands sent from the Coordinator thread to one
/// resident `DeliveryShard` worker in strict FIFO order.
pub(crate) enum CoordToShard {
    Attach {
        session: SessionId,
        reader: Reader,
        revision: Revision,
        generation: ConnectionGeneration,
        receive_maximum: u16,
        maximum_packet_size: u32,
        version: Version,
        bridge: bool,
        outgoing: OutgoingHandle,
        lease: SyncArc<InlineClaimLease>,
        dirty_seq: u64,
        /// `Owner::stored_qos0_open`.
        awaits_qos0: bool,
    },
    Detach {
        connection: ConnectionKey,
        dirty_seq: u64,
        completed: Arc<AtomicBool>,
    },
    Retire {
        session: SessionId,
    },
    /// `Owner::raise_qos0_hold`: the session may have no connection.
    Qos0Hold {
        session: SessionId,
        stored: bool,
        awaits: bool,
    },
    NotifyDirty {
        session: SessionId,
        dirty_seq: u64,
        clear_known_through: bool,
    },
    /// `NotifyDirty` for the receivers of one commit that the shard serves,
    /// each with its `dirty_seq`: they read from the start.
    Stored {
        receivers: Vec<(SessionId, u64)>,
    },
    /// `Owner::shard_request_replay_room`. The copies of the last page are
    /// read first: it comes after the `NotifyDirty` or the `Attach` that has
    /// the session read from the start.
    ReplayRoom {
        session: SessionId,
        most_left: usize,
    },
    DirtyBarrier {
        session: SessionId,
        dirty_seq: u64,
    },
    InlineCommitted {
        topic: SharedBytes,
        payload: SharedBytes,
        expiry: Option<MessageExpiry>,
        properties: Option<Arc<PublishProperties>>,
        claims: Vec<DelegatedClaim>,
    },
    Qos0Deliver(DelegatedQos0Batch),
    /// What a test asks of the shard where it reads this message.
    #[cfg(test)]
    Test(ShardTest),
    MessagesExpired {
        deliveries: Vec<ExpiredDelivery>,
    },
}

/// What a test asks of a shard, at the place of its message in the lane.
#[cfg(test)]
pub(crate) enum ShardTest {
    /// Panic.
    Panic,
    /// Wait until the sender is dropped or sends.
    Pause(mpsc::Receiver<()>),
    /// Record that this message ran.
    #[cfg(feature = "test-hooks")]
    Mark(Arc<AtomicBool>),
    /// Pause the worker once on the next `Empty` observation, right before
    /// reading the atomic `stop` flag.
    #[cfg(feature = "test-hooks")]
    ArmAfterEmpty {
        reached: mpsc::SyncSender<()>,
        release: mpsc::Receiver<()>,
    },
    /// Park one volatile QoS 0 message before the core with `NeedCapacity`
    /// held active so shutdown must decide its outcome cleanly.
    ParkQos0BehindNeedCapacity {
        origin: LiveOrigin,
        target: SessionId,
    },
    /// Park one committed inline claim before the core with
    /// `NeedCapacity` held active so shutdown must decide its outcome.
    ParkInlineBehindNeedCapacity { claim: DelegatedClaim },
    /// Hold every committed inline claim the shard receives from now on
    /// before the core, behind `NeedCapacity`.
    HoldInlineBehindNeedCapacity,
    /// Stop holding the committed inline claims: those held are applied
    /// from the next pass.
    ReleaseHeldInline,
    /// Send the packet identifiers of the claims that wait for the core.
    PendingInline(mpsc::SyncSender<Vec<u16>>),
    /// Offer a request (`Request::Stop`, which commits nothing) to the
    /// writer on this shard's request lane, and send whether the lane took
    /// it.
    #[cfg(feature = "test-hooks")]
    Probe(mpsc::SyncSender<bool>),
    /// Nothing: a message that only takes a place in the lane.
    Nothing,
    /// Say the shard reached this message, then wait as `Pause` does.
    Hold {
        reached: mpsc::SyncSender<()>,
        release: mpsc::Receiver<()>,
    },
    /// The same between two passes: before the next one takes anything.
    HoldBeforePass {
        reached: mpsc::SyncSender<()>,
        release: mpsc::Receiver<()>,
    },
    /// The planted defect of the `shard-detach` trace check (the model's
    /// IgnoreFinishInFlight): from now on `finish_detaches` completes a
    /// detach while a FinishDelivery of its generation is in flight.
    #[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
    IgnoreFinishInFlight,
}

#[cfg(test)]
impl ShardTest {
    fn run(self) {
        match self {
            Self::Panic => panic!("a test asked this delivery shard to panic"),
            Self::Pause(release) => {
                let _ = release.recv();
            }
            Self::Hold { reached, release } => {
                let _ = reached.send(());
                let _ = release.recv();
            }
            #[cfg(feature = "test-hooks")]
            Self::Mark(flag) => {
                flag.store(true, Ordering::Release);
            }
            #[cfg(feature = "test-hooks")]
            Self::ArmAfterEmpty { .. } => unreachable!("handled by worker"),
            Self::ParkQos0BehindNeedCapacity { .. } => unreachable!("handled by worker"),
            Self::ParkInlineBehindNeedCapacity { .. } => unreachable!("handled by worker"),
            Self::HoldInlineBehindNeedCapacity => unreachable!("handled by worker"),
            Self::ReleaseHeldInline => unreachable!("handled by worker"),
            Self::PendingInline(_) => unreachable!("handled by worker"),
            Self::IgnoreFinishInFlight => unreachable!("handled by worker"),
            Self::HoldBeforePass { .. } => unreachable!("handled by worker"),
            #[cfg(feature = "test-hooks")]
            Self::Probe(_) => unreachable!("handled by worker"),
            Self::Nothing => {}
        }
    }
}

/// What a test does to the start of the shards of a pool spawned on its
/// thread (`STARTUP_SEAM`).
#[cfg(test)]
pub(crate) struct StartupSeam {
    /// The spawn of the shard of this index fails (`shard_spawn`).
    pub(crate) fail_spawn_at: usize,
    /// The first shard waits on it before it registers its receipts.
    pub(crate) hold_first: Option<mpsc::Receiver<()>>,
    /// The second shard waits on it before it registers its receipts.
    pub(crate) hold_second: Option<mpsc::Receiver<()>>,
    /// Receives the pool's registration deadline once it is set.
    pub(crate) deadline_to: Option<mpsc::Sender<Instant>>,
    /// Told once the coordinator decided its wait for the readiness of
    /// every shard, served or refused.
    pub(crate) decided_to: Option<mpsc::Sender<()>>,
}

#[cfg(test)]
thread_local! {
    /// The startup seam of the next `ShardPool::spawn` of this thread.
    pub(crate) static STARTUP_SEAM: std::cell::RefCell<Option<StartupSeam>> =
        const { std::cell::RefCell::new(None) };
    /// Runs once, in a registration step, just after its deadline check.
    pub(crate) static AFTER_REGISTRATION_CHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// What a test runs in place of one 2 ms sleep of a stop wait of its
    /// thread (`stop_wait_pause`): a replay steps its actors there.
    pub(crate) static STOP_WAIT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// One poll interval of a stop wait: the coordinator waiting for a shard
/// or the writer to finish sleeps 2 ms between two checks.
#[cfg(not(test))]
#[inline(always)]
pub(crate) fn stop_wait_pause() {
    thread::sleep(Duration::from_millis(2));
}

/// One poll interval of a stop wait, or what a test runs in its place.
#[cfg(test)]
pub(crate) fn stop_wait_pause() {
    let seam = STOP_WAIT.with(|seam| seam.borrow_mut().take());
    match seam {
        Some(mut seam) => {
            seam();
            STOP_WAIT.with(|slot| {
                let mut slot = slot.borrow_mut();
                if slot.is_none() {
                    *slot = Some(seam);
                }
            });
        }
        None => thread::sleep(Duration::from_millis(2)),
    }
}

#[cfg(test)]
thread_local! {
    /// A defect a test plants in the shards of its thread: the stop/receive
    /// decision of the coordinator's lane takes an `Empty` read before it
    /// observed `stop` as final, without draining the lane again.
    pub(crate) static SKIP_REDRAIN_ON_STOP: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// A defect a test plants in `ShardPool::request_stop` of its thread:
    /// the shard of this owner is asked to stop and not woken.
    pub(crate) static STOP_WITHOUT_KICK: std::cell::Cell<Option<LogicalOwnerId>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(all(test, feature = "test-hooks"))]
thread_local! {
    /// What a test does, without blocking, in a shard pass of its thread
    /// at the first `Empty` of the coordinator's lane, right before the
    /// shard reads its `stop` flag: after the barrier of
    /// `ShardTest::ArmAfterEmpty`, if one is armed. Only the pass of the
    /// shard of the given owner runs it.
    pub(crate) static AFTER_FIRST_EMPTY: std::cell::RefCell<Option<AfterFirstEmpty>> =
        const { std::cell::RefCell::new(None) };
}

/// The shard whose first `Empty` runs the action, and the action
/// (`AFTER_FIRST_EMPTY`).
#[cfg(all(test, feature = "test-hooks"))]
pub(crate) type AfterFirstEmpty = (LogicalOwnerId, Box<dyn FnMut()>);

/// Runs the action of `AFTER_FIRST_EMPTY` if a test set one for `owner`.
#[cfg(all(test, feature = "test-hooks"))]
fn after_first_empty(owner: LogicalOwnerId) {
    AFTER_FIRST_EMPTY.with(|point| {
        if let Some((scoped, action)) = point.borrow_mut().as_mut()
            && *scoped == owner
        {
            action();
        }
    });
}

/// Rare notices sent from a `DeliveryShard` worker back to the Coordinator.
pub(crate) enum ShardToCoord {
    CloseConnection {
        generation: ConnectionGeneration,
        code: &'static str,
        disconnect_reason: Option<u8>,
        /// The connection's output lane has ended: a failure of its
        /// transport, closed after what the transport decoded
        /// (`Runtime::close_at_transport_end`).
        transport_ended: bool,
    },
    /// `Owner::replay_room_given`: the answer to `CoordToShard::ReplayRoom`.
    ReplayRoom {
        session: SessionId,
    },
    Fatal(Failure),
}

struct ShardClient {
    owner_id: LogicalOwnerId,
    tx: Signalled<CoordToShard>,
    inbox: Arc<ShardInbox>,
    /// Asked for by `ShardPool::shutdown`. A flag rather than a message of
    /// the lane, so that a full lane cannot lose it; the shard reads it
    /// when its lane is empty, after every message sent before it.
    stop: SyncArc<SyncAtomicBool>,
    wake: crate::wake::Wake,
    handle: Option<JoinHandle<Result<(), Failure>>>,
    /// A stepped shard's exit, recorded where its thread would return it.
    #[cfg(test)]
    exit: SteppedExit,
}

impl ShardClient {
    /// Whether the shard's thread has ended: its join does not wait.
    fn ended(&self) -> bool {
        #[cfg(test)]
        if self.handle.is_none() {
            return self.exit.lock().unwrap().is_some();
        }
        self.handle.as_ref().is_none_or(JoinHandle::is_finished)
    }
}

/// Where a shard or writer run by a test, without its thread, records the
/// result its thread would have returned.
#[cfg(test)]
pub(crate) type SteppedExit = Arc<std::sync::Mutex<Option<Result<(), Failure>>>>;

/// A failed [`ShardPool::spawn`]: its failure, and the pool of the shards
/// it had started, which the caller stops and joins like any pool
/// (`ShardPool::shutdown_reporting`).
pub(crate) struct SpawnFailure {
    pub(crate) failure: Failure,
    pub(crate) started: Option<Box<ShardPool>>,
}

/// What a delivery shard's thread starts from.
pub(crate) struct ShardStart {
    owner: Owner,
    store_handle: ShardStoreHandle,
    coord_rx: crate::wake::LaneReceiver<CoordToShard>,
    inbox: Arc<ShardInbox>,
    notices: Arc<Notices>,
    access: SyncArc<CurrentAccess>,
    events: Events,
    clock: Arc<BrokerClock>,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    stop: SyncArc<SyncAtomicBool>,
    ready_tx: mpsc::SyncSender<Result<(), Failure>>,
    /// The end of the registration phase of the pool: every shard registers
    /// its receipts by then (`mqttiumd_startup_timeout` from the pool's
    /// start).
    registration_deadline: Instant,
    #[cfg(feature = "model-trace")]
    lease_trace: Arc<lease_trace::LeaseTrace>,
    /// The first shard waits on it before it registers (`STARTUP_SEAM`).
    #[cfg(test)]
    hold: Option<mpsc::Receiver<()>>,
    /// Where a stepped shard records its exit for the pool.
    #[cfg(test)]
    exit: SteppedExit,
}

impl ShardStart {
    /// The shard thread's body.
    fn run(self) -> Result<(), Failure> {
        let ShardStart {
            owner,
            store_handle,
            coord_rx,
            inbox,
            notices,
            access,
            events,
            clock,
            limits,
            cancel,
            stop,
            ready_tx,
            registration_deadline,
            #[cfg(feature = "model-trace")]
            lease_trace,
            #[cfg(test)]
            hold,
            #[cfg(test)]
                exit: _,
        } = self;
        #[cfg(feature = "model-trace")]
        lease_trace::enter_shard(lease_trace, owner.id().get());
        #[cfg(test)]
        if let Some(hold) = hold {
            let _ = hold.recv();
        }
        let mut worker = DeliveryShardWorker::new(
            owner,
            store_handle,
            coord_rx,
            inbox,
            Arc::clone(&notices),
            access,
            events,
            clock,
            limits,
            cancel,
            stop,
        );
        match worker.register_receipts(registration_deadline) {
            Ok(()) => {
                let _ = ready_tx.send(Ok(()));
            }
            Err(err) => {
                let _ = ready_tx.send(Err(err.clone()));
                return Err(err);
            }
        }
        // A panic leaves the worker's state unknown: nothing of it
        // is used again, and the coordinator stops the broker as
        // for any fault of a shard.
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.run_loop()))
            .unwrap_or_else(|_| Err(Failure::plain("delivery_shard_panicked")));
        if let Err(err) = &res {
            notices.publish(ShardToCoord::Fatal(err.clone()));
        }
        res
    }
}

/// Where a stepped shard's registration stands (`SteppedShard::register`).
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Registration {
    /// The startup seam holds the shard before it registers.
    Held,
    /// Not registered yet: wait on the shard's wake this long, then step.
    Wait(Duration),
    /// Registered, and its readiness sent as the thread sends it.
    Ready,
}

/// A delivery shard of `ShardPool::stepped`: what its thread does, run one
/// step at a time by the test. Its exit result is the one the thread would
/// return; on exit the worker, and with it every lane endpoint it holds, is
/// dropped, as the thread drops it.
#[cfg(test)]
pub(crate) struct SteppedShard {
    start: Option<ShardStart>,
    worker: Option<DeliveryShardWorker>,
    ready_tx: Option<mpsc::SyncSender<Result<(), Failure>>>,
    /// The readiness the pool waits on in `spawn`.
    pub(crate) ready: mpsc::Receiver<Result<(), Failure>>,
    deadline: Option<Instant>,
    notices: Arc<Notices>,
    /// The shard's wake, on which its thread waits.
    pub(crate) wake: Wake,
    /// Its readiness was sent: registration is over, once and for all.
    registered: bool,
    exit: Option<Result<(), Failure>>,
    /// Its pool's copy of `exit`, read by `ShardPool::shutdown_reporting`.
    exit_cell: SteppedExit,
}

#[cfg(test)]
impl SteppedShard {
    /// `DeliveryShardWorker::stranded_work` of this shard, once it runs.
    #[cfg(test)]
    pub(crate) fn stranded_work(&self) -> Option<String> {
        self.worker.as_ref()?.stranded_work()
    }

    fn new(start: ShardStart, ready: mpsc::Receiver<Result<(), Failure>>) -> Self {
        Self {
            exit_cell: Arc::clone(&start.exit),
            notices: Arc::clone(&start.notices),
            wake: start.store_handle.wake.clone(),
            start: Some(start),
            worker: None,
            ready_tx: None,
            ready,
            deadline: None,
            registered: false,
            exit: None,
        }
    }

    /// One step of the thread's start-up: the hold of the startup seam,
    /// the worker's construction with the one registration request, then
    /// one `register_step`. A failure ends the shard as it ends the thread.
    /// Registration is one phase: once the readiness is sent, another call
    /// returns `Ready` and sends nothing.
    pub(crate) fn register(&mut self) -> Result<Registration, Failure> {
        if self.registered {
            return Ok(Registration::Ready);
        }
        if let Some(start) = self.start.as_mut() {
            if let Some(hold) = &start.hold
                && matches!(hold.try_recv(), Err(TryRecvError::Empty))
            {
                return Ok(Registration::Held);
            }
            let ShardStart {
                owner,
                store_handle,
                coord_rx,
                inbox,
                notices,
                access,
                events,
                clock,
                limits,
                cancel,
                stop,
                ready_tx,
                registration_deadline,
                #[cfg(feature = "model-trace")]
                    lease_trace: _,
                hold: _,
                exit: _,
            } = self.start.take().expect("a shard not started");
            let mut worker = DeliveryShardWorker::new(
                owner,
                store_handle,
                coord_rx,
                inbox,
                notices,
                access,
                events,
                clock,
                limits,
                cancel,
                stop,
            );
            worker.begin_registration();
            self.deadline = Some(registration_deadline);
            self.worker = Some(worker);
            self.ready_tx = Some(ready_tx);
        }
        let (Some(worker), Some(deadline)) = (self.worker.as_mut(), self.deadline) else {
            panic!("a shard that registers has started and not exited");
        };
        let ready_tx = self.ready_tx.as_ref().expect("registering");
        match worker.register_step(deadline) {
            Ok(Some(wait)) => Ok(Registration::Wait(wait)),
            Ok(None) => {
                let _ = ready_tx.send(Ok(()));
                self.registered = true;
                Ok(Registration::Ready)
            }
            Err(err) => {
                let _ = ready_tx.send(Err(err.clone()));
                self.finish(Err(err.clone()));
                Err(err)
            }
        }
    }

    /// One pass of the registered shard, as its thread runs it: a panic is
    /// its failure, and a failure is reported to the coordinator. A shard
    /// whose readiness is not sent yet refuses it and is left as it was.
    pub(crate) fn pass(&mut self) -> Result<ShardPass, Failure> {
        if !self.registered {
            return Err(Failure::plain("stepped_shard_registering"));
        }
        let worker = self.worker.as_mut().expect("a running shard");
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.pass()))
            .unwrap_or_else(|_| Err(Failure::plain("delivery_shard_panicked")));
        match &res {
            Ok(ShardPass::Exit) => self.finish(Ok(())),
            Err(err) => {
                self.notices.publish(ShardToCoord::Fatal(err.clone()));
                self.finish(Err(err.clone()));
            }
            Ok(_) => {}
        }
        res
    }

    fn finish(&mut self, result: Result<(), Failure>) {
        self.worker = None;
        self.ready_tx = None;
        *self.exit_cell.lock().unwrap() = Some(result.clone());
        self.exit = Some(result);
    }

    /// What the shard's thread returned, once it exited.
    pub(crate) fn exit(&self) -> Option<&Result<(), Failure>> {
        self.exit.as_ref()
    }

    /// The earliest deadline the shard's owner armed, if any.
    pub(crate) fn first_timer_for_test(&self) -> Option<Instant> {
        self.worker
            .as_ref()
            .and_then(|worker| worker.timers.earliest())
    }

    /// The committed inline claims that wait for the core of the shard.
    pub(crate) fn pending_inline_for_test(&self) -> usize {
        self.worker
            .as_ref()
            .map_or(0, |worker| worker.waiting.claims().count())
    }
}

/// What one pass of a delivery shard's loop asks of whoever runs it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ShardPass {
    /// Run the next pass at once.
    Again,
    /// Wait on the shard's wake for a signal or this long, then run the
    /// next pass.
    Wait(Duration),
    /// The shard stopped; no pass follows.
    Exit,
}

/// Coordinator-side handle managing `K` resident `DeliveryShard` workers and
/// implementing `InlineClaimOracle` for `Owner::step_and_dispatch_with_oracle`.
pub(crate) struct ShardPool {
    shards: Vec<ShardClient>,
    notices: Arc<Notices>,
    leases: SegmentedMap<SessionId, SyncArc<InlineClaimLease>>,
    pending_dirty_barriers: SegmentedMap<SessionId, u64>,
    /// Committed inline claims not yet handed to their shard: an inline
    /// admission of their session has an unknown outcome. In the order of
    /// their admissions; at most the lease's room per session.
    held_claims: SegmentedMap<SessionId, Vec<HeldClaim>>,
    access: SyncArc<CurrentAccess>,
    last_fatal: Option<Failure>,
    /// `model-trace`: the run of the `inline-lease` family this pool's
    /// threads record for, and the reply of the store the coordinator's
    /// step applies (`Runtime::shard_post_step` records it).
    #[cfg(feature = "model-trace")]
    pub(crate) lease_trace: Arc<lease_trace::LeaseTrace>,
    #[cfg(feature = "model-trace")]
    pub(crate) lease_reply: Option<(OperationId, &'static str)>,
    /// The broker's cancellation, which a test sets as production does
    /// before it stops the shards.
    #[cfg(test)]
    cancel: Arc<AtomicBool>,
    /// `model-trace`: the handle of each attached generation and the
    /// detach completion of each session, which the records of
    /// `shard-detach` read where the coordinator sends a detach or an
    /// attach.
    #[cfg(feature = "model-trace")]
    traced_handles: std::collections::HashMap<ConnectionGeneration, OutgoingHandle>,
    #[cfg(feature = "model-trace")]
    traced_detaches: std::collections::HashMap<SessionId, Arc<AtomicBool>>,
    /// The planted defect `removed-before-detached` of the `shard-detach`
    /// trace check: `detach_session` answers a completion already set.
    #[cfg(all(test, feature = "model-trace"))]
    planted_detach_completed: bool,
    /// What a test runs once right after the next detach is enqueued.
    #[cfg(all(test, feature = "model-trace"))]
    after_detach_enqueued: Option<Box<dyn FnOnce() + Send>>,
}

/// A committed inline claim the coordinator holds back.
struct HeldClaim {
    claim: DelegatedClaim,
    topic: SharedBytes,
    payload: SharedBytes,
    expiry: Option<MessageExpiry>,
    properties: Option<Arc<PublishProperties>>,
}

/// Which of `shards` shards serves `session`.
#[inline]
fn shard_of(session: SessionId, shards: usize) -> usize {
    (session.get() as usize) % shards
}

impl ShardPool {
    /// `claims` are those that the recovery found, for all the shards.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        outboxes: Vec<Outbox>,
        store_handles: Vec<ShardStoreHandle>,
        shard_limits: ShardLimits,
        access: (SharedAccess, u64),
        claims: RecoveredClaims,
        limits: Limits,
        events: Events,
        clock: Arc<BrokerClock>,
        coord_wake: Wake,
        cancel: Arc<AtomicBool>,
    ) -> Result<Self, SpawnFailure> {
        Self::start(
            outboxes,
            store_handles,
            shard_limits,
            access,
            claims,
            limits,
            events,
            clock,
            coord_wake,
            cancel,
            |idx, start, ready_rx| {
                thread::Builder::new()
                    .name(format!("mqtt-deliv-{idx}"))
                    .spawn(move || -> Result<(), Failure> { start.run() })
                    .map(|handle| (Some(handle), Some(ready_rx)))
                    .map_err(|_| ())
            },
        )
    }

    /// The pool `spawn` builds, without its threads: each shard comes back
    /// as a `SteppedShard` the caller registers and runs one step at a time.
    /// A failed start returns the shards it had started with its failure.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(crate) fn stepped(
        outboxes: Vec<Outbox>,
        store_handles: Vec<ShardStoreHandle>,
        shard_limits: ShardLimits,
        access: (SharedAccess, u64),
        claims: RecoveredClaims,
        limits: Limits,
        events: Events,
        clock: Arc<BrokerClock>,
        coord_wake: Wake,
        cancel: Arc<AtomicBool>,
    ) -> Result<(Self, Vec<SteppedShard>), (SpawnFailure, Vec<SteppedShard>)> {
        let mut stepped = Vec::new();
        let started = Self::start(
            outboxes,
            store_handles,
            shard_limits,
            access,
            claims,
            limits,
            events,
            clock,
            coord_wake,
            cancel,
            |_, start, ready_rx| {
                stepped.push(SteppedShard::new(start, ready_rx));
                Ok((None, None))
            },
        );
        match started {
            Ok(pool) => Ok((pool, stepped)),
            Err(failure) => Err((failure, stepped)),
        }
    }

    /// Builds every shard, with the `access` policy in force and its
    /// revision, and has `launch` start it; waits for the registration of the
    /// shards whose readiness `launch` hands back.
    #[allow(clippy::too_many_arguments)]
    fn start(
        outboxes: Vec<Outbox>,
        store_handles: Vec<ShardStoreHandle>,
        shard_limits: ShardLimits,
        access: (SharedAccess, u64),
        mut claims: RecoveredClaims,
        limits: Limits,
        events: Events,
        clock: Arc<BrokerClock>,
        coord_wake: Wake,
        cancel: Arc<AtomicBool>,
        mut launch: impl FnMut(
            usize,
            ShardStart,
            mpsc::Receiver<Result<(), Failure>>,
        ) -> Result<
            (
                Option<JoinHandle<Result<(), Failure>>>,
                Option<mpsc::Receiver<Result<(), Failure>>>,
            ),
            (),
        >,
    ) -> Result<Self, SpawnFailure> {
        if outboxes.len() != store_handles.len() || outboxes.is_empty() {
            return Err(SpawnFailure {
                failure: Failure::plain("shard_pool_mismatch"),
                started: None,
            });
        }
        let notices = Arc::new(Notices::new(coord_wake));
        let current_access = SyncArc::new(CurrentAccess::new(access.0.clone(), access.1));
        #[cfg(feature = "model-trace")]
        let lease_trace = Arc::<lease_trace::LeaseTrace>::default();
        let count = outboxes.len();
        let mut shards = Vec::with_capacity(count);
        let mut ready_rxs = Vec::with_capacity(outboxes.len());

        let capacities = *limits.capacities();
        let sessions = capacities.sessions();
        let shard_owner_config = OwnerConfig {
            max_sessions: NonZeroU32::new(capacities.sessions).expect("nonzero"),
            max_routes: NonZeroU32::new(1).expect("nonzero"),
            max_exchanges: NonZeroU32::new(capacities.exchange_slots()).expect("nonzero"),
            // As the coordinator's: the claims of a start may all come to one
            // shard.
            max_deliveries: NonZeroU32::new(capacities.delivery_table()).expect("nonzero"),
            session_qos2_exchanges: NonZeroU32::new(1).expect("nonzero"),
            account: AccountId::new(1),
            outgoing_bytes: limits.settings.outgoing_bytes,
            payload_bytes: PayloadBytes::new(limits.settings.accepting_bytes),
            resolution_delay: LogicalDuration::new(10_000),
            retained_operations: NonZeroU32::new(128).expect("nonzero"),
            remembered_connections: NonZeroU32::new(8).expect("nonzero"),
            // A shard holds no route: this key places nothing.
            filter_key: FilterKey::new([0; 16]),
        };

        #[cfg(test)]
        let mut seam = STARTUP_SEAM.with(|seam| seam.borrow_mut().take());
        // One bound for the whole registration of the pool, from its start:
        // each shard, and the wait for each readiness, has what is left.
        let registration_deadline = crate::mono::now() + limits.settings.bounds.startup;
        #[cfg(test)]
        if let Some(to) = seam.as_mut().and_then(|seam| seam.deadline_to.take()) {
            let _ = to.send(registration_deadline);
        }

        // A failure once a shard runs keeps the shards started: they are
        // stopped and joined, or reported left running, with the pool.
        let started: Result<(), Failure> = 'start: {
            for (idx, (outbox, store_handle)) in outboxes.into_iter().zip(store_handles).enumerate()
            {
                #[cfg(test)]
                let hold = match idx {
                    0 => seam.as_mut().and_then(|seam| seam.hold_first.take()),
                    1 => seam.as_mut().and_then(|seam| seam.hold_second.take()),
                    _ => None,
                };
                #[cfg(test)]
                let fail_spawn = seam.as_ref().is_some_and(|seam| seam.fail_spawn_at == idx);
                #[cfg(not(test))]
                let fail_spawn = false;
                let owner_id = outbox.id().owner();
                let shard_wake = store_handle.wake.clone();
                let (coord_tx, coord_rx) = crate::wake::signalled(COORD_CHANNEL_CAP, &shard_wake);
                let inbox =
                    ShardInbox::new(shard_wake.clone(), crate::writer::QUEUE, limits.frames);
                let (ready_tx, ready_rx) = mpsc::sync_channel(1);
                let stop = SyncArc::new(SyncAtomicBool::new(false));
                #[cfg(test)]
                let exit: SteppedExit = Arc::default();

                let mut owner = match Owner::new_delivery_shard(
                    shard_owner_config,
                    outbox,
                    shard_limits,
                    access.clone(),
                    claims.take(|session| shard_of(session, count) == idx),
                ) {
                    Ok(owner) => owner,
                    Err(refused) => {
                        break 'start Err(Failure::unmade_owner(
                            "shard_owner_creation",
                            &refused.reason,
                        ));
                    }
                };
                // The coordinator reads a shard's completions only under a
                // queue bound (`Owner::plan_queue`): without one they are
                // not kept.
                if limits.settings.max_queued_messages != 0 {
                    owner.report_queue_completions();
                }

                let start = ShardStart {
                    owner,
                    store_handle,
                    coord_rx,
                    inbox: Arc::clone(&inbox),
                    notices: Arc::clone(&notices),
                    access: SyncArc::clone(&current_access),
                    events: events.clone(),
                    clock: Arc::clone(&clock),
                    limits,
                    cancel: Arc::clone(&cancel),
                    stop: SyncArc::clone(&stop),
                    ready_tx,
                    registration_deadline,
                    #[cfg(feature = "model-trace")]
                    lease_trace: Arc::clone(&lease_trace),
                    #[cfg(test)]
                    hold,
                    #[cfg(test)]
                    exit: Arc::clone(&exit),
                };
                let spawned = if fail_spawn {
                    Err(())
                } else {
                    launch(idx, start, ready_rx)
                };
                let Ok((handle, ready_rx)) = spawned else {
                    break 'start Err(Failure::plain("shard_spawn"));
                };

                if let Some(ready_rx) = ready_rx {
                    ready_rxs.push(ready_rx);
                }
                shards.push(ShardClient {
                    owner_id,
                    tx: coord_tx,
                    inbox,
                    stop,
                    wake: shard_wake,
                    handle,
                    #[cfg(test)]
                    exit,
                });
            }

            // Wait for every shard to register its ReceiptOrigin before listening.
            for rx in ready_rxs {
                match rx.recv_timeout(
                    registration_deadline.saturating_duration_since(crate::mono::now()),
                ) {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => break 'start Err(err),
                    Err(_) => break 'start Err(Failure::plain("shard_startup_deadline")),
                }
            }
            Ok(())
        };
        #[cfg(test)]
        if let Some(to) = seam.as_mut().and_then(|seam| seam.decided_to.take()) {
            let _ = to.send(());
        }

        let pool = Self {
            shards,
            notices,
            leases: SegmentedMap::with_limit(sessions),
            pending_dirty_barriers: SegmentedMap::with_limit(sessions),
            held_claims: SegmentedMap::with_limit(sessions),
            access: current_access,
            last_fatal: None,
            #[cfg(feature = "model-trace")]
            lease_trace,
            #[cfg(feature = "model-trace")]
            lease_reply: None,
            #[cfg(feature = "model-trace")]
            traced_handles: std::collections::HashMap::new(),
            #[cfg(feature = "model-trace")]
            traced_detaches: std::collections::HashMap::new(),
            #[cfg(all(test, feature = "model-trace"))]
            planted_detach_completed: false,
            #[cfg(all(test, feature = "model-trace"))]
            after_detach_enqueued: None,
            #[cfg(test)]
            cancel,
        };
        match started {
            Ok(()) => Ok(pool),
            Err(failure) => Err(SpawnFailure {
                failure,
                started: (!pool.shards.is_empty()).then(|| Box::new(pool)),
            }),
        }
    }

    #[inline]
    pub(crate) fn shard_index(&self, session: SessionId) -> usize {
        shard_of(session, self.shards.len())
    }

    pub(crate) fn route_for(&self, connection: ConnectionKey) -> ShardIoRoute {
        let idx = self.shard_index(connection.session);
        let shard = &self.shards[idx];
        ShardIoRoute::new(shard.owner_id, connection, Arc::clone(&shard.inbox))
    }

    fn lease_of(&mut self, session: SessionId) -> SyncArc<InlineClaimLease> {
        if let Some(existing) = self.leases.get(&session) {
            return SyncArc::clone(existing);
        }
        let lease = InlineClaimLease::new();
        self.leases.insert(session, SyncArc::clone(&lease));
        lease
    }

    fn send_to(&mut self, shard_idx: usize, msg: CoordToShard) {
        #[cfg(feature = "model-trace")]
        let lease_send = self.lease_trace.recorded().and_then(|(_, traced)| {
            (self
                .lease_trace
                .owner
                .load(std::sync::atomic::Ordering::Acquire)
                == self.shards[shard_idx].owner_id.get())
            .then(|| lease_trace::message(&msg, traced))
        });
        let sent = self.shards[shard_idx].tx.send(msg).is_ok();
        #[cfg(feature = "model-trace")]
        if sent && let Some(obs) = lease_send {
            let owner = self.shards[shard_idx].owner_id.get();
            crate::model_trace::emit_in("lease", || {
                lease_trace::coord("Send", obs)
                    .shard(owner)
                    .send(lease_trace::lane(owner))
            });
        }
        if !sent && self.last_fatal.is_none() {
            self.last_fatal = Some(Failure::plain("delivery_shard_disconnected"));
        }
        crate::model_trace::emit(|| {
            sent.then(|| trace_coord_send(self.shards[shard_idx].owner_id))
        });
    }

    /// `model-trace`: the coordinator's record of the reply of the store
    /// its step applied (`lease_reply`), with the traced session's claims
    /// of the batch the step committed.
    #[cfg(feature = "model-trace")]
    pub(crate) fn trace_lease_reply(&mut self, committed: Option<&DelegatedInlineBatch>) {
        let Some((operation, kind)) = self.lease_reply.take() else {
            return;
        };
        let Some((_, traced)) = self.lease_trace.recorded() else {
            return;
        };
        crate::model_trace::emit_in("lease", || {
            let (batch, claims) = committed.map_or_else(
                || ("none".to_owned(), json!([])),
                |batch| {
                    (
                        lease_trace::operation(batch.operation),
                        lease_trace::batch_claims(&batch.claims, traced),
                    )
                },
            );
            lease_trace::coord(
                "Reply",
                json!({
                    "op": lease_trace::operation(operation),
                    "outcome": kind,
                    "batch": batch,
                    "claims": claims,
                }),
            )
        });
    }

    /// `model-trace`: the coordinator's record of the outcome the store
    /// holds for an admission it submitted for the traced session, read
    /// by operation from the store's file when its reply arrives, before
    /// the reply is handed to the owner (`null`: the read failed).
    #[cfg(feature = "model-trace")]
    pub(crate) fn trace_durable(&self, operation: OperationId) {
        if !lease_trace::coord_submitted_of(operation) {
            return;
        }
        let Some(path) = self.lease_trace.store.get() else {
            return;
        };
        let committed = mqttiumd_store_sqlite::SqliteStore::inspect(path)
            .ok()
            .map(|state| {
                matches!(
                    state
                        .operations
                        .get(&operation)
                        .map(|record| &record.decision),
                    Some(mqttiumd_store_api::Decision::Committed(
                        CommitFacts::PublicationAdmitted { .. } | CommitFacts::WillPublished { .. }
                    ))
                )
            });
        crate::model_trace::emit_in("lease", || {
            lease_trace::coord(
                "Durable",
                json!({ "op": lease_trace::operation(operation), "committed": committed }),
            )
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn attach_session(
        &mut self,
        session: SessionId,
        reader: Reader,
        revision: Revision,
        generation: ConnectionGeneration,
        receive_maximum: u16,
        maximum_packet_size: u32,
        version: Version,
        bridge: bool,
        outgoing: OutgoingHandle,
        pending_inline_count: usize,
        awaits_qos0: bool,
    ) {
        #[cfg(feature = "model-trace")]
        self.trace_attach_request(session, generation, &outgoing);
        self.notices.attach(generation);
        let lease = self.lease_of(session);
        let seq = lease.mark_dirty();
        let dirty_seq = if pending_inline_count == 0 {
            self.pending_dirty_barriers.remove(&session);
            seq
        } else {
            self.pending_dirty_barriers.insert(session, seq);
            0
        };
        let idx = self.shard_index(session);
        self.send_to(
            idx,
            CoordToShard::Attach {
                session,
                reader,
                revision,
                generation,
                receive_maximum,
                maximum_packet_size,
                version,
                bridge,
                outgoing,
                lease,
                dirty_seq,
                awaits_qos0,
            },
        );
    }

    pub(crate) fn detach_session(
        &mut self,
        session: SessionId,
        generation: ConnectionGeneration,
        pending_inline_count: usize,
    ) -> Arc<AtomicBool> {
        // `shard-detach`: the task's `finished` as the coordinator loads it
        // before it enqueues the detach.
        #[cfg(feature = "model-trace")]
        let finished = self
            .traced_handles
            .get(&generation)
            .map(OutgoingHandle::link_finished);
        // The transport has finished, so its close request has been satisfied.
        self.notices.detach(generation);
        let completed = Arc::<AtomicBool>::default();
        let lease = self.lease_of(session);
        let seq = lease.mark_dirty();
        let dirty_seq = if pending_inline_count == 0 {
            self.pending_dirty_barriers.remove(&session);
            seq
        } else {
            self.pending_dirty_barriers.insert(session, seq);
            0
        };
        let idx = self.shard_index(session);
        self.send_to(
            idx,
            CoordToShard::Detach {
                connection: ConnectionKey {
                    session,
                    generation,
                },
                dirty_seq,
                completed: Arc::clone(&completed),
            },
        );
        #[cfg(all(test, feature = "model-trace"))]
        if let Some(after) = self.after_detach_enqueued.take() {
            after();
        }
        #[cfg(feature = "model-trace")]
        self.trace_detach_sent(session, generation, &completed, finished);
        #[cfg(all(test, feature = "model-trace"))]
        if self.planted_detach_completed {
            return Arc::new(AtomicBool::new(true));
        }
        completed
    }

    pub(crate) fn retire_session(&mut self, session: SessionId) {
        if let Some(lease) = self.leases.remove(&session) {
            let _ = lease.mark_dirty();
        }
        self.pending_dirty_barriers.remove(&session);
        self.held_claims.remove(&session);
        let idx = self.shard_index(session);
        self.send_to(idx, CoordToShard::Retire { session });
    }

    pub(crate) fn notify_dirty(
        &mut self,
        session: SessionId,
        clear_known_through: bool,
        pending_inline_count: usize,
    ) {
        let seq = self.lease_of(session).mark_dirty();
        let dirty_seq = self.barrier_now(session, seq, pending_inline_count);
        let idx = self.shard_index(session);
        self.send_to(
            idx,
            CoordToShard::NotifyDirty {
                session,
                dirty_seq,
                clear_known_through,
            },
        );
    }

    /// The `dirty_seq` the shard of `session` is told: `seq`, or 0 while an
    /// admission with claims of the session has no answer, whose barrier
    /// follows.
    fn barrier_now(&mut self, session: SessionId, seq: u64, pending_inline_count: usize) -> u64 {
        if pending_inline_count == 0 {
            self.pending_dirty_barriers.remove(&session);
            seq
        } else {
            self.pending_dirty_barriers.insert(session, seq);
            0
        }
    }

    /// Tells the shards of the receivers of one commit, each with its count
    /// of pending inline claims, in one message for each shard: however many
    /// they are, they take one place of the line in front of it. A receiver
    /// without a lease has had no connection since the start: it reads what is
    /// stored when its shard attaches it.
    pub(crate) fn notify_stored(&mut self, receivers: impl Iterator<Item = (SessionId, usize)>) {
        let mut of_shard = vec![Vec::new(); self.shards.len()];
        for (session, pending_inline_count) in receivers {
            let Some(lease) = self.leases.get(&session) else {
                continue;
            };
            let seq = lease.mark_dirty();
            let dirty_seq = self.barrier_now(session, seq, pending_inline_count);
            of_shard[self.shard_index(session)].push((session, dirty_seq));
        }
        for (idx, receivers) in of_shard.into_iter().enumerate() {
            if !receivers.is_empty() {
                self.send_to(idx, CoordToShard::Stored { receivers });
            }
        }
    }

    /// Asks the shard of `session` to say when at most `most_left` copies of
    /// retained messages are left to send, once it has read those stored
    /// before its last `notify_dirty` or `attach_session`.
    pub(crate) fn request_replay_room(&mut self, session: SessionId, most_left: usize) {
        let idx = self.shard_index(session);
        self.send_to(idx, CoordToShard::ReplayRoom { session, most_left });
    }

    pub(crate) fn flush_dirty_barrier_if_pending(&mut self, session: SessionId) {
        if let Some(dirty_seq) = self.pending_dirty_barriers.remove(&session) {
            let idx = self.shard_index(session);
            self.send_to(idx, CoordToShard::DirtyBarrier { session, dirty_seq });
        }
    }

    pub(crate) fn flush_idle_dirty_barriers(
        &mut self,
        mut pending_count: impl FnMut(SessionId) -> usize,
    ) {
        if self.pending_dirty_barriers.is_empty() {
            return;
        }
        let ready: Vec<(SessionId, u64)> = self
            .pending_dirty_barriers
            .iter()
            .filter_map(|(&session, &seq)| (pending_count(session) == 0).then_some((session, seq)))
            .collect();
        for (session, dirty_seq) in ready {
            self.pending_dirty_barriers.remove(&session);
            let idx = self.shard_index(session);
            self.send_to(idx, CoordToShard::DirtyBarrier { session, dirty_seq });
        }
    }

    /// Hands the committed inline claims of `batch` to their shards. A
    /// claim whose session has an inline admission of unknown outcome
    /// (`unknown`), or claims already held, is held in admission order
    /// until `release_held_claims`: the earlier publication may still
    /// commit, and the subscriber receives it first.
    pub(crate) fn send_inline_committed(
        &mut self,
        mut batch: DelegatedInlineBatch,
        unknown: impl Fn(SessionId) -> bool,
    ) {
        if !self.held_claims.is_empty() || batch.claims.iter().any(|claim| unknown(claim.target)) {
            let held = &mut self.held_claims;
            #[cfg(feature = "model-trace")]
            let trace_hold = &self.lease_trace;
            batch.claims.retain(|claim| {
                if !held.contains_key(&claim.target) && !unknown(claim.target) {
                    return true;
                }
                #[cfg(feature = "model-trace")]
                if trace_hold.traced(claim.target).is_some() {
                    crate::model_trace::emit_in("lease", || {
                        lease_trace::coord("Hold", json!({ "pid": claim.packet_id.get() }))
                    });
                }
                let claims = held.get_or_insert_default(claim.target);
                let order = |claim: &DelegatedClaim| claim.claim_operation.sequence().get();
                let at = claims.partition_point(|item| order(&item.claim) < order(claim));
                claims.insert(
                    at,
                    HeldClaim {
                        claim: *claim,
                        topic: batch.topic.clone(),
                        payload: batch.payload.clone(),
                        expiry: batch.expiry,
                        properties: batch.properties.clone(),
                    },
                );
                false
            });
            if batch.claims.is_empty() {
                return;
            }
        }
        self.send_claims(batch);
    }

    /// Hands the held claims of `session` to its shard, in admission order,
    /// once no inline admission of the session has an unknown outcome. The
    /// runtime calls it before it flushes the session's barrier: the shard
    /// reads the session only after these claims.
    pub(crate) fn release_held_claims(&mut self, session: SessionId, unknown: bool) {
        if unknown || self.held_claims.is_empty() {
            return;
        }
        let Some(claims) = self.held_claims.remove(&session) else {
            return;
        };
        let idx = self.shard_index(session);
        for held in claims {
            self.send_to(
                idx,
                CoordToShard::InlineCommitted {
                    topic: held.topic,
                    payload: held.payload,
                    expiry: held.expiry,
                    properties: held.properties,
                    claims: vec![held.claim],
                },
            );
        }
    }

    fn send_claims(&mut self, batch: DelegatedInlineBatch) {
        let k = self.shards.len();
        if k == 1 || batch.claims.len() <= 1 {
            if let Some(first) = batch.claims.first() {
                let idx = self.shard_index(first.target);
                self.send_to(
                    idx,
                    CoordToShard::InlineCommitted {
                        topic: batch.topic,
                        payload: batch.payload,
                        expiry: batch.expiry,
                        properties: batch.properties,
                        claims: batch.claims,
                    },
                );
            }
            return;
        }
        let mut per_shard: Vec<Vec<DelegatedClaim>> = (0..k).map(|_| Vec::new()).collect();
        for claim in batch.claims {
            let idx = (claim.target.get() as usize) % k;
            per_shard[idx].push(claim);
        }
        for (idx, claims) in per_shard.into_iter().enumerate() {
            if !claims.is_empty() {
                self.send_to(
                    idx,
                    CoordToShard::InlineCommitted {
                        topic: batch.topic.clone(),
                        payload: batch.payload.clone(),
                        expiry: batch.expiry,
                        properties: batch.properties.clone(),
                        claims,
                    },
                );
            }
        }
    }

    pub(crate) fn send_qos0(&mut self, batch: DelegatedQos0Batch) {
        let k = self.shards.len();
        if k == 1 || batch.targets.len() <= 1 {
            if let Some(first) = batch.targets.first() {
                let idx = self.shard_index(first.target);
                self.send_to(idx, CoordToShard::Qos0Deliver(batch));
            }
            return;
        }
        let mut per_shard: Vec<Vec<DelegatedQos0Target>> = (0..k).map(|_| Vec::new()).collect();
        for target in batch.targets {
            let idx = (target.target.get() as usize) % k;
            per_shard[idx].push(target);
        }
        for (idx, targets) in per_shard.into_iter().enumerate() {
            if !targets.is_empty() {
                let message = batch.message.clone();
                self.send_to(
                    idx,
                    CoordToShard::Qos0Deliver(DelegatedQos0Batch { message, targets }),
                );
            }
        }
    }

    /// The coordinator installed `policy` as `revision`: every shard judges
    /// by it the messages that wait in it. Called before any message whose
    /// receivers are chosen under it is sent.
    pub(crate) fn set_access(&self, policy: SharedAccess, revision: u64) {
        self.access.set(policy, revision);
    }

    pub(crate) fn send_messages_expired(&mut self, deliveries: &[ExpiredDelivery]) {
        if deliveries.is_empty() {
            return;
        }
        let k = self.shards.len();
        let mut per_shard: Vec<Vec<ExpiredDelivery>> = (0..k).map(|_| Vec::new()).collect();
        for &item in deliveries {
            let idx = (item.target.get() as usize) % k;
            per_shard[idx].push(item);
        }
        for (idx, items) in per_shard.into_iter().enumerate() {
            if !items.is_empty() {
                self.send_to(idx, CoordToShard::MessagesExpired { deliveries: items });
            }
        }
    }

    /// Whether the coordinator may reserve for `session` now: the predicate
    /// of `InlineClaimLease::try_reserve`, without its room check.
    #[cfg(test)]
    pub(crate) fn lease_is_eligible(&self, session: SessionId) -> bool {
        self.leases.get(&session).is_some_and(|lease| {
            let dirty = lease.dirty_seq.load(SyncOrdering::Acquire);
            dirty != 0
                && lease.acked_dirty_seq.load(SyncOrdering::Acquire) == dirty
                && lease.eligible_gen.load(SyncOrdering::Acquire) != 0
        })
    }

    /// The lease of `session` as its atomics read now: `dirty_seq`,
    /// `acked_dirty_seq`, `eligible_gen`, `in_flight`, the bitmap. Read
    /// by the `inline-lease` trace fixture only.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn lease_snapshot(
        &self,
        session: SessionId,
    ) -> Option<(u64, u64, u64, u32, [u64; 8])> {
        self.leases.get(&session).map(|lease| {
            (
                lease.dirty_seq.load(SyncOrdering::Acquire),
                lease.acked_dirty_seq.load(SyncOrdering::Acquire),
                lease.eligible_gen.load(SyncOrdering::Acquire),
                lease.in_flight.load(SyncOrdering::Acquire),
                std::array::from_fn(|word| lease.used_pi[word].load(SyncOrdering::Acquire)),
            )
        })
    }

    /// The owner of the shard at `shard_idx`. Read by the `inline-lease`
    /// trace fixture only.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn shard_owner(&self, shard_idx: usize) -> u64 {
        self.shards[shard_idx].owner_id.get()
    }

    /// The dirty barrier of `session` as the coordinator sees it: the
    /// lease's `dirty_seq`, `acked_dirty_seq` and `eligible_gen`, and the
    /// barrier held back for its pending inline claims, if any.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn barrier_for_test(&self, session: SessionId) -> String {
        let lease = self.leases.get(&session).map(|lease| {
            (
                lease.dirty_seq.load(SyncOrdering::Acquire),
                lease.acked_dirty_seq.load(SyncOrdering::Acquire),
                lease.eligible_gen.load(SyncOrdering::Acquire),
            )
        });
        format!(
            "lease (dirty, acked, eligible) {lease:?}, barrier held {:?}",
            self.pending_dirty_barriers.get(&session)
        )
    }

    #[cfg(test)]
    pub(crate) fn send_for_test(&mut self, shard_idx: usize, test: ShardTest) {
        self.send_to(shard_idx, CoordToShard::Test(test));
    }

    /// Stops the shard where it takes the messages of the lane, until the
    /// sender is dropped: the pass goes on with those sent meanwhile.
    #[cfg(test)]
    pub(crate) fn hold_in_the_lane(&mut self, shard_idx: usize) -> mpsc::Sender<()> {
        let (reached, held) = mpsc::sync_channel(1);
        let (go_on, release) = mpsc::channel();
        self.send_for_test(shard_idx, ShardTest::Hold { reached, release });
        held.recv().expect("the shard reaches the hold");
        go_on
    }

    /// Stops the shard between two passes, until the sender is dropped: what
    /// comes meanwhile, from the coordinator or from a connection, is there
    /// when the next pass begins.
    #[cfg(test)]
    pub(crate) fn hold_before_a_pass(&mut self, shard_idx: usize) -> mpsc::Sender<()> {
        let (reached, held) = mpsc::sync_channel(1);
        let (go_on, release) = mpsc::channel();
        self.send_for_test(shard_idx, ShardTest::HoldBeforePass { reached, release });
        held.recv().expect("the shard reaches the hold");
        go_on
    }

    /// Whether the shard has the end of a write to take.
    #[cfg(test)]
    pub(crate) fn ended_write_waits(&self, shard_idx: usize) -> bool {
        self.shards[shard_idx].inbox.holds_an_ended_write()
    }

    /// The planted defect `removed-before-detached` of `shard-detach`
    /// (`ShardPool::planted_detach_completed`).
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn plant_detach_completed(&mut self) {
        self.planted_detach_completed = true;
    }

    /// `after` runs once, on the coordinator, right after the next detach
    /// is enqueued.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn after_detach_enqueued(&mut self, after: Box<dyn FnOnce() + Send>) {
        self.after_detach_enqueued = Some(after);
    }

    /// Whether the shard completed the last detach of `session`.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn detach_completed_for_test(&self, session: SessionId) -> bool {
        self.traced_detaches
            .get(&session)
            .is_some_and(|completed| completed.load(Ordering::Acquire))
    }

    /// The owner of shard `shard_idx`.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn owner_for_test(&self, shard_idx: usize) -> LogicalOwnerId {
        self.shards[shard_idx].owner_id
    }

    /// Room left in the coordinator's lane to shard `shard_idx`, read
    /// without taking anything.
    #[cfg(test)]
    pub(crate) fn coordinator_lane_room(&self, shard_idx: usize) -> usize {
        COORD_CHANNEL_CAP.saturating_sub(self.shards[shard_idx].tx.queued())
    }

    /// The inline claims each leased session holds in flight, read without
    /// taking anything.
    #[cfg(test)]
    pub(crate) fn leases_in_flight_for_test(&self) -> Vec<(SessionId, u32)> {
        self.leases
            .iter()
            .map(|(session, lease)| (*session, lease.in_flight.load(SyncOrdering::Acquire)))
            .collect()
    }

    /// A second sender of the coordinator's lane to shard `shard_idx`.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn coordinator_lane_for_test(&self, shard_idx: usize) -> Signalled<CoordToShard> {
        self.shards[shard_idx].tx.clone()
    }

    /// The cancellation the shards read, as production sets it at stop.
    #[cfg(test)]
    pub(crate) fn cancel_for_test(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn stop_flag_for_test(&self, shard_idx: usize) -> SyncArc<SyncAtomicBool> {
        SyncArc::clone(&self.shards[shard_idx].stop)
    }

    /// Whether the lane of the shard took the message, without waiting.
    #[cfg(test)]
    pub(crate) fn try_send_for_test(&mut self, shard_idx: usize, test: ShardTest) -> bool {
        self.shards[shard_idx]
            .tx
            .try_send(CoordToShard::Test(test))
            .is_ok()
    }

    pub(crate) fn drain_notices(&mut self, out: &mut Vec<ShardToCoord>) -> Result<(), Failure> {
        if let Some(err) = self.notices.drain_into(out).or(self.last_fatal.take()) {
            return Err(err);
        }
        Ok(())
    }

    /// Asks every delivery shard to stop: a shard stops once its lane is
    /// empty, after every message sent before this call.
    pub(crate) fn request_stop(&self) {
        for shard in &self.shards {
            shard.stop.store(true, SyncOrdering::Release);
            crate::model_trace::emit(|| {
                Some(trace_coord_request_stop(
                    shard.owner_id,
                    shard.stop.load(SyncOrdering::Acquire),
                ))
            });
            #[cfg(test)]
            if STOP_WITHOUT_KICK.with(std::cell::Cell::get) == Some(shard.owner_id) {
                continue;
            }
            shard.wake.wake();
        }
    }

    /// Clean ordered shutdown: stops every delivery shard and joins its thread
    /// so all in-flight shard store commands drain before the `Writer` stops.
    #[cfg(test)]
    pub(crate) fn shutdown(self, bound: Duration) -> Result<(), Failure> {
        let mut stop = StopWait::for_test(&Events::nowhere(), bound);
        self.shutdown_reporting(&mut stop).0
    }

    /// The shards that have not ended, and the messages their lanes still
    /// hold.
    fn left_at_stop(&self) -> [usize; 2] {
        let running = self.shards.iter().filter(|shard| !shard.ended());
        running.fold([0, 0], |[shards, messages], shard| {
            [shards + 1, messages + shard.tx.queued()]
        })
    }

    /// [`Self::shutdown`], with the fault of a joined worker that a worker
    /// left running masks as the outcome: the caller journals it, so the
    /// diagnosis is kept although the deadline is what the run returns.
    pub(crate) fn shutdown_reporting(
        mut self,
        stop: &mut StopWait,
    ) -> (Result<(), Failure>, Option<Failure>) {
        self.request_stop();
        stop.enter(StopPhase::Shards);
        // One wait for all of them. A step: a shard ended, a message left a
        // lane, or a shard holds less than it ever did since its lane is
        // empty.
        let mut fewest = Fewest::new();
        loop {
            let left = self.left_at_stop();
            if left[0] == 0 {
                break;
            }
            let steps = fewest.steps(left) + self.notices.ending.steps();
            if !stop.goes_on(steps, left[0]) {
                stop.store_is_silent();
                break;
            }
            stop_wait_pause();
        }
        let mut first_err = None;
        let mut left_running = false;
        // The owners of the shards joined, for the trace (`model-trace`).
        #[cfg(feature = "model-trace")]
        let mut joined_owners: Vec<u64> = Vec::new();
        for shard in &mut self.shards {
            // A stepped shard has no thread: the exit it recorded is what
            // its join would return.
            #[cfg(test)]
            if shard.handle.is_none() {
                let taken = shard.exit.lock().unwrap().take();
                crate::model_trace::emit(|| trace_coord_join(shard.owner_id, taken.as_ref()));
                #[cfg(feature = "model-trace")]
                if taken.is_some() {
                    joined_owners.push(shard.owner_id.get());
                }
                match taken {
                    Some(Ok(())) => {}
                    Some(Err(err)) => {
                        first_err.get_or_insert(err);
                    }
                    None => left_running = true,
                }
                continue;
            }
            if let Some(handle) = shard.handle.take() {
                if handle.is_finished() {
                    let joined = handle.join();
                    crate::model_trace::emit(|| {
                        let exit = match &joined {
                            Ok(exit) => exit.clone(),
                            Err(_) => Err(Failure::plain("shard_panicked")),
                        };
                        trace_coord_join(shard.owner_id, Some(&exit))
                    });
                    #[cfg(feature = "model-trace")]
                    joined_owners.push(shard.owner_id.get());
                    match joined {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            first_err.get_or_insert(err);
                        }
                        Err(_) => {
                            first_err.get_or_insert_with(|| Failure::plain("shard_panicked"));
                        }
                    }
                } else {
                    left_running = true;
                }
            }
        }
        crate::model_trace::emit(|| {
            #[allow(unused_mut)]
            let mut obs = serde_json::json!({ "left_running": left_running });
            #[cfg(feature = "model-trace")]
            {
                obs["joined"] = joined_owners.clone().into();
            }
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Coord,
                "CoordJoinsDone",
                obs,
            ))
        });
        // A worker left running dominates: its thread may still hold work,
        // whatever another worker returned. Otherwise a joined worker
        // returns the original fault, even if sending to its closed input
        // lane also failed during shutdown.
        if left_running {
            stop.given_up();
            return (
                Err(Failure::plain("shard_shutdown_deadline")),
                first_err.or(self.last_fatal),
            );
        }
        match first_err.or(self.last_fatal) {
            Some(err) => (Err(err), None),
            None => (Ok(()), None),
        }
    }
}

impl InlineClaimOracle for ShardPool {
    fn try_reserve(
        &mut self,
        session: SessionId,
        qos: mqttiumd_contract::packet::Qos,
        _payload_bytes: u64,
        at_once: bool,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        if qos == mqttiumd_contract::packet::Qos::AtMostOnce {
            return None;
        }
        let reserved = self.leases.get(&session)?.try_reserve(at_once);
        #[cfg(feature = "model-trace")]
        if self.lease_trace.traced(session).is_some() {
            let [dirty, acked, cap, in_flight] = lease_trace::take_reserve_read();
            crate::model_trace::emit_in("lease", || {
                let (action, pid) = match reserved {
                    Some((_, pid)) => ("Admit", pid.get()),
                    None => ("Unreserved", 0),
                };
                lease_trace::coord(
                    action,
                    json!({
                        "pid": pid,
                        "dirty": dirty,
                        "acked": acked,
                        "cap": cap,
                        "inflight": in_flight,
                    }),
                )
            });
        }
        reserved
    }

    fn hold_qos0(&mut self, session: SessionId, stored: bool, awaits: bool) {
        let idx = self.shard_index(session);
        self.send_to(
            idx,
            CoordToShard::Qos0Hold {
                session,
                stored,
                awaits,
            },
        );
    }

    fn mark_ineligible(&mut self, session: SessionId) {
        if let Some(lease) = self.leases.get(&session) {
            let seq = lease.mark_dirty();
            self.pending_dirty_barriers.insert(session, seq);
            #[cfg(feature = "model-trace")]
            if self.lease_trace.traced(session).is_some() {
                crate::model_trace::emit_in("lease", || {
                    lease_trace::coord("MarkIneligible", json!({ "dirty": seq }))
                });
            }
        }
    }

    fn completed(&self, session: SessionId) -> u32 {
        self.leases
            .get(&session)
            .map_or(0, |lease| lease.completed.load(SyncOrdering::Acquire))
    }

    fn consume_completed(&mut self, session: SessionId, count: u32) {
        if let Some(lease) = self.leases.get(&session) {
            lease.completed.fetch_sub(count, SyncOrdering::AcqRel);
        }
    }

    fn rollback(&mut self, session: SessionId, packet_id: OutboundPacketId) {
        if let Some(lease) = self.leases.get(&session) {
            lease.release_pi(packet_id);
            #[cfg(feature = "model-trace")]
            if self.lease_trace.traced(session).is_some() {
                crate::model_trace::emit_in("lease", || {
                    lease_trace::coord("Rollback", json!({ "pid": packet_id.get() }))
                });
            }
        }
    }
}

/// The pending detaches the next look concerns (`finish_detaches`): those of
/// the sessions something happened to since the last one.
#[derive(Default)]
struct DetachLooks {
    /// With repetitions: one for each thing that happened.
    sessions: Vec<SessionId>,
    /// All of them: something happened that names no session, or one of
    /// them waits for a place all the sessions share.
    every: bool,
}

impl Outputs for SegmentedMap<SessionId, ShardSession> {
    fn progress(&self, connection: ConnectionKey) -> Option<net::OutputProgress> {
        let session = self.get(&connection.session)?;
        (session.generation == connection.generation).then(|| session.outgoing.output_progress())
    }

    fn live_gone(&self, connection: ConnectionKey) -> Option<OutputMark> {
        let session = self.get(&connection.session)?;
        (session.generation == connection.generation).then_some(session.output.gone)
    }

    fn try_again(&self, connection: ConnectionKey) {
        if let Some(session) = self.get(&connection.session)
            && session.generation == connection.generation
        {
            session.outgoing.try_output();
        }
    }

    fn end(&self, connection: ConnectionKey, queued: u64, taken: u64) {
        if let Some(session) = self.get(&connection.session)
            && session.generation == connection.generation
        {
            session.outgoing.end_for_room(queued, taken);
        }
    }
}

struct ShardSession {
    generation: ConnectionGeneration,
    version: Version,
    /// `Peer::bridge`.
    bridge: bool,
    max_packet: u32,
    receive_maximum: u16,
    outgoing: OutgoingHandle,
    lease: SyncArc<InlineClaimLease>,
    seen_dirty_seq: u64,
    scan_started_dirty_seq: u64,
    published_dirty_seq: u64,
    lease_published: bool,
    in_flight_load: Option<(EffectId, u64)>,
    blocked_output: Option<EffectId>,
    /// The last frame recorded for the connection in
    /// `DeliveryShardWorker::frames`.
    last_frame: FrameLink,
    output: ShardOutput,
}

/// How far the output of a connection has got with its live messages, by the
/// reports of their frames, and the point that its lane waits for
/// (`net::live`, on one thread).
#[derive(Clone, Copy, Default)]
struct ShardOutput {
    gone: OutputMark,
    point: Option<OutputMark>,
}

impl ShardOutput {
    /// `Effect::AwaitOutput`. Returns how far it has got if it is there.
    fn ask(&mut self, point: OutputMark) -> Option<OutputMark> {
        self.point = (!self.gone.reaches(point)).then_some(point);
        self.point.is_none().then_some(self.gone)
    }

    /// A message of `bytes` has ended. Returns how far that takes it, if it is
    /// to the point that the lane waits for.
    fn left(&mut self, bytes: u64) -> Option<OutputMark> {
        self.gone = self.gone.plus(1, bytes);
        let gone = self.gone;
        self.point.take_if(|point| gone.reaches(*point))?;
        Some(gone)
    }
}

struct ShardPendingFrame {
    connection: ConnectionKey,
    kind: FrameKind,
    packet_kind: &'static str,
    packet_id: u16,
    /// The frame was refused once on a full output queue and journaled
    /// `effect_retained`: its failed write is journaled too.
    was_retained: bool,
    /// The frame recorded before it on its connection
    /// (`ShardSession::last_frame`).
    before: FrameLink,
    /// A live message: the owner is told only how far the output has got.
    live: Option<LiveFrame>,
}

struct PendingInlineItem {
    claim: DelegatedClaim,
    topic: SharedBytes,
    payload: SharedBytes,
    expiry: Option<MessageExpiry>,
    properties: Option<Arc<PublishProperties>>,
}

/// What the coordinator has for the core of a shard, and it has not taken yet.
enum Waits {
    Claim(PendingInlineItem),
    Message(DelegatedQos0Batch),
}

/// The line of what waits for the core, in the order it came: a client gets what
/// is published at QoS 1 and at QoS 0 in one order.
#[derive(Default)]
struct WaitingLine {
    line: VecDeque<Waits>,
    /// The messages at QoS 0 in it, and what they count.
    messages: usize,
    bytes: u64,
}

impl WaitingLine {
    fn is_empty(&self) -> bool {
        self.line.is_empty()
    }

    fn claims(&self) -> impl Iterator<Item = &DelegatedClaim> {
        self.line.iter().filter_map(|waits| match waits {
            Waits::Claim(item) => Some(&item.claim),
            Waits::Message(_) => None,
        })
    }

    fn has_claim_of(&self, session: SessionId) -> bool {
        self.claims().any(|claim| claim.target == session)
    }

    fn insert(&mut self, at: usize, waits: Waits) {
        if let Waits::Message(batch) = &waits {
            self.messages += 1;
            self.bytes += batch.message.bytes(batch.targets.len());
        }
        self.line.insert(at, waits);
    }

    fn push(&mut self, waits: Waits) {
        self.insert(self.line.len(), waits);
    }

    fn remove(&mut self, at: usize) -> Option<Waits> {
        let waits = self.line.remove(at)?;
        if let Waits::Message(batch) = &waits {
            self.messages -= 1;
            self.bytes -= batch.message.bytes(batch.targets.len());
        }
        Some(waits)
    }

    fn remove_oldest_message(&mut self) -> Option<DelegatedQos0Batch> {
        let mut line = self.line.iter();
        let at = line.position(|waits| matches!(waits, Waits::Message(_)))?;
        match self.remove(at) {
            Some(Waits::Message(batch)) => Some(batch),
            _ => None,
        }
    }
}

struct DeliveryShardWorker {
    owner: Owner,
    store: ShardStoreHandle,
    coord_rx: Option<crate::wake::LaneReceiver<CoordToShard>>,
    io_inbox: Arc<ShardInbox>,
    notices: Arc<Notices>,
    access: SyncArc<CurrentAccess>,
    events: Events,
    clock: Arc<BrokerClock>,
    limits: Limits,
    cancel: Arc<AtomicBool>,
    started: Instant,
    progress: u64,
    stopping: bool,
    /// The least it held since it stops: one less is a step of the stop.
    fewest_at_stop: usize,
    stop: SyncArc<SyncAtomicBool>,
    #[cfg(test)]
    wakes_held: bool,
    /// `ShardTest::HoldBeforePass`, until the next pass.
    #[cfg(test)]
    hold_before_pass: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,

    sessions: SegmentedMap<SessionId, ShardSession>,
    // The coordinator retains the closing peer until its own receipt is set.
    // This bounds the number of fences by the process connection limit.
    pending_detaches: BTreeMap<ConnectionKey, (u64, Arc<AtomicBool>)>,
    /// Which of them the next look concerns.
    detach_looks: DetachLooks,
    outgoing_bindings: SegmentedMap<(ConnectionKey, OutboundPacketId), PubackTarget>,
    retained_output: crate::retained_output::RetainedOutput,
    frames: ScopedFlatMap<EffectId, ShardPendingFrame>,
    inflight: ScopedFlatMap<EffectId, OperationId>,
    work_reads: ScopedFlatMap<EffectId, SessionId>,
    timers: Timers,

    inputs: VecDeque<Input>,
    store_inputs: VecDeque<Input>,
    /// Work pages received and not yet applied or discarded: each keeps the read credit of its read (`work_reads`) until
    /// then, so that the pages a shard holds stay within its credits.
    pages_held: usize,
    /// The reads of stored work the owner emitted and the store has not
    /// taken yet: each holds its read credit from before its step
    /// (`Owner::set_page_reads_admitted`), so that the outbox never
    /// refuses one for want of a credit, a refusal that would stop the
    /// effects behind it, a finish that frees the payload cache among
    /// them.
    planned_reads: usize,
    /// The sessions whose read of stored work must wait for others, a credit
    /// or room (`DeliveryShardWorker::offer_first_reader`).
    read_line: ReadLine,
    room: RoomWatch,
    ack_inputs: VecDeque<(Input, net::ShardAckCredit)>,
    control_inputs: VecDeque<Input>,
    terminal_inputs: VecDeque<Input>,
    /// O(1) per-connection count of queued terminal inputs so `finish_detaches`
    /// never scans `terminal_inputs` per pending detach (D9).
    terminal_by_conn: SegmentedMap<ConnectionKey, usize>,
    queued_work_sessions: SegmentedSet<SessionId>,
    /// Sessions not read from the store while a committed inline claim of
    /// theirs waits for the core (`fence_after_message`).
    inline_fenced: SegmentedSet<SessionId>,
    waiting: WaitingLine,
    /// What the frames of the live messages have given back
    /// (`Owner::live_freed`).
    live_freed: Freed,
    io_scratch: VecDeque<ShardIoEvent>,
    /// The owner's completions of a pass, moved to the sessions' leases.
    completions: Vec<(SessionId, u32)>,

    message_last_time: Option<MessageTime>,
    last_message_clock_sync: Instant,
    message_clock_needed: bool,
    maintenance_needed: bool,
    receipt_pressure_blocked: bool,
    last_maintenance_flush: Instant,
    timers_dirty: bool,
    #[cfg(test)]
    force_qos0_need_capacity: bool,
    #[cfg(test)]
    force_inline_need_capacity: bool,
    /// `ShardTest::IgnoreFinishInFlight`.
    #[cfg(test)]
    planted_ignore_finish: bool,
    #[cfg(all(test, feature = "test-hooks"))]
    after_empty_barrier: Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
}

impl DeliveryShardWorker {
    #[allow(clippy::too_many_arguments)]
    fn new(
        owner: Owner,
        store: ShardStoreHandle,
        coord_rx: crate::wake::LaneReceiver<CoordToShard>,
        io_inbox: Arc<ShardInbox>,
        notices: Arc<Notices>,
        access: SyncArc<CurrentAccess>,
        events: Events,
        clock: Arc<BrokerClock>,
        limits: Limits,
        cancel: Arc<AtomicBool>,
        stop: SyncArc<SyncAtomicBool>,
    ) -> Self {
        let now = crate::mono::now();
        let sessions = limits.capacities().sessions();
        let rows = limits.capacities().delivery_rows();
        Self {
            stop,
            #[cfg(test)]
            wakes_held: false,
            #[cfg(test)]
            hold_before_pass: None,
            owner,
            store,
            coord_rx: Some(coord_rx),
            io_inbox,
            notices,
            access,
            events,
            clock,
            limits,
            cancel,
            started: now,
            progress: 0,
            stopping: false,
            fewest_at_stop: usize::MAX,
            sessions: SegmentedMap::with_limit(sessions),
            pending_detaches: BTreeMap::new(),
            detach_looks: DetachLooks::default(),
            outgoing_bindings: SegmentedMap::with_limit(rows),
            retained_output: Default::default(),
            frames: ScopedFlatMap::with_limit(rows),
            inflight: ScopedFlatMap::new(),
            work_reads: ScopedFlatMap::new(),
            timers: Timers::default(),
            inputs: VecDeque::new(),
            store_inputs: VecDeque::new(),
            pages_held: 0,
            planned_reads: 0,
            read_line: ReadLine::new(sessions),
            room: RoomWatch::default(),
            ack_inputs: VecDeque::new(),
            control_inputs: VecDeque::new(),
            terminal_inputs: VecDeque::new(),
            terminal_by_conn: SegmentedMap::with_limit(sessions),
            queued_work_sessions: SegmentedSet::with_limit(sessions),
            inline_fenced: SegmentedSet::with_limit(sessions),
            waiting: WaitingLine::default(),
            live_freed: Freed::default(),
            io_scratch: VecDeque::new(),
            completions: Vec::new(),
            message_last_time: None,
            last_message_clock_sync: now,
            message_clock_needed: true,
            maintenance_needed: false,
            receipt_pressure_blocked: false,
            last_maintenance_flush: now,
            timers_dirty: false,
            #[cfg(test)]
            force_qos0_need_capacity: false,
            #[cfg(test)]
            force_inline_need_capacity: false,
            #[cfg(test)]
            planted_ignore_finish: false,
            #[cfg(all(test, feature = "test-hooks"))]
            after_empty_barrier: None,
        }
    }

    fn notify_coord(&self, notice: ShardToCoord) {
        self.notices.publish(notice);
    }

    /// Registers the shard's receipts by `deadline`.
    fn register_receipts(&mut self, deadline: Instant) -> Result<(), Failure> {
        self.begin_registration();
        while let Some(wait) = self.register_step(deadline)? {
            self.store.wake.wait(wait);
        }
        Ok(())
    }

    /// Asks for the registration of the shard's receipts, once.
    fn begin_registration(&mut self) {
        self.control_inputs.push_back(Input::MaintainReceipts);
    }

    /// One step of `register_receipts`: `None` once the shard's receipts
    /// are registered, or how long to wait on the shard's wake before the
    /// next step.
    fn register_step(&mut self, deadline: Instant) -> Result<Option<Duration>, Failure> {
        if self.owner.collection_ready() {
            return Ok(None);
        }
        if self.cancel.load(Ordering::Relaxed) {
            return Err(Failure::plain("startup_cancelled"));
        }
        if crate::mono::now() >= deadline {
            return Err(Failure::plain("shard_receipt_registration_deadline"));
        }
        #[cfg(test)]
        if let Some(seam) = AFTER_REGISTRATION_CHECK.with(|seam| seam.borrow_mut().take()) {
            seam();
        }
        self.drain_store_replies()?;
        self.due_deadlines(crate::mono::now())?;
        self.drain_inputs()?;
        self.dispatch()?;
        // Completed or not, a step that ends past the deadline is late:
        // readiness is reported only when observed before it.
        let now = crate::mono::now();
        if now >= deadline {
            return Err(Failure::plain("shard_receipt_registration_deadline"));
        }
        if !self.owner.collection_ready() {
            return Ok(Some(
                Duration::from_millis(2).min(deadline.saturating_duration_since(now)),
            ));
        }
        Ok(None)
    }

    fn run_loop(&mut self) -> Result<(), Failure> {
        loop {
            match self.pass()? {
                ShardPass::Again => {}
                ShardPass::Wait(wait) => {
                    self.store.wake.wait(wait);
                }
                ShardPass::Exit => return Ok(()),
            }
        }
    }

    /// One pass of the shard's loop: its phases in their fixed order, then
    /// the stop decision and the wait decision. It never waits: where the
    /// loop waited, the pass returns `Wait` and the caller waits.
    fn pass(&mut self) -> Result<ShardPass, Failure> {
        #[cfg(test)]
        if let Some((reached, release)) = self.hold_before_pass.take() {
            let _ = reached.send(());
            let _ = release.recv();
        }
        let before = self.progress;
        let now = crate::mono::now();
        {
            // The wake-ups this pass gives the reactors are coalesced
            // and given when the guard drops, before any wait.
            let _wakes = net::hold_wakes();
            #[cfg(test)]
            {
                self.wakes_held = true;
            }
            self.drain_store_replies()?;
            if !self.owner.outbox_is_empty() {
                self.dispatch()?;
            }
            self.drain_io_events()?;
            self.take_access();
            self.drain_inputs()?;
            self.drain_coord_messages()?;
            self.take_access();
            self.drain_waiting()?;
            self.due_deadlines(now)?;
            self.drain_inputs()?;
            self.dispatch()?;
            self.look_for_room();
            self.schedule_maintenance();
            self.report_completions();
        }
        #[cfg(test)]
        {
            self.wakes_held = false;
        }

        if self.stopping {
            // Its lane is empty and nobody sends any more: what it still
            // holds only decreases, but for what an answer adds, which is
            // no step (`runtime::stop`).
            let left = self.inflight.len()
                + self.work_reads.len()
                + self.control_inputs.len()
                + self.retained_output.owed()
                + self.waiting.line.len();
            if left < self.fewest_at_stop {
                self.fewest_at_stop = left;
                self.notices.ending.completed();
            }
            if self.inflight.is_empty()
                && self.work_reads.is_empty()
                && self.control_inputs.is_empty()
                && self.owner.outbox_is_empty()
                && self.retained_output.is_empty()
                && self.waiting.is_empty()
            {
                crate::model_trace::emit(|| Some(self.trace_exit("drained")));
                return Ok(ShardPass::Exit);
            }
            // A cancelled stop still sheds every parked QoS 0 delivery
            // with its entry: one pass sheds at most its drain budget.
            if self.cancel.load(Ordering::Relaxed)
                && self.inflight.is_empty()
                && self.waiting.messages == 0
            {
                crate::model_trace::emit(|| Some(self.trace_exit("cancelled")));
                return Ok(ShardPass::Exit);
            }
        }

        if self.progress == before {
            let wait = if !self.owner.outbox_is_empty()
                || !self.retained_output.is_empty()
                || !self.waiting.is_empty()
                || self.stopping
            {
                BACKPRESSURE_TICK
            } else {
                self.idle_wait(now)
            };
            // A hold kept through the wait would suppress the kicks of
            // every producer that holds nothing (record 0044, model
            // reactor-wake).
            #[cfg(test)]
            assert!(
                !self.wakes_held,
                "a delivery shard waits while it holds the reactors' wake-ups"
            );
            return Ok(ShardPass::Wait(wait));
        }
        Ok(ShardPass::Again)
    }

    /// Takes the access rules if they were replaced: after the shard took
    /// something that may let a message leave, and before one does.
    fn take_access(&mut self) {
        if let Some((policy, revision)) = self.access.other_than(self.owner.access_revision()) {
            self.owner.shard_set_access(policy, revision);
        }
    }

    /// Hands the deliveries this pass finished or expired to the
    /// coordinator, through each session's lease.
    fn report_completions(&mut self) {
        self.owner.take_completions(&mut self.completions);
        for (session, count) in self.completions.drain(..) {
            if let Some(held) = self.sessions.get(&session) {
                held.lease.completed.fetch_add(count, SyncOrdering::Release);
            }
        }
    }

    fn idle_wait(&self, now: Instant) -> Duration {
        self.timers
            .earliest()
            .map_or(IDLE_TICK, |due| due.saturating_duration_since(now))
            .min(IDLE_TICK)
    }

    fn message_now(&mut self) -> Result<MessageTime, Failure> {
        let now = self
            .clock
            .now()
            .map_err(|error| Failure::plain(error.code()))?;
        if self.message_last_time.is_some_and(|last| now < last) {
            return Err(Failure::plain("message_clock_regressed"));
        }
        self.message_last_time = Some(now);
        Ok(now)
    }

    fn queue_work(&mut self, session: SessionId) {
        if self.queued_work_sessions.insert(session) {
            self.inputs.push_back(Input::WorkAvailable { session });
        }
    }

    /// The read credits free: the shard's limit less the reads planned or
    /// outstanding and the pages held.
    fn page_credits_free(&self) -> usize {
        self.limits
            .in_flight
            .saturating_sub(self.planned_reads + self.work_reads.len() + self.pages_held)
    }

    /// Whether the next step of `Input::WorkAvailable` may emit a read of
    /// stored work of `session`: if none waits before it and a credit is
    /// free, it is taken now, before the read exists, and returned if the
    /// step emits none.
    fn page_read_admitted(&mut self, session: SessionId) -> bool {
        let admitted = self.page_credits_free() > 0
            && self
                .read_line
                .may_read(session, || self.owner.connection_of(session));
        self.owner.set_page_reads_admitted(admitted);
        if admitted {
            self.planned_reads += 1;
        }
        admitted
    }

    /// `Runtime::look_for_room` for the sessions of this shard.
    #[inline]
    fn look_for_room(&mut self) {
        (self.room).look(&mut self.owner, &self.read_line, &self.sessions);
    }

    /// `Runtime::offer_first_reader` for the sessions of this shard.
    fn offer_first_reader(&mut self) {
        if !self.read_line.is_empty()
            && self.page_credits_free() > 0
            && let Some(session) = self.read_line.to_offer(
                |first| self.owner.connection_of(first),
                |bytes| self.owner.has_page_room(bytes),
            )
        {
            self.queue_work(session);
        }
    }

    /// `Runtime::reader_stepped` for the sessions of this shard.
    #[cold]
    fn reader_stepped(&mut self, session: SessionId) {
        if !self.read_line.is_first(session) {
            return;
        }
        if self.owner.has_ready_work(session) {
            self.queue_work(session);
        } else {
            self.read_line.leave(session);
            self.owner
                .set_page_reads_wait(self.read_line.waits_for_room());
        }
    }

    /// `session`'s read of stored work must wait: it waits in the line, once
    /// whatever it asks. One refused for want of `bytes` takes those of the
    /// messages that cannot be sent now, durable in the store.
    #[cold]
    fn await_page_read(&mut self, session: SessionId, bytes: Option<u64>) {
        let connection = self.owner.connection_of(session);
        self.read_line.wait(session, connection);
        if let Some(bytes) = bytes {
            if self.owner.evict_unsendable_payloads(bytes) > 0 {
                self.queue_work_front(session);
            } else {
                self.read_line.refused(connection, bytes);
                self.room.read_refused();
            }
            self.owner
                .set_page_reads_wait(self.read_line.waits_for_room());
        }
    }

    /// `Runtime::stranded_work` for the sessions of this shard: a
    /// connected session with ready work, or with room to give back for its
    /// next page, has a work turn queued or a wake pending (a read of its work
    /// in flight, a page waiting). The turn is read in the lanes, never from
    /// the once-only flag. Tests.
    #[cfg(test)]
    pub(crate) fn stranded_work(&self) -> Option<String> {
        for (session, _) in self.sessions.iter() {
            let session = *session;
            let Some(generation) = self.owner.connection_of(session) else {
                continue;
            };
            if !self.owner.has_ready_work(session) && !self.owner.replay_room_due(session) {
                continue;
            }
            let woken = self.work_reads.values().any(|s| *s == session)
                || self.read_line.contains(&session)
                || self
                    .inputs
                    .iter()
                    .chain(self.store_inputs.iter())
                    .any(|input| {
                        matches!(input, Input::WorkPage { session: s, .. } | Input::WorkAvailable { session: s } if *s == session)
                    });
            if !woken {
                return Some(format!(
                    "shard session {} on connection {} has ready work (first queued row {:?}) and no work turn or wake",
                    session.get(),
                    generation.get(),
                    self.owner.first_queued_row(session),
                ));
            }
        }
        None
    }

    /// Queues a work turn for every session the last step of the owner
    /// reported as possibly ready, `except` the one its caller handled,
    /// when the session has ready work. Read right after that step,
    /// before anything steps the owner again (ADR 0073).
    fn queue_reported_ready(&mut self, except: Option<SessionId>) {
        if !self.owner.last_step_may_unblock_work() {
            return;
        }
        let Some(first) = self.owner.last_inline_ready_target() else {
            return;
        };
        if Some(first) != except {
            self.reported_ready(first);
        }
        if self.owner.last_inline_ready_extra().is_empty() {
            return;
        }
        let extra = self.owner.last_inline_ready_extra().to_vec();
        for session in extra {
            if Some(session) != except {
                self.reported_ready(session);
            }
        }
    }

    fn reported_ready(&mut self, session: SessionId) {
        if self.owner.has_ready_work(session) {
            self.queue_work_front(session);
        }
        self.give_replay_room(session);
    }

    /// Tells the coordinator that `session` has room for the next page of its
    /// retained replay, if it asked and it is time.
    fn give_replay_room(&mut self, session: SessionId) {
        if self.owner.shard_take_replay_room(session) {
            self.notify_coord(ShardToCoord::ReplayRoom { session });
        }
    }

    fn queue_work_front(&mut self, session: SessionId) {
        if self.queued_work_sessions.insert(session) {
            self.inputs.push_front(Input::WorkAvailable { session });
        }
    }

    /// Fences `session` from reads of the store, or opens it, after a dirty
    /// message of the coordinator. A message without sequence means inline
    /// claims are pending: one may commit, and a read would deliver its
    /// row before the claim arrives, then again. A message with a sequence
    /// comes after every claim committed for the session; those still
    /// waiting for the core are applied before the session is read.
    fn fence_after_message(&mut self, session: SessionId, dirty_seq: u64) {
        let pending = dirty_seq == 0;
        let waiting = !pending && self.waiting.has_claim_of(session);
        if waiting {
            self.inline_fenced.insert(session);
        } else if !self.inline_fenced.is_empty() {
            self.inline_fenced.remove(&session);
        }
        self.owner.shard_fence_scans(session, pending || waiting);
    }

    /// Opens the sessions whose waiting claims are all applied.
    fn open_drained_fences(&mut self) {
        let drained: Vec<SessionId> = self
            .inline_fenced
            .iter()
            .copied()
            .filter(|&session| !self.waiting.has_claim_of(session))
            .collect();
        for session in drained {
            self.inline_fenced.remove(&session);
            self.owner.shard_fence_scans(session, false);
            self.queue_work(session);
        }
    }

    /// `model-trace`: the rows of a claim's session in the core, and
    /// whether one holds the claim's identifier.
    #[cfg(feature = "model-trace")]
    fn lease_rows(&self, claim: &DelegatedClaim) -> Option<(usize, bool)> {
        let generation = self.sessions.get(&claim.target)?.generation;
        lease_trace::rows(
            self.owner
                .shard_inline_eligibility(claim.target, generation),
            claim.packet_id.get(),
        )
    }

    fn try_publish_lease(&mut self, session: SessionId) {
        let Some(sess) = self.sessions.get_mut(&session) else {
            return;
        };
        if sess.lease_published || sess.seen_dirty_seq == 0 {
            return;
        }
        if sess.scan_started_dirty_seq < sess.seen_dirty_seq {
            return;
        }
        // A committed inline claim not yet applied is no row of the core:
        // published now, the lease would not count its identifier.
        if self.waiting.has_claim_of(session) {
            return;
        }
        let generation = sess.generation;
        let rm = usize::from(
            sess.receive_maximum
                .min(mqttiumd_core::owner::MAX_OUTGOING_WINDOW),
        );
        let preclaim_cap = 2 * rm;
        if let Some((in_flight, used_pi)) = self.owner.shard_inline_eligibility(session, generation)
        {
            sess.lease.publish_eligible(
                generation,
                preclaim_cap,
                in_flight,
                used_pi,
                sess.seen_dirty_seq,
            );
            #[cfg(feature = "model-trace")]
            lease_trace::shard_emit(Some(session), |_| {
                lease_trace::shard(
                    "Publish",
                    json!({
                        "acked": sess.seen_dirty_seq,
                        "inflight": in_flight,
                        "used": lease_trace::identifiers(&used_pi),
                    }),
                )
            });
            sess.published_dirty_seq = sess.seen_dirty_seq;
            sess.lease_published = true;
            self.owner.shard_lease_published(session);
        }
    }

    fn drain_store_replies(&mut self) -> Result<(), Failure> {
        for _ in 0..crate::writer::CONTROL_QUEUE {
            match self.store.control_receiver.try_recv() {
                Ok(ControlResponse::Collected {
                    effect,
                    collection,
                    result,
                    ..
                }) => {
                    self.progress = self.progress.wrapping_add(1);
                    let reply = result?;
                    if self.owner.collection_reply_is_live(effect, collection) {
                        self.control_inputs.push_back(Input::ReceiptsCollected {
                            effect,
                            collection,
                            reply,
                        });
                    }
                }
                Ok(ControlResponse::Failed(err)) => return Err(err),
                Ok(_) => {}
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    if self.stopping || self.cancel.load(Ordering::Relaxed) {
                        self.stopping = true;
                        break;
                    }
                    return Err(Failure::plain("shard_writer_control_disconnected"));
                }
            }
        }

        for _ in 0..crate::writer::QUEUE {
            match self.store.receiver.try_recv() {
                Ok(Response::Store {
                    effect,
                    operation,
                    reply,
                    ..
                }) => {
                    self.progress = self.progress.wrapping_add(1);
                    if self.inflight.remove(&effect) != Some(operation) {
                        return Err(Failure::plain("shard_uncorrelated_store_result"));
                    }
                    self.store_inputs.push_back(Input::StoreResult {
                        effect,
                        operation,
                        reply,
                    });
                }
                Ok(Response::Work {
                    effect,
                    session,
                    result,
                }) => {
                    self.progress = self.progress.wrapping_add(1);
                    if self.work_reads.remove(&effect) != Some(session) {
                        return Err(Failure::plain("shard_uncorrelated_work_page"));
                    }
                    let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                    if !self.sessions.contains_key(&session) {
                        self.owner.page_gone(effect);
                        self.offer_first_reader();
                        continue;
                    }
                    if let Some(sess) = self.sessions.get_mut(&session)
                        && sess.in_flight_load.is_some_and(|(eid, _)| eid == effect)
                    {
                        let (_, started_seq) = sess.in_flight_load.take().expect("checked");
                        if page.next.is_none() && page.left_out == 0 {
                            sess.scan_started_dirty_seq =
                                sess.scan_started_dirty_seq.max(started_seq);
                        }
                    }
                    self.message_clock_needed = true;
                    self.pages_held += 1;
                    self.store_inputs.push_back(Input::WorkPage {
                        effect,
                        session,
                        items: page.items,
                        next: page.next,
                        left_out: page.left_out,
                        frontier: page.frontier,
                        read_rev: page.read_rev,
                    });
                }
                Ok(Response::Stopped) => {
                    self.stopping = true;
                    break;
                }
                Ok(_) => {}
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    if self.stopping || self.cancel.load(Ordering::Relaxed) {
                        self.stopping = true;
                        break;
                    }
                    return Err(Failure::plain("shard_writer_disconnected"));
                }
            }
        }
        Ok(())
    }

    fn drain_io_events(&mut self) -> Result<(), Failure> {
        let mut scratch = std::mem::take(&mut self.io_scratch);
        scratch.clear();
        let taken = self.io_inbox.drain_into(&mut scratch, 1024);
        if taken == 0 {
            self.io_scratch = scratch;
            return Ok(());
        }
        self.progress = self.progress.wrapping_add(taken as u64);
        while let Some(event) = scratch.pop_front() {
            match event {
                ShardIoEvent::AckPacket {
                    credit,
                    connection,
                    first,
                    body,
                } => {
                    self.note_detach_of(Some(connection.session));
                    let Some(sess) = self.sessions.get(&connection.session) else {
                        continue;
                    };
                    if sess.generation != connection.generation {
                        continue;
                    }
                    let version = sess.version;
                    if self
                        .limits
                        .settings
                        .packet_too_large(version == Version::V5, codec::wire_size(body.len()))
                    {
                        self.notify_coord(ShardToCoord::CloseConnection {
                            generation: connection.generation,
                            code: "packet_too_large",
                            disconnect_reason: Some(0x95),
                            transport_ended: false,
                        });
                        continue;
                    }
                    match codec::decode_for_with_cache(version, first, &body, BOUNDS, None) {
                        Ok(Packet::Core(InboundPacket::Puback { packet_id, reason })) => {
                            #[cfg(feature = "model-trace")]
                            lease_trace::shard_emit(Some(connection.session), |_| {
                                lease_trace::shard("PubackRecv", json!({ "pid": packet_id.get() }))
                                    .recv(lease_trace::puback(packet_id.get()))
                            });
                            let target = self
                                .outgoing_bindings
                                .get(&(connection, packet_id))
                                .copied();
                            self.ack_inputs.push_back((
                                Input::ObservedPuback {
                                    connection,
                                    packet_id,
                                    reason,
                                    target,
                                },
                                credit,
                            ));
                        }
                        Ok(Packet::Core(InboundPacket::Qos2Ack {
                            kind,
                            packet_id,
                            reason,
                        })) => {
                            let target = self
                                .outgoing_bindings
                                .get(&(connection, packet_id))
                                .copied();
                            self.ack_inputs.push_back((
                                Input::ObservedQos2Ack {
                                    connection,
                                    kind,
                                    packet_id,
                                    reason,
                                    target,
                                },
                                credit,
                            ));
                        }
                        Ok(_) => {}
                        Err(error) => {
                            self.notify_coord(ShardToCoord::CloseConnection {
                                generation: connection.generation,
                                code: "packet_refused",
                                disconnect_reason: (version == Version::V5)
                                    .then_some(error.reason_code()),
                                transport_ended: false,
                            });
                        }
                    }
                }
                ShardIoEvent::Written {
                    generation,
                    written,
                    ..
                } => {
                    #[cfg(feature = "model-trace")]
                    let traced = written.correlation();
                    let reported = written.correlation();
                    self.note_detach_of(reported.map(|(_, key)| key.session));
                    self.handle_written(generation, written)?;
                    #[cfg(feature = "model-trace")]
                    if let Some((effect, key)) = traced {
                        self.trace_written(effect, key);
                    }
                }
            }
        }
        self.io_scratch = scratch;
        Ok(())
    }

    /// Something happened that a pending detach may have waited for: to
    /// `session`, or to a session it does not name.
    #[inline]
    fn note_detach_of(&mut self, session: Option<SessionId>) {
        if self.pending_detaches.is_empty() {
            return;
        }
        match session {
            Some(session) => self.detach_looks.sessions.push(session),
            None => self.detach_looks.every = true,
        }
    }

    /// The frame of a live message to `connection` has ended: written, or lost
    /// for `reason`.
    fn live_ended(
        &mut self,
        connection: ConnectionKey,
        live: LiveFrame,
        reason: Option<Qos0DropReason>,
    ) -> Result<(), Failure> {
        let (origin, bytes) = (live.origin(), live.carried());
        self.live_freed += live.end();
        self.owner.live_freed(self.live_freed);
        if let Some(reason) = reason {
            self.events
                .qos0_dropped(
                    Qos0Origin::Live(origin),
                    Some(connection.session),
                    1,
                    reason,
                )
                .map_err(|_| Failure::plain("events_unavailable"))?;
        }
        let session = (self.sessions.get_mut(&connection.session))
            .filter(|session| session.generation == connection.generation);
        if let Some(gone) = session.and_then(|session| session.output.left(bytes)) {
            self.push_terminal_back(Input::OutputGone {
                connection,
                gone,
                waited: true,
            });
        }
        Ok(())
    }

    fn push_terminal_back(&mut self, input: Input) {
        push_terminal_back(&mut self.terminal_inputs, &mut self.terminal_by_conn, input);
    }

    /// Whether a write report of `effect` for `connection`, which came by
    /// the route of `route`, names a pending frame: none (`false`), or the
    /// frame queued for that connection on that route. Anything else is
    /// `frame_connection_mismatch`, decided before the report changes
    /// anything.
    fn written_frame_is_pending(
        &self,
        route: ConnectionGeneration,
        effect: EffectId,
        connection: ConnectionKey,
    ) -> Result<bool, Failure> {
        let Some(frame) = self.frames.get(&effect) else {
            return Ok(false);
        };
        if frame.connection != connection || connection.generation != route {
            return Err(Failure::plain("frame_connection_mismatch"));
        }
        Ok(true)
    }

    fn handle_written(
        &mut self,
        route: ConnectionGeneration,
        written: Written,
    ) -> Result<(), Failure> {
        match written {
            Written::NotStarted {
                correlation: Some((effect, connection)),
            } => {
                if self.written_frame_is_pending(route, effect, connection)?
                    && let Some(frame) = self.frames.remove(&effect)
                {
                    if let Some(live) = frame.live {
                        self.live_ended(connection, live, Some(Qos0DropReason::MessageExpired))?;
                    } else if frame.kind == FrameKind::Publish0 {
                        self.push_terminal_back(Input::Qos0EmitRefused {
                            effect,
                            connection,
                            reason: Qos0DropReason::MessageExpired,
                        });
                    } else {
                        self.push_terminal_back(Input::FrameResult {
                            effect,
                            connection,
                            progress: FrameProgress::Expired,
                        });
                    }
                }
            }
            Written::Complete {
                correlation: Some((effect, connection)),
                bytes,
            } => {
                if self.written_frame_is_pending(route, effect, connection)?
                    && let Some(frame) = self.frames.remove(&effect)
                {
                    if frame.kind == FrameKind::Publish0 {
                        self.events
                            .emit_with("frame_written", || {
                                json!({
                                    "connection": connection.generation.get().to_string(),
                                    "details": {
                                        "packet_kind": "PUBLISH",
                                        "qos": 0,
                                        "effect": shard_effect_text(effect),
                                        "bytes": bytes,
                                    },
                                })
                            })
                            .map_err(|_| Failure::plain("events_unavailable"))?;
                    } else if frame.kind != FrameKind::Pingresp {
                        self.events
                            .emit_with("frame_written", || {
                                json!({
                                    "connection": connection.generation.get().to_string(),
                                    "details": {
                                        "packet_kind": frame.packet_kind,
                                        "effect": shard_effect_text(effect),
                                        "packet_id": frame.packet_id,
                                        "publish_order": "",
                                        "bytes": bytes,
                                    },
                                })
                            })
                            .map_err(|_| Failure::plain("events_unavailable"))?;
                    }
                    if let Some(live) = frame.live {
                        return self.live_ended(connection, live, None);
                    }
                    self.push_terminal_back(Input::FrameResult {
                        effect,
                        connection,
                        progress: FrameProgress::Written {
                            confirmed: bytes as u64,
                            total: bytes as u64,
                        },
                    });
                }
            }
            Written::Failed {
                correlation: Some((effect, connection)),
                code,
            } => {
                if self.written_frame_is_pending(route, effect, connection)?
                    && let Some(frame) = self.frames.remove(&effect)
                {
                    // As the coordinator's `retained_write_failed`: a frame
                    // journaled `effect_retained` ends with a terminal entry.
                    if frame.was_retained {
                        self.events
                            .emit_with("frame_failed", || {
                                json!({
                                    "connection": connection.generation.get().to_string(),
                                    "details": {
                                        "effect": shard_effect_text(effect),
                                        "packet_kind": frame.packet_kind,
                                        "code": code,
                                    },
                                })
                            })
                            .map_err(|_| Failure::plain("events_unavailable"))?;
                    }
                    if let Some(live) = frame.live {
                        self.live_ended(connection, live, Some(Qos0DropReason::WriteFailed))?;
                    } else if frame.kind == FrameKind::Publish0 {
                        self.push_terminal_back(Input::Qos0EmitRefused {
                            effect,
                            connection,
                            reason: Qos0DropReason::WriteFailed,
                        });
                    } else {
                        self.push_terminal_back(Input::FrameResult {
                            effect,
                            connection,
                            progress: FrameProgress::Failed,
                        });
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// What the detach of `key` waits for: the last reports of its
    /// transport, a result queued here, then what the owner says.
    fn detach_progress(&self, key: ConnectionKey) -> ShardAckProgress {
        let io_pending = self.sessions.get(&key.session).is_some_and(|session| {
            session.generation == key.generation
                && (session.outgoing.pending_shard_acks() != 0
                    || session.outgoing.pending_shard_written() != 0)
        });
        if io_pending || self.terminal_by_conn.contains_key(&key) {
            return ShardAckProgress::Waiting;
        }
        let progress = self.owner.shard_ack_progress(key);
        #[cfg(test)]
        let progress = self.planted_progress(progress);
        progress
    }

    /// Finishes the detaches nothing holds any more, among those of the
    /// sessions something happened to since the last look.
    fn finish_detaches(&mut self) -> Result<(), Failure> {
        if self.pending_detaches.is_empty() {
            return Ok(());
        }
        // The reactor task has already finished. No later packet or write
        // report can enter behind this generation's final observation.
        let mut actionable = Vec::new();
        let mut looks = std::mem::take(&mut self.detach_looks);
        let mut awaits_room = false;
        let mut look = |key: ConnectionKey| {
            crate::runtime::note_end_visited(1);
            match self.detach_progress(key) {
                ShardAckProgress::Waiting => {}
                ShardAckProgress::WaitingForRoom => awaits_room = true,
                ShardAckProgress::Settled => actionable.push(key),
            }
        };
        if looks.every {
            self.pending_detaches.keys().copied().for_each(&mut look);
        } else {
            looks.sessions.sort_unstable();
            looks.sessions.dedup();
            for &session in &looks.sessions {
                let of_session = |generation| ConnectionKey {
                    session,
                    generation,
                };
                self.pending_detaches
                    .range(
                        of_session(ConnectionGeneration::new(0))
                            ..=of_session(ConnectionGeneration::new(u64::MAX)),
                    )
                    .for_each(|(&key, _)| look(key));
            }
            #[cfg(test)]
            for &key in self.pending_detaches.keys() {
                assert!(
                    looks.sessions.binary_search(&key.session).is_ok()
                        || self.detach_progress(key).is_waiting(),
                    "the detach of {key:?} can finish and nothing looks at it"
                );
            }
        }
        // The places all the sessions share come back with no name: a
        // detach that waits for one has them all looked at.
        looks.sessions.clear();
        looks.every = awaits_room;
        self.detach_looks = looks;
        for key in actionable {
            // An earlier detach of this pass may have taken the places the
            // drops of this generation's held QoS 0 deliveries need: the
            // fence is read again against the box as it is now.
            let again = self.detach_progress(key);
            if again.is_waiting() {
                self.detach_looks.every |= again == ShardAckProgress::WaitingForRoom;
                continue;
            }
            #[cfg(feature = "model-trace")]
            let traced = self.detach_observed(key);
            let (dirty_seq, completed) =
                self.pending_detaches.remove(&key).expect("selected fence");
            // A session already on a later connection left nothing of this
            // one behind (`CoordToShard::Attach`).
            if let Some(last) = self
                .sessions
                .get(&key.session)
                .filter(|session| session.generation == key.generation)
                .map(|session| session.last_frame)
            {
                self.cleanup_generation_state(key, last)?;
            }
            self.owner
                .shard_detach_session(key.session, key.generation)
                .map_err(|_| Failure::plain("shard_detach_fault"))?;
            if let Some(sess) = self.sessions.get_mut(&key.session)
                && sess.generation == key.generation
            {
                sess.lease_published = false;
                sess.seen_dirty_seq = dirty_seq;
                sess.in_flight_load = None;
            }
            completed.store(true, Ordering::Release);
            #[cfg(feature = "model-trace")]
            if let Some(observed) = traced {
                self.trace_shard(key.session, || {
                    crate::model_trace::Record::new(
                        crate::model_trace::Actor::Thread,
                        "Detached",
                        observed,
                    )
                    .send(crate::model_trace::Cause::Named("detached".to_owned()))
                });
            }
            self.notices.wake_coordinator();
            self.progress = self.progress.wrapping_add(1);
        }
        Ok(())
    }

    fn drain_coord_messages(&mut self) -> Result<(), Failure> {
        let coord_rx = self
            .coord_rx
            .take()
            .expect("coord_rx present during shard drain");
        let stop = SyncArc::clone(&self.stop);
        let drained = drain_lane_pass(
            &coord_rx,
            &stop,
            256,
            self,
            Self::handle_coord_message,
            #[cfg(all(test, feature = "test-hooks"))]
            |worker| {
                if let Some((reached, release)) = worker.after_empty_barrier.take() {
                    let _ = reached.send(());
                    let _ = release.recv();
                }
                after_first_empty(worker.owner.id());
            },
            #[cfg(test)]
            SKIP_REDRAIN_ON_STOP.with(std::cell::Cell::get),
            #[cfg(feature = "model-trace")]
            Self::trace_lane_point,
        );
        self.coord_rx = Some(coord_rx);
        if drained? {
            self.stopping = true;
            crate::model_trace::emit(|| Some(self.trace_record("ShardStopping", None)));
        }
        self.finish_detaches()
    }

    /// The record of this shard's step `action`, with what the shard holds
    /// right after it (`models/shard-stop/README.md`, "Trace check").
    fn trace_record(&self, action: &'static str, stop: Option<bool>) -> crate::model_trace::Record {
        let owner = self.owner.id().get();
        let mut obs = serde_json::json!({
            "inflight": self.inflight.len(),
            "stopping": self.stopping,
        });
        if let Some(stop) = stop {
            obs["stop"] = stop.into();
        }
        crate::model_trace::Record::new(crate::model_trace::Actor::Shard(owner), action, obs)
            .shard(owner)
    }

    /// Records one point of `drain_lane_pass` on the coordinator's lane.
    #[cfg(feature = "model-trace")]
    fn trace_lane_point(&mut self, point: LanePoint) {
        let owner = self.owner.id().get();
        crate::model_trace::emit(|| {
            Some(match point {
                LanePoint::StopLoadEntry(stop) => self.trace_record("StopLoadEntry", Some(stop)),
                LanePoint::Empty => self.trace_record("LaneEmpty", None),
                LanePoint::StopLoad(stop) => self.trace_record("StopLoad", Some(stop)),
                LanePoint::Received => self
                    .trace_record("LaneRecv", None)
                    .recv(crate::model_trace::Cause::Lane(owner)),
                LanePoint::Disconnected => self.trace_record("LaneDisconnected", None),
            })
        });
    }

    /// The record of the shard's exit, with its terminal debts.
    fn trace_exit(&self, exit_path: &'static str) -> crate::model_trace::Record {
        let owner = self.owner.id().get();
        let mut record = self.trace_record("ShardExitOk", None);
        record.obs["exit_path"] = exit_path.into();
        record.obs["cancel_flag"] = self.cancel.load(Ordering::Relaxed).into();
        record.obs["debts"] = serde_json::json!({
            "work_reads": self.work_reads.len(),
            "control_inputs": self.control_inputs.len(),
            "outbox_empty": self.owner.outbox_is_empty(),
            "retained_output_empty": self.retained_output.is_empty(),
            "pending_inline": self.waiting.claims().count(),
            "pending_qos0": self.waiting.messages,
        });
        record.send(crate::model_trace::Cause::Named(format!("exit{owner}")))
    }

    fn handle_coord_message(&mut self, msg: CoordToShard) -> Result<(), Failure> {
        self.progress = self.progress.wrapping_add(1);
        #[cfg(feature = "model-trace")]
        {
            let owner = self.owner.id().get();
            lease_trace::shard_emit(None, |traced| {
                lease_trace::shard("Recv", lease_trace::message(&msg, traced))
                    .shard(owner)
                    .recv(lease_trace::lane(owner))
            });
        }
        match msg {
            CoordToShard::Attach {
                session,
                reader,
                revision,
                generation,
                receive_maximum,
                maximum_packet_size,
                version,
                bridge,
                outgoing,
                lease,
                dirty_seq,
                awaits_qos0,
            } => {
                let old = self
                    .sessions
                    .get(&session)
                    .map(|held| (held.generation, held.last_frame));
                let mut last_frame = FrameLink::NONE;
                let mut output = ShardOutput::default();
                match old {
                    Some((attached, last)) if attached == generation => {
                        last_frame = last;
                        output = self.sessions[&session].output;
                    }
                    // A resumed connection cannot open until the old
                    // generation's detach receipt releases the peer.
                    Some((generation, last)) => {
                        self.cleanup_generation_state(
                            ConnectionKey {
                                session,
                                generation,
                            },
                            last,
                        )?;
                    }
                    None => {}
                }
                self.owner
                    .shard_attach_session(
                        session,
                        reader,
                        revision,
                        generation,
                        receive_maximum,
                        maximum_packet_size,
                    )
                    .map_err(|_| Failure::plain("shard_attach_fault"))?;
                self.owner.connect_qos0_hold(session, awaits_qos0);
                self.sessions.insert(
                    session,
                    ShardSession {
                        generation,
                        version,
                        bridge,
                        max_packet: maximum_packet_size,
                        receive_maximum,
                        outgoing,
                        lease,
                        seen_dirty_seq: dirty_seq,
                        scan_started_dirty_seq: 0,
                        published_dirty_seq: 0,
                        lease_published: false,
                        in_flight_load: None,
                        blocked_output: None,
                        last_frame,
                        output,
                    },
                );
                self.fence_after_message(session, dirty_seq);
                self.queue_work(session);
                self.note_detach_of(Some(session));
                #[cfg(feature = "model-trace")]
                self.trace_attached(session, generation);
            }
            CoordToShard::Detach {
                connection,
                dirty_seq,
                completed,
            } => {
                self.pending_detaches
                    .insert(connection, (dirty_seq, completed));
                self.note_detach_of(Some(connection.session));
                #[cfg(feature = "model-trace")]
                self.trace_shard(connection.session, || {
                    let (queued, indexed) = self.terminals(connection);
                    let acks = self
                        .sessions
                        .get(&connection.session)
                        .map_or(0, |sess| sess.outgoing.pending_shard_acks());
                    crate::model_trace::Record::new(
                        crate::model_trace::Actor::Thread,
                        "DetachTaken",
                        serde_json::json!({
                            "conn": conn_text(connection),
                            "acks": acks,
                            "queued": queued,
                            "indexed": indexed,
                        }),
                    )
                    .recv(crate::model_trace::Cause::Named("detach".to_owned()))
                });
            }
            CoordToShard::Retire { session } => {
                self.note_detach_of(Some(session));
                // It leaves with its bindings and its frames: no other
                // connection of it holds any.
                if let Some(held) = self.sessions.remove(&session) {
                    let connection = ConnectionKey {
                        session,
                        generation: held.generation,
                    };
                    self.cleanup_generation_state(connection, held.last_frame)?;
                }
                // A retired session no longer waits to read.
                self.read_line.leave(session);
                self.owner
                    .set_page_reads_wait(self.read_line.waits_for_room());
                #[cfg(test)]
                assert!(
                    !self
                        .outgoing_bindings
                        .keys()
                        .any(|(bound, _)| bound.session == session),
                    "a binding of session {} outlived its connection",
                    session.get()
                );
                self.owner
                    .shard_retire_session(session)
                    .map_err(|_| Failure::plain("shard_retire_fault"))?;
                self.inline_fenced.remove(&session);
            }
            CoordToShard::Qos0Hold {
                session,
                stored,
                awaits,
            } => {
                self.owner.raise_qos0_hold(session, stored, awaits);
                // Refused, no read follows (`stored_qos0_answered`).
                if !stored {
                    self.queue_work(session);
                }
            }
            CoordToShard::NotifyDirty {
                session,
                dirty_seq,
                clear_known_through,
            } => self.notified(session, dirty_seq, clear_known_through),
            CoordToShard::Stored { receivers } => {
                for (session, dirty_seq) in receivers {
                    self.notified(session, dirty_seq, true);
                }
            }
            CoordToShard::ReplayRoom { session, most_left } => {
                self.owner.shard_request_replay_room(session, most_left);
                self.queue_work(session);
            }
            CoordToShard::DirtyBarrier { session, dirty_seq } => {
                if let Some(sess) = self.sessions.get_mut(&session) {
                    sess.lease_published = false;
                    sess.seen_dirty_seq = sess.seen_dirty_seq.max(dirty_seq);
                }
                self.owner.shard_notify_dirty(session, false);
                self.fence_after_message(session, dirty_seq);
                self.queue_work(session);
            }
            CoordToShard::InlineCommitted {
                topic,
                payload,
                expiry,
                properties,
                claims,
            } => {
                for claim in claims {
                    self.waiting.push(Waits::Claim(PendingInlineItem {
                        claim,
                        topic: topic.clone(),
                        payload: payload.clone(),
                        expiry,
                        properties: properties.clone(),
                    }));
                }
            }
            CoordToShard::Qos0Deliver(batch) => self.wait_qos0(batch)?,
            CoordToShard::MessagesExpired { deliveries } => {
                if !deliveries.is_empty()
                    && let Some(bv) = BoundedVec::from_slice(&deliveries, deliveries.len())
                {
                    self.message_clock_needed = true;
                    self.store_inputs
                        .push_back(Input::MessagesExpired { deliveries: bv });
                }
            }
            #[cfg(test)]
            CoordToShard::Test(test) => match test {
                #[cfg(feature = "test-hooks")]
                ShardTest::ArmAfterEmpty { reached, release } => {
                    self.after_empty_barrier = Some((reached, release));
                }
                ShardTest::ParkQos0BehindNeedCapacity { origin, target } => {
                    self.force_qos0_need_capacity = true;
                    self.wait_qos0(DelegatedQos0Batch {
                        message: mqttiumd_core::owner::LiveMessage {
                            access_revision: self.owner.access_revision(),
                            origin,
                            topic: SharedBytes::copy_from(b"r5/qos0", 64).unwrap(),
                            payload: SharedBytes::copy_from(b"parked", 64).unwrap(),
                            expiry: None,
                            properties: None,
                        },
                        targets: vec![DelegatedQos0Target {
                            target,
                            connection: None,
                            retain: false,
                        }],
                    })?;
                }
                ShardTest::ParkInlineBehindNeedCapacity { claim } => {
                    self.force_inline_need_capacity = true;
                    self.waiting.push(Waits::Claim(PendingInlineItem {
                        claim,
                        topic: SharedBytes::copy_from(b"inline/parked", 64).unwrap(),
                        payload: SharedBytes::copy_from(b"parked", 64).unwrap(),
                        expiry: None,
                        properties: None,
                    }));
                }
                ShardTest::HoldInlineBehindNeedCapacity => {
                    self.force_inline_need_capacity = true;
                }
                ShardTest::ReleaseHeldInline => {
                    self.force_inline_need_capacity = false;
                }
                ShardTest::IgnoreFinishInFlight => {
                    self.planted_ignore_finish = true;
                    self.note_detach_of(None);
                }
                ShardTest::PendingInline(reply) => {
                    let _ = reply.send(
                        self.waiting
                            .claims()
                            .map(|claim| claim.packet_id.get())
                            .collect(),
                    );
                }
                #[cfg(feature = "test-hooks")]
                ShardTest::Probe(reply) => {
                    let _ = reply.send(self.store.sender.try_send(Request::Stop).is_ok());
                }
                ShardTest::HoldBeforePass { reached, release } => {
                    self.hold_before_pass = Some((reached, release));
                }
                other => other.run(),
            },
        }
        Ok(())
    }

    /// Something was stored for `session`, which reads it after what the
    /// coordinator still owes it (`CoordToShard::NotifyDirty`).
    fn notified(&mut self, session: SessionId, dirty_seq: u64, clear_known_through: bool) {
        if let Some(sess) = self.sessions.get_mut(&session) {
            sess.lease_published = false;
            if dirty_seq > 0 {
                sess.seen_dirty_seq = sess.seen_dirty_seq.max(dirty_seq);
            } else {
                sess.seen_dirty_seq = 0;
            }
        }
        self.owner.shard_notify_dirty(session, clear_known_through);
        self.fence_after_message(session, dirty_seq);
        self.queue_work(session);
    }

    /// Every binding names a packet identifier its session holds: the end
    /// of its connection finds it (tests, after each step).
    #[cfg(test)]
    fn check_outgoing_bindings(&self) {
        for ((connection, packet_id), _) in self.outgoing_bindings.iter() {
            assert!(
                self.owner
                    .outgoing_packet_ids(connection.session)
                    .any(|held| held == *packet_id),
                "the binding of packet {} on {connection:?} outlived its delivery",
                packet_id.get()
            );
        }
    }

    /// `connection` ends: its bindings go, and its frames that wait, whose
    /// last recorded is `last`, fail. Both are found from the connection:
    /// the bindings are those of the deliveries its session holds, read
    /// before the owner lets them go.
    fn cleanup_generation_state(
        &mut self,
        connection: ConnectionKey,
        last: FrameLink,
    ) -> Result<(), Failure> {
        if !self.outgoing_bindings.is_empty() {
            for packet_id in self.owner.outgoing_packet_ids(connection.session) {
                crate::runtime::note_end_visited(1);
                self.outgoing_bindings.remove(&(connection, packet_id));
            }
        }
        let waiting = waiting_frames(last, self.owner.outbox().id().into(), |id| {
            self.frames.get(id).map(|frame| frame.before)
        });
        #[cfg(test)]
        {
            assert!(
                !self
                    .outgoing_bindings
                    .keys()
                    .any(|(bound, _)| *bound == connection),
                "a binding of {connection:?} is not one of its session's deliveries"
            );
            assert_eq!(
                waiting.len(),
                self.frames
                    .iter()
                    .filter(|(_, frame)| frame.connection.generation == connection.generation)
                    .count(),
                "the frames of {connection:?} that wait are the last recorded"
            );
        }
        for id in waiting {
            if let Some(frame) = self.frames.remove(&id) {
                if let Some(live) = frame.live {
                    let reason = Qos0DropReason::ConnectionClosed;
                    self.live_ended(frame.connection, live, Some(reason))?;
                } else if frame.kind == FrameKind::Publish0 {
                    self.push_terminal_back(Input::Qos0EmitRefused {
                        effect: id,
                        connection: frame.connection,
                        reason: Qos0DropReason::ConnectionClosed,
                    });
                } else {
                    self.push_terminal_back(Input::FrameResult {
                        effect: id,
                        connection: frame.connection,
                        progress: FrameProgress::Failed,
                    });
                }
            }
        }
        Ok(())
    }

    /// Gives the core what waits for it, in the order it came. A claim that it
    /// has no room for keeps back the later ones, and the messages at QoS 0 for
    /// the clients of these: the room may come from another client only.
    fn drain_waiting(&mut self) -> Result<(), Failure> {
        let mut budget = 1024usize;
        let mut at = 0;
        let mut kept_back = BTreeSet::new();
        while budget > 0
            && let Some(next) = self.waiting.line.get(at)
        {
            match next {
                Waits::Claim(item) => {
                    let target = item.claim.target;
                    if kept_back.is_empty() {
                        // It goes to its connection in its step, a message at
                        // QoS 0 in a later one: those before it go first.
                        if !self.owner.live_qos0_is_served() {
                            self.drain_inputs()?;
                            if !self.owner.live_qos0_is_served() && !self.stopping {
                                break;
                            }
                        }
                        if self.apply_claim(at)? {
                            budget -= 1;
                            continue;
                        }
                    }
                    kept_back.insert(target);
                    at += 1;
                }
                Waits::Message(batch) => {
                    let targets = || batch.targets.iter().map(|to| to.target);
                    if !kept_back.is_empty() && targets().any(|to| kept_back.contains(&to)) {
                        kept_back.extend(targets());
                        at += 1;
                        continue;
                    }
                    budget = budget.saturating_sub(batch.targets.len());
                    if !self.apply_message(at)? {
                        break;
                    }
                }
            }
        }
        if !self.inline_fenced.is_empty() {
            self.open_drained_fences();
        }
        Ok(())
    }

    /// Gives the core the claim at `at` of the line. `false`: it has no room, and
    /// the claim stays.
    fn apply_claim(&mut self, at: usize) -> Result<bool, Failure> {
        let Some(Waits::Claim(item)) = self.waiting.remove(at) else {
            return Err(Failure::plain("shard_core_fault"));
        };
        #[cfg(feature = "model-trace")]
        let rows_before = self.lease_rows(&item.claim);
        let mut close_notices = Vec::new();
        let mut sink = ShardSink {
            store: &mut self.store,
            sessions: &mut self.sessions,
            outgoing_bindings: &mut self.outgoing_bindings,
            frames: &mut self.frames,
            live_freed: &mut self.live_freed,
            inflight: &mut self.inflight,
            work_reads: &mut self.work_reads,
            planned_reads: &mut self.planned_reads,
            timers: &mut self.timers,
            inputs: &mut self.inputs,
            terminal_inputs: &mut self.terminal_inputs,
            terminal_by_conn: &mut self.terminal_by_conn,
            events: &self.events,
            limits: &self.limits,
            close_notices: &mut close_notices,
            error: None,
        };
        #[cfg(feature = "model-trace")]
        lease_trace::apply_begin(&item.claim);
        #[cfg(test)]
        let outcome = if self.force_inline_need_capacity {
            ShardStepOutcome::NeedCapacity(mqttiumd_contract::capacity::CapacityNeed {
                resource: mqttiumd_contract::capacity::Resource::EffectSlots,
                amount: 1,
                wake: mqttiumd_contract::capacity::WakeCondition::EffectAccepted,
            })
        } else {
            self.owner.step_shard_inline_committed(
                &item.claim,
                item.topic.clone(),
                item.payload.clone(),
                item.expiry,
                item.properties.clone(),
                Some(&mut self.retained_output.sink(&mut sink)),
            )
        };
        #[cfg(not(test))]
        let outcome = self.owner.step_shard_inline_committed(
            &item.claim,
            item.topic.clone(),
            item.payload.clone(),
            item.expiry,
            item.properties.clone(),
            Some(&mut self.retained_output.sink(&mut sink)),
        );
        let sink_err = sink.error.take();
        #[cfg(feature = "model-trace")]
        lease_trace::apply_end(
            matches!(outcome, ShardStepOutcome::Applied { .. }),
            rows_before,
            self.lease_rows(&item.claim),
        );
        for notice in close_notices {
            self.notify_coord(notice);
        }
        if let Some(err) = sink_err {
            return Err(err);
        }
        match outcome {
            ShardStepOutcome::Applied { .. } => {
                self.progress = self.progress.wrapping_add(1);
                if self.owner.last_step_may_unblock_work()
                    && self.owner.has_ready_work(item.claim.target)
                {
                    self.queue_work_front(item.claim.target);
                }
                // The claim is a row now: the lease it held back may be
                // published, with its identifier.
                self.try_publish_lease(item.claim.target);
            }
            ShardStepOutcome::NeedCapacity(_) => {
                if self.stopping {
                    // Each queued claim is an outbound row committed
                    // with its publication: a stopping shard drops its
                    // copies, and the delivery is sent from the store on
                    // the next connection (ADR 0066).
                    self.progress = self.progress.wrapping_add(1);
                    return Ok(true);
                }
                self.waiting.insert(at, Waits::Claim(item));
                return Ok(false);
            }
            ShardStepOutcome::Exhausted(_) => return Err(Failure::plain("shard_exhausted")),
            ShardStepOutcome::Fatal(_) => return Err(Failure::plain("shard_core_fault")),
        }
        Ok(true)
    }

    /// Drops a delegated QoS 0 message the shard has no room to keep, as
    /// the core drops one its volatile queue cannot hold, with the same
    /// journal entry.
    fn shed_qos0(&self, batch: &DelegatedQos0Batch) -> Result<(), Failure> {
        let target = match batch.targets.as_slice() {
            [one] => Some(one.target),
            _ => None,
        };
        let receivers = u32::try_from(batch.targets.len()).unwrap_or(u32::MAX);
        let origin = Qos0Origin::Live(batch.message.origin);
        self.events
            .qos0_dropped(origin, target, receivers, Qos0DropReason::CapacityExceeded)
            .map_err(|_| Failure::plain("events_unavailable"))
    }

    /// Puts `batch` behind what the core has not taken yet. The messages there
    /// count what they will in its queue, and with it, within one limit. Beyond
    /// it what waits there at the slowest clients gives way, then the oldest of
    /// the line are lost: like the queue, it keeps the newest. The first of
    /// the line is for the queue to judge.
    fn wait_qos0(&mut self, batch: DelegatedQos0Batch) -> Result<(), Failure> {
        self.waiting.push(Waits::Message(batch));
        while self.waiting.messages > 1
            && !(self.owner.make_live_room(self.waiting.bytes))
                .map_err(|_| Failure::plain("shard_core_fault"))?
            && let Some(oldest) = self.waiting.remove_oldest_message()
        {
            self.shed_qos0(&oldest)?;
        }
        Ok(())
    }

    /// Gives the core the message at `at` of the line, as `apply_claim`.
    fn apply_message(&mut self, at: usize) -> Result<bool, Failure> {
        let Some(Waits::Message(batch)) = self.waiting.remove(at) else {
            return Err(Failure::plain("shard_core_fault"));
        };
        let mut close_notices = Vec::new();
        let mut sink = ShardSink {
            store: &mut self.store,
            sessions: &mut self.sessions,
            outgoing_bindings: &mut self.outgoing_bindings,
            frames: &mut self.frames,
            live_freed: &mut self.live_freed,
            inflight: &mut self.inflight,
            work_reads: &mut self.work_reads,
            planned_reads: &mut self.planned_reads,
            timers: &mut self.timers,
            inputs: &mut self.inputs,
            terminal_inputs: &mut self.terminal_inputs,
            terminal_by_conn: &mut self.terminal_by_conn,
            events: &self.events,
            limits: &self.limits,
            close_notices: &mut close_notices,
            error: None,
        };
        #[cfg(test)]
        let outcome = if self.force_qos0_need_capacity {
            ShardStepOutcome::NeedCapacity(mqttiumd_contract::capacity::CapacityNeed {
                resource: mqttiumd_contract::capacity::Resource::EffectSlots,
                amount: 1,
                wake: mqttiumd_contract::capacity::WakeCondition::EffectAccepted,
            })
        } else {
            self.owner
                .step_shard_qos0(&batch, Some(&mut self.retained_output.sink(&mut sink)))
        };
        #[cfg(not(test))]
        let outcome = self
            .owner
            .step_shard_qos0(&batch, Some(&mut self.retained_output.sink(&mut sink)));
        let sink_err = sink.error.take();
        for notice in close_notices {
            self.notify_coord(notice);
        }
        if let Some(err) = sink_err {
            return Err(err);
        }
        match outcome {
            ShardStepOutcome::Applied { .. } => {
                self.progress = self.progress.wrapping_add(1);
            }
            ShardStepOutcome::NeedCapacity(_) => {
                if self.stopping {
                    // A volatile QoS 0 message is never worth a stop
                    // deadline: it is shed with its journal entry, as the
                    // core sheds one its queue cannot hold (review R5).
                    self.shed_qos0(&batch)?;
                    self.progress = self.progress.wrapping_add(1);
                } else {
                    self.waiting.insert(at, Waits::Message(batch));
                    return Ok(false);
                }
            }
            ShardStepOutcome::Exhausted(_) => return Err(Failure::plain("shard_exhausted")),
            ShardStepOutcome::Fatal(_) => return Err(Failure::plain("shard_core_fault")),
        }
        Ok(true)
    }

    fn due_deadlines(&mut self, now: Instant) -> Result<(), Failure> {
        if self.timers.earliest().is_none_or(|next| now < next) {
            return Ok(());
        }
        let due: Vec<(DeadlineToken, Instant)> = self
            .timers
            .iter()
            .take_while(|(_, at)| *at <= now)
            .collect();
        for (token, at) in due {
            let logical = LogicalTime::new(
                crate::mono::since(self.started)
                    .as_millis()
                    .try_into()
                    .map_err(|_| Failure::plain("clock_exhausted"))?,
            );
            let input = Input::Deadline {
                token,
                now: logical,
            };
            if self.owner.collection_deadline_is_live(token) {
                self.control_inputs.push_back(input);
            } else {
                self.inputs.push_back(input);
            }
            self.timers.remove(token, at);
        }
        Ok(())
    }

    fn drain_inputs(&mut self) -> Result<(), Failure> {
        self.owner.live_freed(self.live_freed);
        self.offer_first_reader();
        if !(self.inputs.is_empty()
            && self.store_inputs.is_empty()
            && self.ack_inputs.is_empty()
            && self.control_inputs.is_empty()
            && self.terminal_inputs.is_empty())
        {
            let needs_clock = self.message_clock_needed
                || self.message_last_time.is_none()
                || self.owner.has_expiring_messages()
                || crate::mono::since(self.last_message_clock_sync) >= IDLE_TICK;
            if needs_clock {
                let now = self.message_now()?;
                self.message_clock_needed = false;
                self.last_message_clock_sync = crate::mono::now();
                if !matches!(
                    self.owner.step(
                        Input::MessageClock { now },
                        TurnGrant {
                            work_limit: self.limits.turn_work,
                        }
                    ),
                    StepOutcome::Applied { .. }
                ) {
                    return Err(Failure::plain("shard_message_clock_not_applied"));
                }
                // An eviction names the sessions it left work to.
                self.queue_reported_ready(None);
            }
        }

        let mut step_budget = (self.inputs.len()
            + self.store_inputs.len()
            + self.ack_inputs.len()
            + self.control_inputs.len()
            + self.terminal_inputs.len())
        .min(self.limits.drain_steps);
        let mut steps_taken = 0usize;
        let mut control_blocked = false;
        let mut terminal_blocked = false;
        let mut store_blocked = false;
        let mut ack_blocked = false;
        let mut inputs_blocked = false;

        while steps_taken < step_budget {
            let mut ack_credit = None;
            let Some(input) = (!control_blocked)
                .then(|| self.control_inputs.pop_front())
                .flatten()
                .or_else(|| {
                    (!terminal_blocked)
                        .then(|| {
                            pop_terminal_front(
                                &mut self.terminal_inputs,
                                &mut self.terminal_by_conn,
                            )
                        })
                        .flatten()
                })
                .or_else(|| {
                    (!store_blocked)
                        .then(|| self.store_inputs.pop_front())
                        .flatten()
                })
                .or_else(|| {
                    (!ack_blocked)
                        .then(|| self.ack_inputs.pop_front())
                        .flatten()
                        .map(|(input, credit)| {
                            ack_credit = Some(credit);
                            input
                        })
                })
                .or_else(|| {
                    if inputs_blocked {
                        return None;
                    }
                    let popped = self.inputs.pop_front()?;
                    #[cfg(test)]
                    let keep_flag =
                        crate::runtime::KEEP_WORK_FLAG_AFTER_POP.with(std::cell::Cell::get);
                    #[cfg(not(test))]
                    let keep_flag = false;
                    if let Input::WorkAvailable { session } = &popped
                        && !keep_flag
                    {
                        self.queued_work_sessions.remove(session);
                    }
                    Some(popped)
                })
            else {
                break;
            };
            steps_taken += 1;
            // A page applied gives its credit to the read it may submit.
            let is_page = matches!(input, Input::WorkPage { .. });
            if let Input::WorkPage {
                effect,
                session,
                items,
                left_out,
                ..
            } = &input
            {
                self.pages_held -= 1;
                let again = items.is_empty() && *left_out > 0;
                self.read_line.end(*session, *effect, again);
                self.owner.page_gone(*effect);
            }

            let ready_hint = match &input {
                Input::StoreResult {
                    reply:
                        StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished { target, .. }
                            | CommitFacts::DeliveryClaimed { target, .. }
                            | CommitFacts::DeliveryConsumed { target, .. }
                            | CommitFacts::DeliveryPubrelReady { target, .. }
                            | CommitFacts::DeliveryExpired { target, .. },
                        )),
                    ..
                } => Some(*target),
                Input::ObservedPuback { connection, .. }
                | Input::ObservedQos2Ack { connection, .. }
                | Input::FrameResult { connection, .. }
                | Input::Qos0EmitRefused { connection, .. }
                | Input::LiveRefused { connection, .. }
                | Input::OutputGone { connection, .. } => Some(connection.session),
                Input::WorkAvailable { session } | Input::WorkPage { session, .. } => {
                    Some(*session)
                }
                _ => None,
            };
            // The maintenance of the receipts gives back room at most.
            if !matches!(
                input,
                Input::MaintainReceipts | Input::ReceiptsCollected { .. }
            ) {
                self.note_detach_of(ready_hint);
            }
            let prune_key = match &input {
                Input::ObservedPuback {
                    connection,
                    packet_id,
                    ..
                }
                | Input::ObservedQos2Ack {
                    connection,
                    packet_id,
                    ..
                } => Some((*connection, *packet_id)),
                Input::StoreResult {
                    reply:
                        StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished {
                                target, packet_id, ..
                            }
                            | CommitFacts::DeliveryPubrelReady {
                                target, packet_id, ..
                            }
                            | CommitFacts::DeliveryExpired {
                                target, packet_id, ..
                            },
                        )),
                    ..
                } => self.owner.connection_of(*target).map(|generation| {
                    (
                        ConnectionKey {
                            session: *target,
                            generation,
                        },
                        *packet_id,
                    )
                }),
                _ => None,
            };
            let is_store_or_receipt = matches!(
                input,
                Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
            );
            let is_receipt_collected = matches!(input, Input::ReceiptsCollected { .. });
            let receipt_more = matches!(
                input,
                Input::ReceiptsCollected {
                    reply: mqttiumd_contract::receipts::ReceiptCollectionReply::Applied {
                        more: true,
                        ..
                    },
                    ..
                }
            );
            let inputs_before = self.inputs.len();
            // A read of stored work is admitted before its step: it takes
            // a credit then, or the owner hands the input back whole.
            let reader = match &input {
                Input::WorkAvailable { session } => Some(*session),
                _ => None,
            };
            let admitted = reader.is_some_and(|session| self.page_read_admitted(session));
            // Only such a step takes a stored message for its connection. One
            // stored because the client no longer reads is found by a step
            // that sees it here: the coordinator said so before it gave the
            // message to the store.
            if let Some(held) = reader.and_then(|session| self.sessions.get(&session))
                && held.outgoing.is_leaving()
            {
                self.owner.connection_leaves(held.generation);
            }

            let mut close_notices = Vec::new();
            let mut sink = ShardSink {
                store: &mut self.store,
                sessions: &mut self.sessions,
                outgoing_bindings: &mut self.outgoing_bindings,
                frames: &mut self.frames,
                live_freed: &mut self.live_freed,
                inflight: &mut self.inflight,
                work_reads: &mut self.work_reads,
                planned_reads: &mut self.planned_reads,
                timers: &mut self.timers,
                inputs: &mut self.inputs,
                terminal_inputs: &mut self.terminal_inputs,
                terminal_by_conn: &mut self.terminal_by_conn,
                events: &self.events,
                limits: &self.limits,
                close_notices: &mut close_notices,
                error: None,
            };
            #[cfg(feature = "model-trace")]
            let traced = DetachStep::of(&input);
            // A frame dispatched at once still goes behind a replay that
            // waits for its connection.
            // The removal of a message-expiry sweep is bounded by its batch,
            // not by a turn: refused for want of work, it would block the
            // store lane for ever.
            let work_limit = if matches!(input, Input::MessagesExpired { .. }) {
                WorkUnits::new(u64::MAX)
            } else {
                self.limits.turn_work
            };
            let (outcome, _accepted) = self.owner.step_and_dispatch(
                input,
                TurnGrant { work_limit },
                &mut self.retained_output.sink(&mut sink),
            );
            let sink_err = sink.error.take();
            // Read at once: a later step replaces the owner's hints.
            let page_refused = reader.is_some() && self.owner.last_step_page_refused();
            if let Some(session) = reader.filter(|_| admitted) {
                if let Some(read) = self.owner.last_page_read() {
                    self.read_line
                        .begin(session, self.owner.connection_of(session), read);
                    self.owner.set_page_reads_wait(false);
                } else {
                    self.planned_reads -= 1;
                }
            }
            for notice in close_notices {
                self.notify_coord(notice);
            }
            if let Some(err) = sink_err {
                return Err(err);
            }

            match outcome {
                StepOutcome::Applied { .. } => {
                    // The ACK's credit is given back here, as at the end
                    // of this step, before the step is recorded.
                    #[cfg(feature = "model-trace")]
                    {
                        drop(ack_credit.take());
                        if let Some(step) = traced {
                            self.trace_step(step);
                        }
                    }
                    self.progress = self.progress.wrapping_add(1);
                    if is_receipt_collected {
                        self.receipt_pressure_blocked = false;
                        ack_blocked = false;
                        inputs_blocked = false;
                        if receipt_more || self.owner.collection_due() {
                            self.maintenance_needed = true;
                        }
                    }
                    if is_store_or_receipt {
                        self.timers_dirty = true;
                        ack_blocked = false;
                        inputs_blocked = false;
                        if self.owner.collection_ready() {
                            self.maintenance_needed = true;
                        }
                    }
                    #[cfg(feature = "model-trace")]
                    let _ = lease_trace::take_released();
                    if let Some((finished_session, Some(finished_pi))) =
                        self.owner.last_finished_delivery()
                        && let Some(sess) = self.sessions.get(&finished_session)
                        && sess.lease_published
                    {
                        sess.lease.release_pi(finished_pi);
                    }
                    #[cfg(feature = "model-trace")]
                    if let Some((finished_session, Some(finished_pi))) =
                        self.owner.last_finished_delivery()
                    {
                        let published = self
                            .sessions
                            .get(&finished_session)
                            .is_some_and(|sess| sess.lease_published);
                        let (cleared, had, decremented) =
                            lease_trace::take_released().unwrap_or((0, false, false));
                        lease_trace::shard_emit(Some(finished_session), |_| {
                            lease_trace::shard(
                                "Ack",
                                json!({
                                    "pid": finished_pi.get(),
                                    "published": published,
                                    "cleared": cleared,
                                    "had": had,
                                    "decremented": decremented,
                                }),
                            )
                        });
                    }
                    if let Some((conn, pi)) = prune_key
                        && let Some(&target) = self.outgoing_bindings.get(&(conn, pi))
                        && !self.owner.outgoing_binding_is_live(conn, pi, target)
                    {
                        self.outgoing_bindings.remove(&(conn, pi));
                    }
                    #[cfg(test)]
                    self.check_outgoing_bindings();
                    // A step its input does not name, a fenced claim
                    // waiting again at its deadline, names its session.
                    let primary = ready_hint.or_else(|| self.owner.last_inline_ready_target());
                    if let Some(session) = primary {
                        if self.owner.last_step_may_unblock_work()
                            && self.owner.has_ready_work(session)
                        {
                            self.queue_work_front(session);
                        }
                        // Every other session the step names, not the
                        // first only: one step can free several windows.
                        self.queue_reported_ready(Some(session));
                        self.give_replay_room(session);
                        self.try_publish_lease(session);
                    }
                    if !self.read_line.is_empty() {
                        if let Some(session) = reader {
                            self.reader_stepped(session);
                        }
                        self.offer_first_reader();
                    }
                    if self.inputs.len() > inputs_before {
                        step_budget = step_budget
                            .saturating_add(self.inputs.len() - inputs_before)
                            .min(self.limits.drain_steps);
                    }
                }
                StepOutcome::NeedCapacity { input, need, .. } => {
                    if is_page {
                        self.pages_held += 1;
                    }
                    if need.resource == mqttiumd_contract::capacity::Resource::ReceiptSlots {
                        self.receipt_pressure_blocked = true;
                        self.maintenance_needed = true;
                        self.schedule_maintenance();
                        control_blocked = false;
                    }
                    match input {
                        Input::MaintainReceipts | Input::ReceiptsCollected { .. } => {
                            self.control_inputs.push_front(input);
                            control_blocked = true;
                        }
                        Input::FrameResult { .. }
                        | Input::Qos0EmitRefused { .. }
                        | Input::LiveRefused { .. }
                        | Input::OutputGone { .. } => {
                            push_terminal_front(
                                &mut self.terminal_inputs,
                                &mut self.terminal_by_conn,
                                input,
                            );
                            terminal_blocked = true;
                        }
                        Input::StoreResult { .. }
                        | Input::WorkPage { .. }
                        | Input::MessagesExpired { .. } => {
                            self.store_inputs.push_front(input);
                            store_blocked = true;
                        }
                        Input::ObservedPuback { .. } | Input::ObservedQos2Ack { .. } => {
                            self.ack_inputs.push_front((
                                input,
                                ack_credit.take().expect("ACK input has credit"),
                            ));
                            ack_blocked = true;
                        }
                        // The read it selected must wait: the other inputs go
                        // on.
                        Input::WorkAvailable { session } if page_refused => {
                            let bytes = (need.resource
                                == mqttiumd_contract::capacity::Resource::PayloadBytes)
                                .then_some(need.amount);
                            self.await_page_read(session, bytes);
                        }
                        other => {
                            if let Input::WorkAvailable { session } = &other {
                                self.queued_work_sessions.insert(*session);
                            }
                            self.inputs.push_front(other);
                            inputs_blocked = true;
                        }
                    }
                }
                StepOutcome::Exhausted { .. } => return Err(Failure::plain("shard_exhausted")),
                StepOutcome::Fatal(_) => return Err(Failure::plain("shard_core_fault")),
            }
        }

        let dirty = std::mem::take(&mut self.timers_dirty);
        if dirty && !self.timers.is_empty() || self.timers.crowded(self.limits.timers, dirty) {
            let owner = &self.owner;
            self.timers
                .drop_ended(self.limits.timers, |token| owner.deadline_is_live(token));
        }
        Ok(())
    }

    fn dispatch(&mut self) -> Result<(), Failure> {
        if self.owner.outbox_is_empty() && self.retained_output.is_empty() {
            return Ok(());
        }
        let mut close_notices = Vec::new();
        let mut sink = ShardSink {
            store: &mut self.store,
            sessions: &mut self.sessions,
            outgoing_bindings: &mut self.outgoing_bindings,
            frames: &mut self.frames,
            live_freed: &mut self.live_freed,
            inflight: &mut self.inflight,
            work_reads: &mut self.work_reads,
            planned_reads: &mut self.planned_reads,
            timers: &mut self.timers,
            inputs: &mut self.inputs,
            terminal_inputs: &mut self.terminal_inputs,
            terminal_by_conn: &mut self.terminal_by_conn,
            events: &self.events,
            limits: &self.limits,
            close_notices: &mut close_notices,
            error: None,
        };
        let retried = self.retained_output.retry(&mut sink);
        let report = self
            .owner
            .dispatch(&mut self.retained_output.sink(&mut sink));
        let sink_err = sink.error.take();
        for notice in close_notices {
            self.notify_coord(notice);
        }
        if report.accepted + retried > 0 {
            self.progress = self
                .progress
                .wrapping_add((report.accepted + retried) as u64);
        }
        if let Some(err) = sink_err {
            return Err(err);
        }
        Ok(())
    }

    fn schedule_maintenance(&mut self) {
        if !self.maintenance_needed {
            return;
        }
        let urgent = self.receipt_pressure_blocked
            || crate::mono::since(self.last_maintenance_flush) >= IDLE_TICK
            || self.owner.collection_due();
        if !urgent {
            return;
        }
        if self.control_inputs.len() < crate::writer::CONTROL_QUEUE
            && !self
                .control_inputs
                .iter()
                .any(|i| matches!(i, Input::MaintainReceipts))
        {
            self.control_inputs.push_back(Input::MaintainReceipts);
            self.maintenance_needed = false;
            self.last_maintenance_flush = crate::mono::now();
        }
    }
}

#[inline]
fn terminal_conn(input: &Input) -> Option<ConnectionKey> {
    match input {
        Input::FrameResult { connection, .. }
        | Input::Qos0EmitRefused { connection, .. }
        | Input::LiveRefused { connection, .. }
        | Input::OutputGone { connection, .. } => Some(*connection),
        _ => None,
    }
}

#[inline]
fn push_terminal_back(
    queue: &mut VecDeque<Input>,
    by_conn: &mut SegmentedMap<ConnectionKey, usize>,
    input: Input,
) {
    if let Some(conn) = terminal_conn(&input) {
        let next = by_conn.get(&conn).copied().unwrap_or(0) + 1;
        by_conn.insert(conn, next);
    }
    queue.push_back(input);
}

#[inline]
fn push_terminal_front(
    queue: &mut VecDeque<Input>,
    by_conn: &mut SegmentedMap<ConnectionKey, usize>,
    input: Input,
) {
    if let Some(conn) = terminal_conn(&input) {
        let next = by_conn.get(&conn).copied().unwrap_or(0) + 1;
        by_conn.insert(conn, next);
    }
    queue.push_front(input);
}

#[inline]
fn pop_terminal_front(
    queue: &mut VecDeque<Input>,
    by_conn: &mut SegmentedMap<ConnectionKey, usize>,
) -> Option<Input> {
    let input = queue.pop_front()?;
    if let Some(conn) = terminal_conn(&input)
        && let Some(count) = by_conn.get_mut(&conn)
    {
        if *count <= 1 {
            by_conn.remove(&conn);
        } else {
            *count -= 1;
        }
    }
    Some(input)
}

#[inline]
fn shard_effect_text(id: EffectId) -> String {
    format!(
        "{}/{}/{}",
        id.epoch.get(),
        id.owner.get(),
        id.sequence.get()
    )
}

#[inline]
fn shard_delivery_text(delivery: mqttiumd_contract::ids::DeliveryId) -> String {
    format!(
        "{}/{}/{}/{}/{}",
        delivery.publication.incarnation().get(),
        delivery.publication.epoch().get(),
        delivery.publication.owner().get(),
        delivery.publication.sequence().get(),
        delivery.index
    )
}

#[inline]
fn shard_frame_info(frame: OutboundFrame) -> (&'static str, u16) {
    match frame {
        OutboundFrame::Connack { .. } => ("CONNACK", 0),
        OutboundFrame::Puback { packet_id, .. } => ("PUBACK", packet_id.get()),
        OutboundFrame::Pubrec { packet_id, .. } => ("PUBREC", packet_id.get()),
        OutboundFrame::Pubrel { packet_id } => ("PUBREL", packet_id.get()),
        OutboundFrame::Pubcomp { packet_id, .. } => ("PUBCOMP", packet_id.get()),
        OutboundFrame::Suback { packet_id, .. } => ("SUBACK", packet_id.get()),
        OutboundFrame::Unsuback { packet_id, .. } => ("UNSUBACK", packet_id.get()),
        OutboundFrame::Pingresp => ("PINGRESP", 0),
    }
}

/// The live message of an emission that is not made.
fn live_frame(effect: OwnedEffect) -> Option<LiveFrame> {
    match effect.into_parts().1 {
        Effect::EmitQos0 {
            frame: Qos0Frame::Live(live),
            ..
        } => Some(live),
        _ => None,
    }
}

struct ShardSink<'a> {
    store: &'a mut ShardStoreHandle,
    sessions: &'a mut SegmentedMap<SessionId, ShardSession>,
    outgoing_bindings: &'a mut SegmentedMap<(ConnectionKey, OutboundPacketId), PubackTarget>,
    frames: &'a mut ScopedFlatMap<EffectId, ShardPendingFrame>,
    live_freed: &'a mut Freed,
    inflight: &'a mut ScopedFlatMap<EffectId, OperationId>,
    work_reads: &'a mut ScopedFlatMap<EffectId, SessionId>,
    planned_reads: &'a mut usize,
    timers: &'a mut Timers,
    inputs: &'a mut VecDeque<Input>,
    terminal_inputs: &'a mut VecDeque<Input>,
    terminal_by_conn: &'a mut SegmentedMap<ConnectionKey, usize>,
    events: &'a Events,
    limits: &'a Limits,
    close_notices: &'a mut Vec<ShardToCoord>,
    error: Option<Failure>,
}

impl ShardSink<'_> {
    #[inline]
    fn push_terminal(&mut self, input: Input) {
        push_terminal_back(self.terminal_inputs, self.terminal_by_conn, input);
    }

    fn emit_frame_failed(
        &mut self,
        generation: ConnectionGeneration,
        id: EffectId,
        packet_kind: &'static str,
    ) {
        if self
            .events
            .emit_with("frame_failed", || {
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "effect": shard_effect_text(id),
                        "packet_kind": packet_kind,
                        "code": "unusable_generation",
                    },
                })
            })
            .is_err()
        {
            self.error = Some(Failure::plain("events_unavailable"));
        }
    }

    fn emit_effect_retained(
        &mut self,
        generation: ConnectionGeneration,
        id: EffectId,
        packet_kind: &'static str,
    ) {
        if self
            .events
            .emit_with("effect_retained", || {
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "code": "output_queue_full",
                        "effect": shard_effect_text(id),
                        "packet_kind": packet_kind,
                    },
                })
            })
            .is_err()
        {
            self.error = Some(Failure::plain("events_unavailable"));
        }
    }
}

impl EffectSink for ShardSink<'_> {
    fn offer<'o>(
        &mut self,
        offer: mqttiumd_contract::effects::EffectOffer<'o>,
    ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: mqttiumd_contract::effects::OwnedEffect| -> mqttiumd_contract::effects::SubmitResult {
        let id = effect.id();
        let refused = |effect, reason| SubmitResult::NotSubmitted { effect, reason };
        if self.error.is_some() {
            return refused(effect, SubmitBlock::Closed);
        }
        if matches!(
            effect.effect(),
            Effect::EmitPublish { .. }
                | Effect::EmitFrame { .. }
                | Effect::EmitQos0 { .. }
                | Effect::AwaitOutput { .. }
        ) && (self.frames.len() >= self.limits.frames
            || self
                .terminal_inputs
                .len()
                .saturating_add(self.frames.len() + 1)
                > self.limits.terminal_inputs)
        {
            return refused(effect, SubmitBlock::QueueFull);
        }
        match effect.effect() {
            Effect::Persist { command } => {
                if self.inflight.len() >= self.limits.in_flight {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                let op = command.recipe.operation();
                match self.store.sender.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        self.inflight.insert(id, op);
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(effect))) => {
                        refused(effect, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                        self.error = Some(Failure::plain("shard_writer_disconnected"));
                        refused(effect, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            Effect::ResolveAndFence { operation } => {
                if self.inflight.len() >= self.limits.in_flight {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                let op = *operation;
                match self.store.sender.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        self.inflight.insert(id, op);
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(effect))) => {
                        refused(effect, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                        self.error = Some(Failure::plain("shard_writer_disconnected"));
                        refused(effect, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            Effect::LoadWork { session, .. } => {
                // The read holds the credit its step took
                // (`DeliveryShardWorker::page_read_admitted`): no credit
                // refuses it here, ahead of the effects behind it.
                let session = *session;
                match self.store.sender.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        // Under a published lease it discovers nothing: no
                        // scan of the model.
                        #[cfg(feature = "model-trace")]
                        if self
                            .sessions
                            .get(&session)
                            .is_some_and(|sess| !sess.lease_published)
                        {
                            lease_trace::shard_emit(Some(session), |_| {
                                lease_trace::shard("Scan", json!({}))
                            });
                        }
                        self.work_reads.insert(id, session);
                        debug_assert!(*self.planned_reads > 0, "a read emitted without its credit");
                        *self.planned_reads = self.planned_reads.saturating_sub(1);
                        if let Some(sess) = self.sessions.get_mut(&session) {
                            sess.in_flight_load = Some((id, sess.seen_dirty_seq));
                        }
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(effect))) => {
                        refused(effect, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                        self.error = Some(Failure::plain("shard_writer_disconnected"));
                        refused(effect, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            Effect::CollectReceipts { collection } => {
                let collection = *collection;
                match self.store.control_sender.try_send(ControlRequest::Collect {
                    effect: id,
                    collection,
                    // The shard reads every answer of its lane as it comes.
                    permit: crate::writer::ReplyPermit::none(),
                }) {
                    Ok(()) => {
                        let _ = effect.into_parts();
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(_)) => refused(effect, SubmitBlock::QueueFull),
                    Err(TrySendError::Disconnected(_)) => {
                        self.error = Some(Failure::plain("shard_writer_control_disconnected"));
                        refused(effect, SubmitBlock::Closed)
                    }
                }
            }
            Effect::ArmDeadline { token, after } => {
                if self.timers.len() >= self.limits.timers {
                    return refused(effect, SubmitBlock::QueueFull);
                }
                let Some(due) = crate::mono::now().checked_add(Duration::from_millis(after.get()))
                else {
                    self.error = Some(Failure::plain("timer_overflow"));
                    return refused(effect, SubmitBlock::Closed);
                };
                self.timers.insert(*token, due);
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::Continue { continuation } => {
                self.inputs.push_front(Input::Continue {
                    continuation: *continuation,
                    budget: self.limits.turn_work,
                });
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::EmitPublish {
                expiry,
                properties,
                report,
                connection,
                delivery,
                cause,
                qos,
                packet_id,
                claim,
                topic,
                payload,
                dup,
                retain,
            } => {
                let (connection, delivery, packet_id, claim, dup, retain) =
                    (*connection, *delivery, *packet_id, *claim, *dup, *retain);
                let Some(sess) = self.sessions.get_mut(&connection.session).filter(|s| {
                    s.generation == connection.generation
                        && !s.outgoing.is_cancelled()
                        && !s.outgoing.is_closing()
                }) else {
                    let _ = effect.into_parts();
                    self.emit_frame_failed(connection.generation, id, "PUBLISH");
                    self.push_terminal(Input::FrameResult {
                        effect: id,
                        connection,
                        progress: FrameProgress::Failed,
                    });
                    return SubmitResult::Accepted;
                };
                let version = sess.version;
                let retain = retain
                    && (version == Version::V5
                        || sess.bridge
                        || *cause == DeliveryCause::RetainedReplay
                        || codec::legacy_live_retain_kept());
                let expiry_val = expiry.as_deref().copied();
                let encoded = match codec::encode_delivery_segments(
                    version,
                    (packet_id, *qos),
                    topic,
                    payload,
                    dup,
                    retain,
                    expiry_val.map(|v| v.interval),
                    properties.as_deref(),
                ) {
                    Ok(encoded) if encoded.total_len <= sess.max_packet as usize => encoded,
                    _ => {
                        sess.outgoing.mark_closing();
                        self.close_notices.push(ShardToCoord::CloseConnection {
                            generation: connection.generation,
                            code: "outgoing_packet_limit",
                            disconnect_reason: None,
                            transport_ended: false,
                        });
                        return refused(effect, SubmitBlock::Closed);
                    }
                };
                let write_expiry = expiry_val.map(|expiry| {
                    Box::new(WriteExpiry {
                        expiry,
                        value_offset: encoded.expiry_value_offset,
                        started: dup,
                    })
                });
                let binding_key = (connection, packet_id);
                let binding = PubackTarget {
                    delivery,
                    claim,
                    frame: id,
                };
                if self.outgoing_bindings.contains_key(&binding_key) {
                    self.error = Some(Failure::plain("shard_outgoing_binding_conflict"));
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                if self.outgoing_bindings.len() >= self.limits.outgoing_bindings {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                self.outgoing_bindings.insert(binding_key, binding);
                let track_written = *report
                    || write_expiry.is_some()
                    || sess.blocked_output == Some(id)
                    || self.events.records("frame_written");
                let (lent, Taken { payload, .. }) = match Lent::take(effect) {
                    Ok(taken) => taken,
                    Err(_) => unreachable!("matched Effect::EmitPublish"),
                };
                match sess.outgoing.try_send_outgoing(Write {
                    expiry: write_expiry,
                    correlation: track_written.then_some((id, connection)),
                    bytes: encoded.header,
                    payload,
                    report: if track_written {
                        WriteReport::Complete
                    } else {
                        WriteReport::None
                    },
                    live: None,
                }) {
                    Ok(()) => {
                        #[cfg(feature = "model-trace")]
                        {
                            lease_trace::apply_flush();
                            lease_trace::shard_emit(Some(connection.session), |_| {
                                lease_trace::shard("Emit", json!({ "pid": packet_id.get() }))
                            });
                        }
                        let was_retained = sess.blocked_output == Some(id);
                        if was_retained {
                            sess.blocked_output = None;
                        }
                        if track_written {
                            self.frames.insert(
                                id,
                                ShardPendingFrame {
                                    connection,
                                    kind: FrameKind::Publish,
                                    packet_kind: "PUBLISH",
                                    packet_id: packet_id.get(),
                                    was_retained,
                                    before: sess.last_frame.follow(id),
                                    live: None,
                                },
                            );
                        }
                        drop(lent);
                        if self
                            .events
                            .emit_with("frame_queued", || {
                                json!({
                                    "connection": connection.generation.get().to_string(),
                                    "details": {
                                        "packet_kind": "PUBLISH",
                                        "effect": shard_effect_text(id),
                                        "delivery": shard_delivery_text(delivery),
                                        "target": connection.session.get().to_string(),
                                        "packet_id": packet_id.get(),
                                        "claim": format!(
                                            "{}/{}/{}/{}",
                                            claim.incarnation().get(),
                                            claim.epoch().get(),
                                            claim.owner().get(),
                                            claim.sequence().get()
                                        ),
                                        "dup": dup,
                                        "retain": retain,
                                    },
                                })
                            })
                            .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(frame)) => {
                        self.outgoing_bindings.remove(&binding_key);
                        if sess.blocked_output.replace(id) != Some(id) {
                            self.emit_effect_retained(connection.generation, id, "PUBLISH");
                        }
                        refused(lent.restore(frame.into()), SubmitBlock::TransportBackpressure)
                    }
                    Err(TrySendError::Disconnected(frame)) => {
                        self.outgoing_bindings.remove(&binding_key);
                        sess.outgoing.mark_closing();
                        self.close_notices.push(ShardToCoord::CloseConnection {
                            generation: connection.generation,
                            code: "outgoing_queue_full",
                            disconnect_reason: None,
                            transport_ended: true,
                        });
                        refused(lent.restore(frame.into()), SubmitBlock::Closed)
                    }
                }
            }
            Effect::EmitFrame {
                connection,
                frame,
                pubrel,
                ..
            } => {
                let (connection, frame) = (*connection, *frame);
                let (packet_kind, packet_id_val) = shard_frame_info(frame);
                let binding = match (*pubrel, frame) {
                    (Some((delivery, claim)), OutboundFrame::Pubrel { packet_id }) => Some((
                        (connection, packet_id),
                        PubackTarget {
                            delivery,
                            claim,
                            frame: id,
                        },
                    )),
                    _ => None,
                };
                let Some(sess) = self.sessions.get_mut(&connection.session).filter(|s| {
                    s.generation == connection.generation
                        && !s.outgoing.is_cancelled()
                        && !s.outgoing.is_closing()
                }) else {
                    let _ = effect.into_parts();
                    self.emit_frame_failed(connection.generation, id, packet_kind);
                    self.push_terminal(Input::FrameResult {
                        effect: id,
                        connection,
                        progress: FrameProgress::Failed,
                    });
                    return SubmitResult::Accepted;
                };
                // As the coordinator's sink: a PUBREL binds its identifier to
                // the delivery once its generation is found usable (a stale
                // one fails above, without waiting for a binding); one
                // already bound is a fault, and the table is bounded.
                if let Some((key, _)) = binding {
                    if self.outgoing_bindings.len() >= self.limits.outgoing_bindings {
                        return refused(effect, SubmitBlock::InFlightLimit);
                    }
                    if self.outgoing_bindings.contains_key(&key) {
                        self.error = Some(Failure::plain("shard_pubrel_binding_conflict"));
                        return refused(effect, SubmitBlock::InFlightLimit);
                    }
                }
                let Ok(bytes) = codec::encode_frame_bytes(sess.version, frame) else {
                    // The failure is terminal for this frame only: the
                    // connection is closed, and its detach unbinds it.
                    sess.outgoing.mark_closing();
                    self.close_notices.push(ShardToCoord::CloseConnection {
                        generation: connection.generation,
                        code: "outgoing_encode_failed",
                        disconnect_reason: None,
                        transport_ended: false,
                    });
                    let _ = effect.into_parts();
                    self.emit_frame_failed(connection.generation, id, packet_kind);
                    self.push_terminal(Input::FrameResult {
                        effect: id,
                        connection,
                        progress: FrameProgress::Failed,
                    });
                    return SubmitResult::Accepted;
                };
                if bytes.len() > sess.max_packet as usize {
                    sess.outgoing.mark_closing();
                    self.close_notices.push(ShardToCoord::CloseConnection {
                        generation: connection.generation,
                        code: "outgoing_packet_limit",
                        disconnect_reason: None,
                        transport_ended: false,
                    });
                    return refused(effect, SubmitBlock::Closed);
                }
                if let Some((key, target)) = binding {
                    self.outgoing_bindings.insert(key, target);
                }
                match sess.outgoing.try_send_outgoing(Write {
                    expiry: None,
                    correlation: Some((id, connection)),
                    bytes,
                    payload: None,
                    report: WriteReport::Complete,
                    live: None,
                }) {
                    Ok(()) => {
                        let was_retained = sess.blocked_output == Some(id);
                        if was_retained {
                            sess.blocked_output = None;
                        }
                        self.frames.insert(
                            id,
                            ShardPendingFrame {
                                connection,
                                kind: if matches!(frame, OutboundFrame::Pingresp) {
                                    FrameKind::Pingresp
                                } else {
                                    FrameKind::Pubrel
                                },
                                packet_kind,
                                packet_id: packet_id_val,
                                was_retained,
                                before: sess.last_frame.follow(id),
                                live: None,
                            },
                        );
                        let _ = effect.into_parts();
                        if !matches!(frame, OutboundFrame::Pingresp)
                            && self
                                .events
                                .emit_with("frame_queued", || {
                                    json!({
                                        "connection": connection.generation.get().to_string(),
                                        "details": {
                                            "packet_kind": packet_kind,
                                            "effect": shard_effect_text(id),
                                            "packet_id": packet_id_val,
                                        },
                                    })
                                })
                                .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(_)) => {
                        if let Some((key, _)) = binding {
                            self.outgoing_bindings.remove(&key);
                        }
                        if sess.blocked_output.replace(id) != Some(id) {
                            self.emit_effect_retained(connection.generation, id, packet_kind);
                        }
                        refused(effect, SubmitBlock::TransportBackpressure)
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        if let Some((key, _)) = binding {
                            self.outgoing_bindings.remove(&key);
                        }
                        sess.outgoing.mark_closing();
                        self.close_notices.push(ShardToCoord::CloseConnection {
                            generation: connection.generation,
                            code: "outgoing_queue_full",
                            disconnect_reason: None,
                            transport_ended: true,
                        });
                        refused(effect, SubmitBlock::Closed)
                    }
                }
            }
            Effect::EmitQos0 {
                expiry,
                properties,
                connection,
                frame,
                cause,
                retain,
                topic,
                payload,
            } => {
                let (connection, origin) = (*connection, frame.origin());
                // What a live message that is not written held.
                let mut lost = None;
                let result = if let Some(sess) =
                    self.sessions.get_mut(&connection.session).filter(|s| {
                        s.generation == connection.generation
                            && !s.outgoing.is_cancelled()
                            && !s.outgoing.is_closing()
                    }) {
                    // A previously closed transport can still own pending
                    // write receipts. Retain the effect while that shared
                    // budget drains; only socket pressure is a QoS 0 drop.
                    if !sess.outgoing.has_write_receipt_credit() {
                        return refused(effect, SubmitBlock::QueueFull);
                    }
                    let version = sess.version;
                    let expiry_val = expiry.as_deref().copied();
                    let cause = *cause;
                    match codec::encode_qos0_segments(
                        version,
                        topic,
                        payload,
                        *retain
                            && (version == Version::V5
                                || sess.bridge
                                || cause == DeliveryCause::RetainedReplay
                                || origin.is_present_value()
                                || codec::legacy_live_retain_kept()),
                        expiry_val.map(|v| v.interval),
                        properties.as_deref(),
                    ) {
                        Ok(encoded) if encoded.total_len <= sess.max_packet as usize => {
                            let write_expiry = expiry_val.map(|expiry| {
                                Box::new(WriteExpiry {
                                    expiry,
                                    value_offset: encoded.expiry_value_offset,
                                    started: false,
                                })
                            });
                            let (lent, Taken { payload, live }) = match Lent::take(effect) {
                                Ok(taken) => taken,
                                Err(_) => unreachable!("matched Effect::EmitQos0"),
                            };
                            let write = Write {
                                expiry: write_expiry,
                                correlation: Some((id, connection)),
                                bytes: encoded.header,
                                payload,
                                report: WriteReport::Complete,
                                live: None,
                            };
                            let sent = if cause == DeliveryCause::RetainedReplay {
                                sess.outgoing.try_send_outgoing(write)
                            } else {
                                sess.outgoing.try_send_live(write)
                            };
                            match sent {
                                Ok(()) => Ok((sess.last_frame.follow(id), live)),
                                Err(TrySendError::Full(frame))
                                    if cause == DeliveryCause::RetainedReplay =>
                                {
                                    let payload = frame.payload;
                                    return refused(
                                        lent.restore(Taken { payload, live }),
                                        SubmitBlock::TransportBackpressure,
                                    );
                                }
                                Err(refused) => {
                                    lost = live;
                                    Err(match refused {
                                        TrySendError::Full(_) => Qos0DropReason::OutputSaturated,
                                        TrySendError::Disconnected(_) => {
                                            Qos0DropReason::ConnectionClosed
                                        }
                                    })
                                }
                            }
                        }
                        _ => {
                            lost = live_frame(effect);
                            Err(Qos0DropReason::PacketTooLarge)
                        }
                    }
                } else {
                    lost = live_frame(effect);
                    Err(Qos0DropReason::ConnectionClosed)
                };
                match result {
                    Ok((before, live)) => {
                        self.frames.insert(
                            id,
                            ShardPendingFrame {
                                connection,
                                kind: FrameKind::Publish0,
                                packet_kind: "PUBLISH",
                                packet_id: 0,
                                was_retained: false,
                                before,
                                live,
                            },
                        );
                        if self
                            .events
                            .emit_with("frame_queued", || {
                                json!({
                                    "connection": connection.generation.get().to_string(),
                                    "details": {
                                        "packet_kind": "PUBLISH",
                                        "qos": 0,
                                        "origin": crate::runtime::qos0_origin(origin),
                                        "effect": shard_effect_text(id),
                                    },
                                })
                            })
                            .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                    }
                    Err(reason) => {
                        let refused = match lost {
                            Some(live) => {
                                let (origin, bytes) = (live.origin(), live.carried());
                                *self.live_freed += live.end();
                                Input::LiveRefused {
                                    connection,
                                    origin,
                                    bytes,
                                    reason,
                                }
                            }
                            None => Input::Qos0EmitRefused {
                                effect: id,
                                connection,
                                reason,
                            },
                        };
                        self.push_terminal(refused);
                    }
                }
                SubmitResult::Accepted
            }
            Effect::AwaitOutput { connection, point } => {
                let (connection, point) = (*connection, *point);
                let session = (self.sessions.get_mut(&connection.session))
                    .filter(|session| session.generation == connection.generation);
                if let Some(gone) = session.and_then(|session| session.output.ask(point)) {
                    self.push_terminal(Input::OutputGone {
                        connection,
                        gone,
                        waited: false,
                    });
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::CloseConnection { connection, reason } => {
                let (code, disconnect_reason) = match reason {
                    CloseReason::ProtocolError => ("protocol_error", None),
                    CloseReason::SessionTakenOver => ("session_taken_over", Some(0x8e)),
                    CloseReason::OutcomeUnknown => ("outcome_unknown", None),
                    CloseReason::CapacityExceeded => ("capacity_exceeded", Some(0x97)),
                };
                self.close_notices.push(ShardToCoord::CloseConnection {
                    generation: *connection,
                    code,
                    disconnect_reason,
                    transport_ended: false,
                });
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::Qos0Dropped {
                origin,
                target,
                receivers,
                reason,
            } => {
                let (origin, target, receivers, reason) = (*origin, *target, *receivers, *reason);
                if self
                    .events
                    .qos0_dropped(origin, target, receivers, reason)
                    .is_err()
                {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::DeliveryDiscarded {
                delivery,
                target,
                operation: finished,
                reason,
            } => {
                let (delivery, target, finished, reason) = (*delivery, *target, *finished, *reason);
                let journaled = self.events.emit_with("delivery_discarded", || {
                    json!({
                        "operation": crate::events::operation(finished),
                        "command_kind": "Finish",
                        "details": {
                            "delivery": format!(
                                "{}/{}/{}/{}/{}",
                                delivery.publication.incarnation().get(),
                                delivery.publication.epoch().get(),
                                delivery.publication.owner().get(),
                                delivery.publication.sequence().get(),
                                delivery.index
                            ),
                            "target": target.get().to_string(),
                            "reason": reason.code(),
                        }
                    })
                });
                if journaled.is_err() {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::SessionChanged { .. }
            | Effect::SessionRefused { .. }
            | Effect::LoadWills { .. }
            | Effect::SessionQueueDropped { .. } => {
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
        }
    })
    }
}

/// Executes one bounded receive pass over a coordinator lane paired with an
/// out-of-band `stop` flag (`DeliveryShardWorker::drain_coord_messages` and
/// `delivery_shard::loom_tests`).
///
/// Returns `Ok(true)` only when the lane is disconnected or observed `Empty`
/// after `stop` was already observed `true`, ensuring every message enqueued
/// before `stop.store(true, Release)` is drained before the shard exits.
#[cfg_attr(feature = "model-trace", allow(clippy::too_many_arguments))]
fn drain_lane_pass<T, C, E>(
    rx: &crate::wake::LaneReceiver<T>,
    stop: &SyncAtomicBool,
    budget: usize,
    ctx: &mut C,
    mut on_message: impl FnMut(&mut C, T) -> Result<(), E>,
    #[cfg(all(test, feature = "test-hooks"))] mut after_first_empty: impl FnMut(&mut C),
    #[cfg(test)] skip_redrain_on_stop: bool,
    #[cfg(feature = "model-trace")] mut on_point: impl FnMut(&mut C, LanePoint),
) -> Result<bool, E> {
    let mut stop_observed = stop.load(SyncOrdering::Acquire);
    #[cfg(feature = "model-trace")]
    on_point(ctx, LanePoint::StopLoadEntry(stop_observed));
    for _ in 0..budget {
        match rx.try_recv() {
            Ok(msg) => {
                on_message(ctx, msg)?;
                #[cfg(feature = "model-trace")]
                on_point(ctx, LanePoint::Received);
            }
            Err(TryRecvError::Empty) => {
                #[cfg(feature = "model-trace")]
                on_point(ctx, LanePoint::Empty);
                if stop_observed {
                    // `stop` was already observed true before this Empty,
                    // and the coordinator stores `stop` strictly after its
                    // final message, so nothing sent before stop remains.
                    return Ok(true);
                }
                #[cfg(all(test, feature = "test-hooks"))]
                after_first_empty(ctx);
                let stopped = stop.load(SyncOrdering::Acquire);
                #[cfg(feature = "model-trace")]
                on_point(ctx, LanePoint::StopLoad(stopped));
                if stopped {
                    #[cfg(test)]
                    if skip_redrain_on_stop {
                        // Missing-recheck mutant (ADR 0072): treats an Empty
                        // observed before `stop` as final without re-draining.
                        return Ok(true);
                    }
                    // Re-drain the lane after observing `stop` so any message
                    // enqueued between our first Empty and
                    // `stop.store(true, Release)` is consumed first.
                    stop_observed = true;
                    continue;
                }
                return Ok(false);
            }
            Err(TryRecvError::Disconnected) => {
                #[cfg(feature = "model-trace")]
                on_point(ctx, LanePoint::Disconnected);
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// A point of `drain_lane_pass` that a trace records (`model-trace`).
#[cfg(feature = "model-trace")]
#[derive(Clone, Copy, Debug)]
enum LanePoint {
    /// The load of `stop` on entry, and its value.
    StopLoadEntry(bool),
    /// A message was taken and handled.
    Received,
    /// `try_recv` returned `Empty`.
    Empty,
    /// The load of `stop` after an `Empty`, and its value.
    StopLoad(bool),
    /// `try_recv` returned `Disconnected`.
    Disconnected,
}

/// The coordinator's record of a message sent on the lane of `owner`'s
/// shard (`ShardPool::send_to`; R2's seam, which stands in for it).
pub(crate) fn trace_coord_send(owner: LogicalOwnerId) -> crate::model_trace::Record {
    let owner = owner.get();
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        "CoordSend",
        serde_json::json!({}),
    )
    .shard(owner)
    .send(crate::model_trace::Cause::Lane(owner))
}

/// The coordinator's record of its store of `owner`'s `stop`, with the
/// flag read back (`ShardPool::request_stop`; R2's seam).
pub(crate) fn trace_coord_request_stop(
    owner: LogicalOwnerId,
    stop: bool,
) -> crate::model_trace::Record {
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        "CoordRequestStop",
        serde_json::json!({ "stop": stop }),
    )
    .shard(owner.get())
}

/// The coordinator's record of its join of `owner`'s shard, if the shard's
/// exit was read (`ShardPool::shutdown_reporting`).
fn trace_coord_join(
    owner: LogicalOwnerId,
    exit: Option<&Result<(), Failure>>,
) -> Option<crate::model_trace::Record> {
    let exit = match exit? {
        Ok(()) => "ok",
        Err(_) => "err",
    };
    let owner = owner.get();
    Some(
        crate::model_trace::Record::new(
            crate::model_trace::Actor::Coord,
            "CoordJoin",
            serde_json::json!({ "exit": exit }),
        )
        .shard(owner)
        .recv(crate::model_trace::Cause::Named(format!("exit{owner}"))),
    )
}

/// `model-trace`: a connection as a record of `shard-detach` names it,
/// `<session>:<generation>`.
#[cfg(feature = "model-trace")]
fn conn_text(key: ConnectionKey) -> String {
    format!("{}:{}", key.session.get(), key.generation.get())
}

/// `model-trace`: an input of the shard whose application `shard-detach`
/// records.
#[cfg(feature = "model-trace")]
#[derive(Clone, Copy)]
enum DetachStep {
    /// A PUBACK of the connection: the model's ShardDrainIoAck.
    Ack(ConnectionKey, u16),
    /// A terminal write report of the connection: ShardStepTerminal.
    Terminal(ConnectionKey, EffectId),
    /// The commit of a delivery's finish: ShardFinishCommit.
    Finish(SessionId, u16),
}

#[cfg(feature = "model-trace")]
impl DetachStep {
    fn of(input: &Input) -> Option<Self> {
        match input {
            Input::ObservedPuback {
                connection,
                packet_id,
                ..
            } => Some(Self::Ack(*connection, packet_id.get())),
            Input::FrameResult {
                effect, connection, ..
            }
            | Input::Qos0EmitRefused {
                effect, connection, ..
            } => Some(Self::Terminal(*connection, *effect)),
            Input::StoreResult {
                reply:
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::DeliveryFinished {
                        target,
                        packet_id,
                        ..
                    })),
                ..
            } => Some(Self::Finish(*target, packet_id.get())),
            _ => None,
        }
    }
}

/// `model-trace`: the records of `shard-detach` on the shard's thread
/// (`models/shard-detach/README.md`, "Trace check").
#[cfg(feature = "model-trace")]
impl DeliveryShardWorker {
    /// Records `record` if the connection `session` is attached through
    /// is recorded for `shard-detach`.
    fn trace_shard(&self, session: SessionId, record: impl FnOnce() -> crate::model_trace::Record) {
        if let Some(sess) = self.sessions.get(&session) {
            sess.outgoing.trace_family("detach", "shard1", record);
        }
    }

    /// The terminal inputs of `key` in the FIFO, and its count in the
    /// per-connection index.
    fn terminals(&self, key: ConnectionKey) -> (usize, usize) {
        let queued = self
            .terminal_inputs
            .iter()
            .filter(|input| terminal_conn(input) == Some(key))
            .count();
        (
            queued,
            self.terminal_by_conn.get(&key).copied().unwrap_or(0),
        )
    }

    /// Whether the fence of `key` waits for a delivery's finish or release
    /// (`Owner::shard_ack_progress`).
    fn finishing(&self, key: ConnectionKey) -> bool {
        self.owner.shard_ack_progress(key).is_waiting()
    }

    fn record(action: &'static str, obs: serde_json::Value) -> crate::model_trace::Record {
        crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
    }

    /// A write report of `effect` handled: its terminal input queued.
    fn trace_written(&self, effect: EffectId, key: ConnectionKey) {
        self.trace_shard(key.session, || {
            let (queued, indexed) = self.terminals(key);
            let frame = crate::model_trace::effect(effect);
            Self::record(
                "WrittenTaken",
                serde_json::json!({
                    "conn": conn_text(key),
                    "frame": frame,
                    "queued": queued,
                    "indexed": indexed,
                }),
            )
            .recv(crate::model_trace::Cause::Named(format!("written:{frame}")))
        });
    }

    /// An input of `step` applied by the owner.
    fn trace_step(&self, step: DetachStep) {
        match step {
            DetachStep::Ack(key, packet_id) => self.trace_shard(key.session, || {
                let acks = self
                    .sessions
                    .get(&key.session)
                    .map_or(0, |sess| sess.outgoing.pending_shard_acks());
                Self::record(
                    "AckStep",
                    serde_json::json!({
                        "conn": conn_text(key),
                        "packet_id": packet_id,
                        "acks": acks,
                        "finishing": self.finishing(key),
                    }),
                )
                .recv(crate::model_trace::Cause::Named(format!("ack:{packet_id}")))
            }),
            DetachStep::Terminal(key, effect) => self.trace_shard(key.session, || {
                let (queued, indexed) = self.terminals(key);
                Self::record(
                    "Terminal",
                    serde_json::json!({
                        "conn": conn_text(key),
                        "frame": crate::model_trace::effect(effect),
                        "queued": queued,
                        "indexed": indexed,
                    }),
                )
            }),
            DetachStep::Finish(session, packet_id) => {
                let Some(generation) = self.sessions.get(&session).map(|sess| sess.generation)
                else {
                    return;
                };
                let key = ConnectionKey {
                    session,
                    generation,
                };
                self.trace_shard(session, || {
                    Self::record(
                        "FinishCommit",
                        serde_json::json!({
                            "conn": conn_text(key),
                            "packet_id": packet_id,
                            "finishing": self.finishing(key),
                        }),
                    )
                });
            }
        }
    }

    /// What the fence of `key` reads at its decision, if `key` is
    /// recorded: the I/O events in flight, its terminal inputs, and
    /// whether a finish is in flight.
    fn detach_observed(&self, key: ConnectionKey) -> Option<serde_json::Value> {
        let sess = self.sessions.get(&key.session)?;
        if !sess.outgoing.traced("detach") {
            return None;
        }
        let (queued, indexed) = self.terminals(key);
        // The durable state of the session's delivery, read from the store
        // as it is now: no outbound row or obligation of the session left.
        let retired = sess.outgoing.family_store().is_some_and(|path| {
            mqttiumd_store_sqlite::SqliteStore::inspect(path).is_ok_and(|state| {
                !state.outbound.values().any(|row| row.target == key.session)
                    && !state
                        .obligations
                        .values()
                        .any(|row| row.target == key.session)
            })
        });
        Some(serde_json::json!({
            "conn": conn_text(key),
            "acks": sess.outgoing.pending_shard_acks(),
            "written": sess.outgoing.pending_shard_written(),
            "queued": queued,
            "indexed": indexed,
            "finishing": self.finishing(key),
            "retired": retired,
        }))
    }

    /// The attach of `generation` applied: the end of a `shard-detach`
    /// run, with what the shard holds then. The thread hands its records
    /// over.
    fn trace_attached(&self, session: SessionId, generation: ConnectionGeneration) {
        let Some(sess) = self.sessions.get(&session) else {
            return;
        };
        if !sess.outgoing.traced("detach") {
            return;
        }
        sess.outgoing.trace_family("detach", "shard1", || {
            Self::record(
                "Attached",
                serde_json::json!({
                    "conn": conn_text(ConnectionKey { session, generation }),
                    "bound": self.owner.connection_of(session).map_or(0, |live| live.get()),
                    "detaches": self.pending_detaches.len(),
                    "terminal": self.terminal_inputs.len(),
                    "inflight": self.inflight.len(),
                }),
            )
            .recv(crate::model_trace::Cause::Named("attach".to_owned()))
        });
        crate::model_trace::hand_over(sess.outgoing.family_run());
    }
}

#[cfg(test)]
impl DeliveryShardWorker {
    /// The planted defect of `shard-detach`: a finish in flight read as
    /// settled.
    fn planted_progress(&self, progress: ShardAckProgress) -> ShardAckProgress {
        if self.planted_ignore_finish && progress.is_waiting() {
            ShardAckProgress::Settled
        } else {
            progress
        }
    }
}

/// `model-trace`: the coordinator's records of `shard-detach`.
#[cfg(feature = "model-trace")]
impl ShardPool {
    /// The attach of `generation` is sent: a record if it is recorded,
    /// with the completion of the session's previous detach loaded here
    /// (its cause is received where the peer was removed).
    fn trace_attach_request(
        &mut self,
        session: SessionId,
        generation: ConnectionGeneration,
        outgoing: &OutgoingHandle,
    ) {
        self.traced_handles.insert(generation, outgoing.clone());
        if !outgoing.traced("detach") {
            return;
        }
        let detached = self
            .traced_detaches
            .get(&session)
            .is_some_and(|completed| completed.load(Ordering::Acquire));
        outgoing.trace_family("detach", "coord", || {
            crate::model_trace::Record::new(
                crate::model_trace::Actor::Thread,
                "AttachRequest",
                serde_json::json!({
                    "conn": conn_text(ConnectionKey { session, generation }),
                    "detached": detached,
                }),
            )
            .send(crate::model_trace::Cause::Named("attach".to_owned()))
        });
    }

    /// The detach of `generation` was sent: a record if it is recorded,
    /// with the task's `finished` loaded before the enqueue. The
    /// connection keeps the completion for the removal of its peer.
    fn trace_detach_sent(
        &mut self,
        session: SessionId,
        generation: ConnectionGeneration,
        completed: &Arc<AtomicBool>,
        finished: Option<bool>,
    ) {
        let Some(handle) = self.traced_handles.remove(&generation) else {
            return;
        };
        if !handle.traced("detach") {
            return;
        }
        self.traced_detaches.insert(session, Arc::clone(completed));
        handle.trace_detach_completion(Arc::clone(completed));
        let finished = finished.unwrap_or(false);
        handle.trace_family("detach", "coord", || {
            let record = crate::model_trace::Record::new(
                crate::model_trace::Actor::Thread,
                "SendDetach",
                serde_json::json!({
                    "conn": conn_text(ConnectionKey { session, generation }),
                    "finished": finished,
                }),
            )
            .send(crate::model_trace::Cause::Named("detach".to_owned()));
            if finished {
                record.recv(crate::model_trace::Cause::Named("finished".to_owned()))
            } else {
                record
            }
        });
    }
}

#[cfg(test)]
mod fence_tests;
#[cfg(all(loom, test))]
pub(crate) mod loom_tests;
#[cfg(test)]
mod notice_tests;
#[cfg(test)]
mod size_tests;
#[cfg(test)]
mod stepped_tests;
