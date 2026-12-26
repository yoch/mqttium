//! One bounded owner reactor, independent socket tasks and a single SQLite writer.
use crate::capacities::Capacities;
use crate::session_time::{BrokerClock, CivilClock, same_civil};
use crate::{
    codec::{self, Bounds, Packet, Version},
    events::{Events, operation},
    net,
    receiving::Terminal,
    security::{self, ListenerId, ListenerRuntime, Security, SecurityMode},
    service_manager::ServiceManager,
    writer::{
        Boot, ControlRequest, ControlResponse, DirectWriter, Failure, Hooks, Request, Response,
        Session, StoreHandle, Writer,
    },
};
use mqttiumd_contract::capacity::{BoundedVec, PayloadBytes, Resource, WakeCondition, WorkUnits};
use mqttiumd_contract::command::{DeliveryCause, Recipe};
use mqttiumd_contract::effects::{
    CloseReason, Effect, EffectSink, FrameProgress, Input, OwnedEffect, OwnerAuthority,
    RecoveredFact, SubmitBlock, SubmitResult,
};
use mqttiumd_contract::flat_map::{ScopedSeqMap, SegmentedMap, SegmentedSet};
#[cfg(test)]
use mqttiumd_contract::ids::DeadlineToken;
use mqttiumd_contract::ids::{
    AccountId, ConnectionGeneration, ConnectionKey, DeliveryId, EffectId, EffectSeq,
    LogicalDuration, LogicalOwnerId, LogicalTime, OperationId, OperationSeq, OutboundPacketId,
    Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{InboundPacket, OutboundFrame, Qos, SharedBytes};
#[cfg(feature = "test-hooks")]
use mqttiumd_contract::pubsub::WorkItem;
use mqttiumd_contract::pubsub::{LiveOrigin, PubackTarget, Qos0DropReason, Qos0Origin};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply,
};
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionDetachment, SessionEndReason, SessionExpiry, SessionGuard,
};
use mqttiumd_contract::step::{StepOutcome, TurnGrant};
use mqttiumd_core::filter_hash::FilterKey;
use mqttiumd_core::owner::{
    ChangesInFlight, InlineClaimOracle as _, LifecycleBarrier, Owner, OwnerConfig,
};
use mqttiumd_store_api::{
    ExpiryCursor, ReadError, ReadPhase, SessionClockAnchor, SessionClockReading,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::{SocketAddr, TcpListener};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{TryRecvError, TrySendError},
};
use std::thread;
use std::time::{Duration, Instant};

/// The connection cap of the unit tests and of the frozen bounded profile.
#[cfg(test)]
const CONNECTIONS: usize = Limits::BOUNDED.connections;
const IN_FLIGHT: usize = 16;
const TIMERS: usize = 512;
/// Due expiries `expire_sessions` queues per turn: as many as the
/// lifecycle has places (ADR 0069). What is taken from the queue is the
/// lifecycle choice's (`lifecycle_plan`).
const SESSION_EXPIRY_PER_TURN: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
/// The sizes of the lifecycle for its choice (ADR 0069).
const LIFECYCLE_LIMITS: lifecycle_queue::Limits = lifecycle_queue::Limits {
    places: mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS,
    open_reserve: mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE,
};
const MESSAGE_EXPIRY_PAGE_SIZE: u32 = 4;
// One FIFO with reserved capacity for accepted writer requests and due deadlines.
const WRITER_INPUTS: usize = crate::writer::QUEUE;

/// The most reads of stored work, and commands, under way at once on a core
/// (`Limits::in_flight`).
pub(crate) const MOST_READS: usize = 512;

/// The reads of stored work admitted at once without delivery shards: one
/// page permit each (`permits::Pool::Page`), inside the writer's reply
/// storage, its complement left to the other answers.
pub(super) const fn page_quota(in_flight: usize) -> usize {
    if in_flight < WRITER_INPUTS - 1 {
        in_flight
    } else {
        WRITER_INPUTS - 1
    }
}
/// The retained messages at QoS 0 with the writer at once: as many as one
/// commit takes, since the command of another client is executed behind them,
/// and half of the writer's commands at most, the rest is for the others
/// (`Owner::set_retained_in_flight`).
fn retained_in_flight(in_flight: usize, store: crate::writer::StorageMode) -> usize {
    crate::writer::commit_group(store).min(in_flight / 2)
}
/// The messages of the clients with the writer at once: as many as four
/// commits take, since every other command is executed behind them, and all
/// but an eighth of the writer's commands at most, the rest is for the others
/// (`Owner::set_messages_in_flight`).
fn messages_in_flight(in_flight: usize, store: crate::writer::StorageMode) -> usize {
    (4 * crate::writer::commit_group(store)).min(in_flight - in_flight / 8)
}
const DEADLINE_INPUTS: usize = 4;
/// The core's continuations at a time (`Reserved::Continuation`): its
/// QoS 0 continuation and its release wake.
#[cfg(test)]
const CONTINUATIONS: usize = 2;
#[cfg(test)]
thread_local! {
    /// The reply room a test makes the runtime announce to the core
    /// (`Owner::set_reply_room`) whatever it holds: an undercharge on
    /// purpose, which the reservation check must catch.
    static FORCE_REPLY_ROOM: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// The places a test takes off the business share of the writer's
    /// reply storage: the runtime then reserves as for a storage of
    /// `WRITER_INPUTS` less these places, an overcharge everywhere the
    /// share is counted (`reply_room`, `writer_reply_room`, the
    /// `Reserved::Reply` quota).
    static REPLY_STORAGE_TAKEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The places of the writer's reply storage a test took
/// (`REPLY_STORAGE_TAKEN`); none in a build that is not a test.
#[cfg(test)]
fn reply_storage_taken() -> usize {
    REPLY_STORAGE_TAKEN.with(std::cell::Cell::get)
}
#[cfg(not(test))]
#[inline]
const fn reply_storage_taken() -> usize {
    0
}
const ORDINARY_INPUTS: usize = 92;
/// The session commands in flight on the reserved control lane: one for each
/// place of the core (record 0069).
const LIFECYCLE_IN_FLIGHT: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
/// The effects one lifecycle step may leave in the owner's box (its
/// transition's bound): the room of the box in lifecycle operations.
const LIFECYCLE_STEP_EFFECTS: usize = 3;
/// Reserved recovery capacity on the control lane for lifecycle
/// `ResolveAndFence` probes, matching the core's `PROMPT_OPEN_RESOLUTIONS`
/// ceiling: unanswered `Persist` attempts can never starve reconciliation, and
/// at most `LIFECYCLE_RESOLVE_IN_FLIGHT` unanswered lifecycle probes exist at
/// the writer even if a late `Persist` reply settles a flight first (ADR 0071).
const LIFECYCLE_RESOLVE_IN_FLIGHT: usize = mqttiumd_core::owner::PROMPT_OPEN_RESOLUTIONS;
// A resolution the core admitted with a free resolution permit (`Owner::
// set_resolution_room`) also finds the writer's recovery credit free: each
// probe at the writer holds a permit until its answer is disposed of.
const _: () = assert!(crate::writer::permits::Pool::Resolve.total() <= LIFECYCLE_RESOLVE_IN_FLIGHT);

/// The CONNECT timeout: a connection's CONNECT must be received within it
/// of the acceptance, and what the broker does for a CONNECT it has taken,
/// up to the CONNACK, has the same budget from the take
/// (`Peer::connect_since`). A connection still pending past it is closed,
/// silently when no answer for its session open is known.
pub(crate) const CONNECT_DEADLINE: Duration = Duration::from_secs(3);
/// How long a deadline charged to the peer and deferred to read what the
/// peer sent waits before it is judged again (`Peer::read_grace`): the
/// coordinator's passes for one such deadline are bounded by one per step
/// over its grace, and a packet recorded meanwhile is served at the
/// signal of its lane, not at the step.
pub(crate) const READ_DEFER_STEP: Duration = Duration::from_millis(20);
/// How long a deadline charged to the peer, past its instant, may wait
/// for the transport to read what the peer sent (`Peer::read_grace`),
/// from its first deferral. Fixed, and independent of the partial-packet
/// timeout (`mqttiumd_partial_packet_timeout`, up to an hour): tied to it,
/// it would let a peer hold an unauthenticated connection, or one past its
/// Keep Alive, that long past its deadline.
pub(crate) const READ_DEFER_GRACE: Duration = Duration::from_secs(5);
/// Bounded fallback deadline for retiring a closing peer whose terminal
/// `DISCONNECT` / refusal `CONNACK` frame cannot flush onto a genuinely
/// stalled socket; healthy sockets retire immediately upon that frame's own
/// `Written::Complete` receipt.
pub(crate) const CLOSE_FLUSH_FALLBACK: Duration = Duration::from_secs(2);
/// How long a maintenance request the store deferred (a `log` store at the
/// cap of its second segment while the checkpoint image is written, or a
/// medium with no room) waits before it is sent again.
pub(crate) const MAINTENANCE_DEFERRED: Duration = Duration::from_millis(100);
/// How long the owner waits for the answer to a session open before its
/// one prompt resolution (ADR 0071): a third of [`CONNECT_DEADLINE`], so a
/// resolution answered at once still reaches the client in time.
#[cfg(test)]
pub(crate) const OPEN_RESOLUTION_DELAY: Duration =
    Duration::from_millis(CONNECT_DEADLINE.as_millis() as u64 / 3);

/// [`OPEN_RESOLUTION_DELAY`] as the owner counts it, in milliseconds.
#[cfg(test)]
pub(crate) fn open_resolution_delay() -> LogicalDuration {
    LogicalDuration::new(u64::try_from(OPEN_RESOLUTION_DELAY.as_millis()).unwrap_or(u64::MAX))
}

/// How long the owner waits for a store answer before it resolves the
/// operation (`OwnerConfig::resolution_delay`), in milliseconds: fixed.
pub(crate) const RESOLUTION_DELAY: LogicalDuration = LogicalDuration::new(10_000);

/// The delay before the one prompt resolution of a session open under a
/// CONNECT deadline of `connect` (`mqttiumd_connect_timeout`): a third of
/// it, so a resolution answered at once still reaches the client in time
/// (one second under the default [`CONNECT_DEADLINE`]), and never longer
/// than [`RESOLUTION_DELAY`], so that the prompt resolution never comes
/// after the fallback it precedes, whatever the CONNECT timeout.
pub(crate) fn open_resolution_delay_for(connect: Duration) -> LogicalDuration {
    let third = u64::try_from(connect.as_millis() / 3).unwrap_or(u64::MAX);
    LogicalDuration::new(third.min(RESOLUTION_DELAY.get()))
}
/// The observed acknowledgements selected in a row while an ordinary
/// input waits to be selected too (`Runtime::pop_ordinary_input`): the
/// acknowledgements release credits first, and the ordinary inputs, which
/// may hold the result that releases a refused acknowledgement, are served
/// within a bounded number of selections whatever the acknowledgement
/// pressure.
const ACK_SHARE: u8 = 8;

/// Whether what `park` waits for was released since its refusal, as the
/// need's wake names it: an effect handed on by a dispatch (or more free
/// slots in the outbox than at the refusal, a purge included), a receipt
/// collection for the receipt window, any applied step for the results
/// and session predicates, a credit returned or bytes evicted for the
/// other resources. No reservation outlives the step that takes it
/// (`Runtime::drain_inputs` asserts it), so the reservation half of a
/// wake has already come when the input parks: what remains is its
/// effect half or a later resource release. A larger work grant is never
/// waited for (`Runtime::work_grant_exceeded`).
#[inline]
fn park_released(releases: &Releases, free: usize, park: &Park) -> bool {
    let seen = &park.seen;
    match park.need.wake {
        WakeCondition::EffectAccepted => free > park.free || releases.effects > seen.effects,
        WakeCondition::EffectAcceptedOrResourceReleased => {
            free > park.free
                || releases.effects > seen.effects
                || releases.resources > seen.resources
        }
        WakeCondition::ResultDelivered if park.need.resource == Resource::ReceiptSlots => {
            releases.receipts > seen.receipts
        }
        WakeCondition::ResultDelivered => releases.results > seen.results,
        // A reservation table entry: the reservation that held it has
        // ended (see above); its effects, handed on, are the release.
        WakeCondition::ResourceReleased if park.need.resource == Resource::Reservations => {
            releases.resources > seen.resources || releases.effects > seen.effects
        }
        WakeCondition::ResourceReleased | WakeCondition::WidePlaceFree => {
            releases.resources > seen.resources
        }
        WakeCondition::TurnGranted => false,
    }
}

/// Closing and terminal facts applied by one pass over the inputs. With
/// the ordinary inputs of the same pass they stay under the effect box.
const PASS_FACTS: usize = 16;
/// Upper bound of every wait of the coordinator of the delivery shards
/// (K > 0), whose waits have not been audited without it; without shards
/// it bounds none (tests put it back for a comparison, `UNCAPPED_IDLE`).
const IDLE_TICK: Duration = Duration::from_millis(20);
/// Upper bound of a wait while a session deadline owed on
/// `CLOCK_BOOTTIME` has no live boot-time timer armed at it
/// (`SessionDeadlines::fallback`): a suspend may bring it forward with
/// nothing to signal the coordinator, which then checks it this often.
const TIMER_FALLBACK_RECHECK: Duration = Duration::from_millis(20);

/// How a pass of the coordinator's served loop ends (`Runtime::after_pass`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PassEnd {
    /// Something runnable is left: another pass at once.
    Again(Runnable),
    /// Every input left waits for a resource whose release signals the
    /// coordinator's `Wake`, the first named; the wait ends at a signal or
    /// at the instant, if any. Named only by the tests of the decision
    /// (`after_pass`): the served loop's wait ends the same way.
    #[cfg(test)]
    WaitFor(Blocked, Option<Instant>),
    /// Nothing is left: the wait ends at a signal or at the instant.
    WaitUntil(Option<Instant>),
}

impl PassEnd {
    /// The wait from `now`: `None` for another pass at once,
    /// `Duration::MAX` for a wait only a signal ends. Tests.
    #[cfg(test)]
    pub(crate) fn timeout(self, now: Instant) -> Option<Duration> {
        self.wait_until()
            .map(|until| crate::wake::wait_left(until, now))
    }

    /// The wait: `None` for another pass at once, `Some(None)` for a wait
    /// only a signal ends, `Some(Some(instant))` for a wait that ends at the
    /// instant at the latest. The served loop and the replay harness both
    /// measure the time left from it (`wake::wait_left`).
    pub(crate) fn wait_until(self) -> Option<Option<Instant>> {
        match self {
            Self::Again(_) => None,
            #[cfg(test)]
            Self::WaitFor(_, until) => Some(until),
            Self::WaitUntil(until) => Some(until),
        }
    }
}

/// Why a pass is followed by another at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Runnable {
    /// A message-expiry page or a session-expiry batch can go on, or a
    /// policy reload's step can act (`Runtime::reload_immediate_work`).
    ScanLeft,
    /// The pass made progress and left work, or a report came that woke
    /// nobody (`Runtime::tell_if_room_waits`).
    Progress,
    /// An input no attempt refused since the last productive pass.
    Untried,
}

/// What the work a waiting pass left waits for, the first found (tests).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Blocked {
    /// The core refused an input for this resource.
    Core(Resource),
    /// Inputs behind one refused, or packets deferred for a credit.
    Inputs,
    /// Replies of the store readable in the writer's lanes, for which the
    /// coordinator's lanes have no admission room: the coordinator's own
    /// steps free it.
    WriterReplies,
    /// Effects an adapter refused (a writer lane, an output queue, a limit
    /// of requests in flight).
    Submission,
    /// Retained output waiting for its connection's output queue.
    Output,
    /// Work turns waiting for room in the ordinary lane.
    OrdinaryRoom,
    /// Connections with input or work left (`pending_peers`).
    Peers,
    /// CONNECTs waiting for their Will barrier.
    WillBarrier,
    /// A message-expiry sweep the writer's control lane refused.
    WriterControlLane,
}
/// How long a packet may wait for a credit while the broker returns none
/// and applies no answer of the store, before its connection is closed
/// with `input_capacity` (the default of `mqttiumd_credit_timeout`,
/// independent of the partial-packet timeout).
pub(crate) const CAPACITY_WAIT: Duration = Duration::from_secs(5);
/// A summary of the observations counted is written this long after the
/// first pass that found one unwritten.
const COUNTERS_INTERVAL: Duration = Duration::from_secs(1);
const MESSAGE_EXPIRY_RETRIES: u8 = 3;
/// A resource whose answer the owner disposes of, reserved before the
/// effect that asks for it is emitted (`Runtime::check_reservations`).
/// Tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Reserved {
    /// The answer of a lifecycle `Persist`.
    Persist,
    /// The answer of a business `Persist`, of a business resolution or of
    /// a Will read: a place of the writer's reply storage.
    Reply,
    /// A continuation of the core: not reserved, bounded. It takes no
    /// ordinary place (`ordinary_room`); the core runs one QoS 0
    /// continuation and one release wake at a time, each with one
    /// `Continue` in the box or in the lane.
    Continuation,
}

#[cfg(test)]
impl Reserved {
    const ALL: [Self; 3] = [Self::Persist, Self::Reply, Self::Continuation];
}

/// One quota of a `Reserved` resource: the effects queued in the box that
/// will take a charge, the charges held, and their bound. Tests.
#[cfg(test)]
struct Quota {
    name: &'static str,
    queued: usize,
    held: usize,
    total: usize,
}

#[cfg(test)]
thread_local! {
    /// Whether the core of this thread's coordinator emits resolutions
    /// without room for their answers, as before the room was told: a
    /// test's way to a resolution that waits in the box.
    pub(super) static RESOLUTIONS_UNBOUNDED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Whether `Runtime::settled` of this thread judges the state instead of
    /// keeping every confirming pass: set only by the tests of the wait
    /// decision, which use no std-channel peer.
    static SETTLES_IN_TESTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the coordinator of this thread without delivery shards
    /// waits without the 20 ms tick, as the product does: the default.
    /// `MQTTIUMD_CAPPED_IDLE=1` puts the tick back for a comparison.
    pub(crate) static UNCAPPED_IDLE: std::cell::Cell<bool> =
        std::cell::Cell::new(!std::env::var_os("MQTTIUMD_CAPPED_IDLE").is_some_and(|v| v == "1"));
    /// In the uncapped mode, the waits of this thread's coordinators by
    /// what bounded them: the obligation that kept the tick, `deadline`
    /// for a core deadline alone, `signal` for none.
    pub(crate) static WAIT_BOUNDS: std::cell::RefCell<std::collections::BTreeMap<&'static str, usize>> =
        const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
    /// The retries of deferred packets of this thread refused again
    /// (`Runtime::defer` of a retried packet).
    pub(super) static DEFERRED_RETRIES_REFUSED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// The sessions of this thread's coordinator that had a work turn, in order.
    pub(super) static WORK_TURNS: std::cell::RefCell<Vec<SessionId>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// The step budget of this thread's last drain: as it started, and as
    /// it ended (`Runtime::drain_inputs`).
    pub(super) static DRAIN_BUDGET: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
    /// The places the end of this thread's passes walked to find the
    /// connections whose deadlines it arms (`Runtime::settle_peer_deadlines`).
    pub(crate) static SETTLE_WALKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The rows of the tables this thread visited for the connections, the
    /// sessions and the deadlines that end, and for the stop
    /// (`note_end_visited`).
    pub(crate) static END_VISITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Whether the coordinator of this thread skips a message-expiry sweep
    /// its store reports empty, as the product does: set only by the tests
    /// of that decision. Other tests keep every sweep.
    static SKIPS_EMPTY_SWEEPS_IN_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Whether the coordinator of this thread throttles receipt
    /// maintenance as the product does: set only by the tests of that
    /// decision. Other tests flush it at once.
    static THROTTLES_MAINTENANCE_IN_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// `rows` of a table are visited because a connection, a session or a
/// deadline ends, or because the broker stops: tests count them, the
/// product does nothing.
#[inline(always)]
pub(crate) fn note_end_visited(rows: usize) {
    #[cfg(test)]
    END_VISITED.with(|visited| visited.set(visited.get() + rows as u64));
    #[cfg(not(test))]
    let _ = rows;
}

/// Whether receipt maintenance waits for a tick after the last flush
/// unless it is urgent: always in the product, and in a test only when it
/// asked for the product's decision. Other tests flush it at once.
#[inline(always)]
fn throttles_maintenance() -> bool {
    #[cfg(test)]
    {
        THROTTLES_MAINTENANCE_IN_TESTS.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        !cfg!(feature = "test-hooks")
    }
}

/// Whether an empty message-expiry sweep may be skipped: always in the
/// product, and in a test only when it asked for the product's decision.
#[inline(always)]
fn skips_empty_message_expiry_sweeps() -> bool {
    #[cfg(test)]
    {
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        !cfg!(feature = "test-hooks")
    }
}
#[cfg(test)]
const TERMINAL_INPUTS: usize = Limits::BOUNDED.terminal_inputs;
#[cfg(test)]
const CLOSING_INPUTS: usize = Limits::BOUNDED.closing_inputs;

/// What the operator may size. Every queue that grows with the number of
/// connections is derived here, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Transports open at once, the retiring ones included.
    pub connections: usize,
    /// Whether the configuration gives that number. Where it does not, the
    /// start lowers it to what the memory holds (`ConnectionLimit`).
    pub(crate) written: bool,
    /// What bounds that number, as the `ready` event says it: the start
    /// writes it (`ConnectionLimit::bound`).
    pub(crate) connections_bound: &'static str,
    closing_inputs: usize,
    /// Per transport: the queued frames, one active and eight terminal
    /// receipts.
    pub(crate) frames: usize,
    /// A close can retire every accepted frame while an outbox-sized set of
    /// synchronously refused volatile effects also awaits its exact owner
    /// fact, and each connection says how far its output has got.
    pub(crate) terminal_inputs: usize,
    /// Packets and facts waiting for the core, the writer's and the
    /// deadlines' reserved shares excluded.
    ordinary_inputs: usize,
    /// Effects the core may hold between two dispatches.
    effect_box: usize,
    /// The outgoing packet identifiers in flight that a delivery shard may
    /// hold: the rows of its owner's delivery table
    /// (`Capacities::delivery_rows`). Without shards that table is the only
    /// record of them (`Owner::sent_ack_target`).
    pub(crate) outgoing_bindings: usize,
    pub(crate) timers: usize,
    /// Concurrent business commands/work reads allowed in flight to the writer.
    pub(crate) in_flight: usize,
    /// Closing and terminal facts applied by one pass over the inputs.
    pass_facts: usize,
    /// Maximum step transitions applied by one pass over the inputs.
    pub(crate) drain_steps: usize,
    /// The work the core may do for one input (`Capacities::turn_work`).
    pub(crate) turn_work: WorkUnits,
    /// The operator settings applied on the data path (`settings.rs`).
    pub(crate) settings: crate::settings::Applied,
}

impl Limits {
    /// The most a configuration may ask for. Each connection needs a session:
    /// a run serves no more of them than it may hold sessions
    /// (`Self::within_sessions`).
    pub const MAX_CONNECTIONS: usize = Capacities::MOST_SESSIONS as usize;
    /// The profile every reception before record 0044 ran with.
    const BOUNDED_CONNECTIONS: usize = 16;
    pub const BOUNDED: Self = Self::new(Self::BOUNDED_CONNECTIONS);
    pub const DEFAULT: Self = Self::new(Capacities::DEFAULT.sessions());

    /// These limits with no more connections than sessions, and a warning
    /// when there were more.
    #[must_use]
    pub fn within_sessions(self, capacities: &Capacities) -> (Self, Option<String>) {
        let (connections, sessions) = (self.connections, capacities.sessions());
        if connections <= sessions {
            return (self, None);
        }
        let warning = format!(
            "each connection needs a session, and the broker holds {sessions} at most (global_max_clients): at most {sessions} connections of the {connections} configured (max_connections or global_max_connections) are served"
        );
        (
            Self::new(sessions).with_settings(self.settings),
            Some(warning),
        )
    }

    /// The limits of a configuration that sets no `max_connections`: as many
    /// connections as sessions, if the start has the memory for them.
    #[must_use]
    pub fn unset(capacities: &Capacities) -> Self {
        // The instrumented build keeps the bounded profile its receptions
        // state.
        let most = if cfg!(feature = "test-hooks") {
            Self::BOUNDED.connections
        } else {
            capacities.sessions()
        };
        let mut limits = Self::new(most.min(capacities.sessions()));
        limits.written = false;
        limits
    }

    /// What the run holds at most.
    #[inline]
    pub(crate) const fn capacities(&self) -> &Capacities {
        &self.settings.capacities
    }

    /// The places of the ordinary lane that business packets leave free:
    /// an eighth of it. Acknowledgements, PINGREQ and DISCONNECT are read
    /// down to the last two places.
    const fn control_reserve(&self) -> usize {
        self.ordinary_inputs / 8
    }

    /// `connections` is between 1 and [`Limits::MAX_CONNECTIONS`]; the
    /// command line checks it.
    /// A value outside that range is brought to its nearest bound: no
    /// limit builds a runtime without room for one connection.
    #[must_use]
    pub const fn new(connections: usize) -> Self {
        let connections = if connections == 0 {
            1
        } else if connections > Self::MAX_CONNECTIONS {
            Self::MAX_CONNECTIONS
        } else {
            connections
        };
        let frames = connections * (net::OUTPUT_SLOTS + 9);
        let scale = Self::scale(connections);
        let effect_box = if 128 * scale > 4_096 {
            4_096
        } else {
            128 * scale
        };
        let in_flight = if IN_FLIGHT * scale > MOST_READS {
            MOST_READS
        } else {
            IN_FLIGHT * scale
        };
        let pass_facts = if PASS_FACTS * scale > 4_096 {
            4_096
        } else {
            PASS_FACTS * scale
        };
        let drain_steps = if 512 * scale > 32_768 {
            32_768
        } else {
            512 * scale
        };
        Self {
            connections,
            written: true,
            connections_bound: "written",
            closing_inputs: 2 * connections,
            frames,
            terminal_inputs: frames + effect_box + connections,
            ordinary_inputs: Self::lane(connections, &crate::settings::Applied::DEFAULT),
            effect_box,
            outgoing_bindings: Capacities::DEFAULT.delivery_rows(),
            timers: TIMERS * scale,
            in_flight,
            pass_facts,
            drain_steps,
            turn_work: Capacities::DEFAULT.turn_work(),
            settings: crate::settings::Applied::DEFAULT,
        }
    }

    /// The first profile sized the lanes for sixteen connections; they grow
    /// with every further sixteen.
    const fn scale(connections: usize) -> usize {
        connections.div_ceil(Self::BOUNDED_CONNECTIONS)
    }

    /// The places of the ordinary lane. Every connection may have its announced
    /// window of publications waiting for a credit at once; the lane holds
    /// them all beside its ordinary share, so its control reserve is never
    /// what keeps a window-respecting client waiting.
    const fn lane(connections: usize, settings: &crate::settings::Applied) -> usize {
        ORDINARY_INPUTS * Self::scale(connections) + connections * settings.window() as usize
    }

    /// These limits, applying the operator `settings`.
    #[must_use]
    pub const fn with_settings(mut self, settings: crate::settings::Applied) -> Self {
        self.ordinary_inputs = Self::lane(self.connections, &settings);
        self.outgoing_bindings = settings.capacities.delivery_rows();
        self.turn_work = settings.capacities.turn_work();
        self.settings = settings;
        self
    }
}
const BOUNDS: Bounds = Bounds {
    max_packet: net::MAX_PACKET_BYTES,
    max_client_id: crate::writer::MAX_CLIENT,
    max_topic: crate::writer::MAX_TOPIC,
    max_filters: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS,
    max_payload: crate::writer::MAX_PAYLOAD,
    bridge: false,
};
// The announced Maximum Packet Size follows the payload limit.
const _: () = assert!(codec::ANNOUNCED_PACKET_BYTES as usize == BOUNDS.max_payload + 8);
#[cfg(feature = "test-hooks")]
const MUTANT_EARLY_ACK: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_ALLOW_STALE: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_EARLY_PUBACK: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_STALE_RECEIPT: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_EARLY_OUTGOING: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_EARLY_FINISH: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_NOTIFICATIONS_ONLY: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_EARLY_QOS0: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_REPLAY_QOS0: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_QOS0_ACCOUNTING: bool = false;
#[cfg(feature = "test-hooks")]
const MUTANT_REBIND_OBSERVED_PUBACK: bool = false;

pub struct Config {
    pub db: PathBuf,
    pub require_existing_db: bool,
    pub storage_mode: crate::writer::StorageMode,
    /// The listeners, in the order of the configuration.
    pub listeners: Vec<crate::config::ParsedListener>,
    /// `user`: the account the broker drops to when started as root.
    pub user: Option<String>,
    /// The journal file, if any; without one and without `sinks`, the
    /// journal goes to standard error.
    pub events: Option<PathBuf>,
    /// The journal's outputs besides its file (`log_dest`).
    pub sinks: Vec<crate::events::sink::Target>,
    pub event_level: crate::events::Level,
    pub limits: Limits,
    pub hooks: Hooks,
    pub delivery_shards: usize,
    /// The operator settings of the common directives.
    pub settings: crate::settings::Settings,
    /// The authentication settings of each listener; empty for a broker
    /// started from its command line (`ListenerAuth::native`).
    pub auth: Vec<crate::auth::gate::ListenerAuth>,
    /// The access policy of the `acl_file` (record 0081); `None`: every
    /// client may read and write everything.
    pub access: Option<mqttiumd_contract::access::SharedAccess>,
    /// The configuration file SIGHUP reads again, as it was read at start;
    /// none for a broker started from its command line.
    pub reload: Option<reload::Source>,
    /// The service manager told that the run is ready, stops and advances;
    /// the default tells nobody.
    pub service_manager: crate::service_manager::ServiceManager,
}
/// The shortest time between two `session_queue_dropped` records of one
/// session.
pub(crate) const QUEUE_DROPPED_INTERVAL: Duration = Duration::from_secs(10);

/// See `Runtime::journal_queue_dropped`.
pub(crate) struct QueueDroppedJournal {
    taken: Vec<(SessionId, u64)>,
    /// Per session: when its last record was written, and the skips since.
    pending: SegmentedMap<SessionId, (Option<Instant>, u64)>,
    /// When the earliest pending count is due (`Self::due_recomputed`),
    /// written with `pending`: a bound of the coordinator's wait.
    due: wait_bound::OwedInstant<{ wait_bound::DeadlineSource::QueueDropped as u8 }>,
}

impl QueueDroppedJournal {
    fn new(sessions: usize) -> Self {
        Self {
            taken: Vec::new(),
            pending: SegmentedMap::with_limit(sessions),
            due: wait_bound::OwedInstant::NONE,
        }
    }

    /// The earliest instant a pending count may be written: the end of
    /// the interval of its session's last record.
    fn due_recomputed(&self) -> Option<Instant> {
        self.pending
            .iter()
            .filter(|(_, (_, count))| *count > 0)
            .filter_map(|(_, (last, _))| last.and_then(|at| at.checked_add(QUEUE_DROPPED_INTERVAL)))
            .min()
    }
}

/// The facts of a connection's close, latched once, at the first decision to
/// close it (`Runtime::latch_close_facts`): neither the length of the flush
/// before the transport retires, nor a failure of a write during it, nor the
/// fallback that ends it changes them (ADR 0076).
#[derive(Clone, Copy)]
struct CloseFacts {
    code: &'static str,
    /// The monotonic instant of the decision: the flush fallback runs from it.
    decided: Instant,
    /// The session clock at the decision: a finite session expiry runs from
    /// it. `None` only between `Peer::set_closing` and the end of the step
    /// that called it (`Runtime::settle_closing`).
    observed_at: Option<u64>,
    /// The client's DISCONNECT: the session expiry it set, if it set one.
    expiry: Option<SessionExpiry>,
    /// The client's DISCONNECT: whether the Will is published.
    will: Option<bool>,
}

/// Cold connection state allocated lazily only when a peer holds backpressure
/// buffers, multi-part subscribe requests, deferred publishes, or close state.
/// Idle and steady-state peers keep `cold == None` (zero heap bytes).
#[derive(Default)]
struct PeerCold {
    /// The first PUBLISH or PUBREL of a delivery offered while the connection
    /// was closing: it was not sent, nor is any after it (`Sink::try_submit`).
    unsent_from: Option<EffectSeq>,
    opened_by_foreign: Option<OperationId>,
    /// The end of the peer's input, decided while the core applies the
    /// inputs queued before it (`Runtime::on_input_ended`): the facts the
    /// next latch takes, unless the client's DISCONNECT latches its own. Not
    /// a decision yet: the replies of those inputs are still queued.
    input_end: Option<CloseFacts>,
    /// The facts of the close, latched once at the first decision to close
    /// (`Runtime::latch_close_facts`; a closing reply's code and instant by
    /// `Peer::set_closing`, its session clock then in the same step).
    closing: Option<CloseFacts>,
    /// The next packet of this connection, taken from its lane and not
    /// yet given to the core: a packet behind a CONNECT that is still
    /// being opened, or a business packet the lane has no place for.
    held_packet: Option<(u8, net::FrameBytes, net::FrameObservation)>,
    /// The CONNECT's password is being checked off the coordinator
    /// (`Runtime::wait_for_credentials`): the packets behind it are held
    /// as behind a CONNECT whose session is being opened.
    authenticating: bool,
    /// Since when a packet of this connection waits for a credit that
    /// other work holds.
    capacity_wait: Option<Instant>,
    requests: Option<Requests>,
    /// The target of the closing flush (`Connection::arm_flush`): the
    /// retirement begins once the transport's watermark reaches it.
    flush_target: Option<u64>,
    deferred_publish: Option<DeferredPublish>,
    /// The packets read past `deferred_publish`.
    behind: Behind,
    /// A failure of the transport a receipt reported while a publication
    /// was weighed against the receive window (`Runtime::packet_at`): the
    /// visit closes on it once the packets read with it are applied.
    write_failure: Option<&'static str>,
    /// An end of the connection that waits for what its client sent before
    /// it.
    end_wait: Option<EndWait>,
    /// The publications the client sent and the broker did not take, by QoS
    /// (`connection_closed`).
    not_taken: [u32; 3],
    blocked_output: Option<EffectId>,
    retire_code: Option<&'static str>,
    shard_detached: Option<Arc<AtomicBool>>,
    /// The ClientID assigned to an MQTT 5 CONNECT that sent none, until
    /// its CONNACK carries it (property 0x12).
    assigned_client_id: Option<mqttiumd_contract::packet::SharedBytes>,
    /// The values of the broker's that the CONNACK announces, until it
    /// carries them (`Runtime::connect_settings`).
    connack_values: Option<ConnackValues>,
    /// The connection entered its TLS terminal grace (`connections_at`)
    /// and the grace has not fired yet.
    tls_grace: bool,
    /// The closure of an incumbent of its Client Identifier began for this
    /// connection's CONNECT (`Runtime::takeover_begun_for`), whatever held
    /// the attempt since (a policy reload included): it is no longer one
    /// the broker can withdraw as if nothing had been done for it.
    takeover_begun: bool,
    /// A CONNECT takes this connection's session over once what its client sent
    /// is read, at this instant at the latest. Set once.
    takeover_look: Option<Instant>,
    /// The connection entered its TLS terminal grace, whatever the index
    /// did since (tests: the oracle's own observation of the grace).
    #[cfg(test)]
    grace_entered: bool,
}

/// An end of a connection that waits for what its client sent before it: the
/// end of the client's input for all of it (`Runtime::take_input_end`), any
/// other end for what the core has put aside (`Runtime::finish_close`).
struct EndWait {
    /// Since when nothing of the client was taken: the end came, or a packet
    /// of it was last taken. `None` once the limit was reached: the end waits
    /// for nothing more.
    since: Option<Instant>,
    /// The end of the input, read and not yet taken.
    input: Option<CloseFacts>,
    /// Packets of the connection wait in `Runtime::deferred_inputs`.
    in_line: bool,
    /// The bytes that the client had taken when its limit was last read
    /// (`Runtime::end_at_limit`).
    taken: u64,
}

impl EndWait {
    /// The connection has packets in the line, or not, now that the head of
    /// it last left at `line`. While it had some, each such move was progress
    /// of its own, the last of them the one that took its packet.
    fn stands(&mut self, in_line: bool, line: Instant) {
        if self.in_line
            && let Some(since) = &mut self.since
        {
            *since = (*since).max(line);
        }
        self.in_line = in_line;
    }

    /// The instant from which the end waits for nothing more: `credit` after
    /// the last progress. For a connection that waits in the line, the head
    /// that leaves it is progress too.
    fn limit(&self, line: Instant, credit: Duration) -> Option<Instant> {
        let since = self.since?;
        let since = if self.in_line { since.max(line) } else { since };
        peer_deadlines::end_instant(since, credit, true)
    }
}

/// What an MQTT 5 success CONNACK tells the client of the values the
/// broker uses in place of its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ConnackValues {
    /// The Session Expiry Interval (0x11), bounded by
    /// `persistent_client_expiration`.
    session_expiry: Option<u32>,
    /// The Server Keep Alive (0x13), set by `max_keepalive`.
    server_keep_alive: Option<u16>,
}

impl PeerCold {
    /// When `takeover_look` ends, a gap of the broker counted
    /// (`gaps::judged_at`).
    #[inline]
    fn takes_over_at(&self) -> Option<Instant> {
        let until = self.takeover_look?;
        let since = until.checked_sub(READ_DEFER_STEP).unwrap_or(until);
        Some(crate::gaps::judged_at(since, until))
    }

    /// Nothing of the cold part is owed: the end's reserved facts
    /// (`input_end`) included, which a collection during the end's drain
    /// (the last credit wait cleared there) would otherwise free before
    /// they are latched.
    #[inline]
    fn is_empty(&self) -> bool {
        self.opened_by_foreign.is_none()
            && self.input_end.is_none()
            && self.closing.is_none()
            && self.held_packet.is_none()
            && !self.authenticating
            && self.capacity_wait.is_none()
            && self.requests.is_none()
            && self.flush_target.is_none()
            && self.deferred_publish.is_none()
            && self.behind.is_empty()
            && self.write_failure.is_none()
            && self.end_wait.is_none()
            && self.not_taken == [0; 3]
            && self.blocked_output.is_none()
            && self.retire_code.is_none()
            && self.shard_detached.is_none()
            && self.assigned_client_id.is_none()
            && self.connack_values.is_none()
            && !self.takeover_begun
            && self.takeover_look.is_none()
    }

    #[inline]
    fn state_active(&self) -> bool {
        self.retire_code.is_some()
            || self.held_packet.is_some()
            || self.deferred_publish.is_some()
            || !self.behind.is_empty()
            || self.write_failure.is_some()
            || self.end_wait.as_ref().is_some_and(|w| w.since.is_some())
            || self.requests.is_some()
            || self.blocked_output.is_some()
            || self.closing.is_some()
    }

    #[inline]
    fn needs_poll(&self) -> bool {
        self.state_active() || self.capacity_wait.is_some()
    }

    /// A packet that came before the end of the input waits in the
    /// connection.
    fn holds_packets(&self) -> bool {
        self.deferred_publish.is_some()
            || !self.behind.is_empty()
            || self.held_packet.is_some()
            || self.requests.is_some()
    }

    /// Only the core's line holds the end of the connection, but for what its
    /// transport has read since (`Runtime::rests_in_line`).
    fn waits_in_line(&self) -> bool {
        self.end_wait
            .as_ref()
            .is_some_and(|wait| wait.in_line && wait.since.is_some())
            && (self.retire_code.is_some()
                || self.deferred_publish.is_none()
                    && self.requests.is_none()
                    && self.write_failure.is_none()
                    && self.blocked_output.is_none())
    }

    /// The limit of its end was reached: the end waits for nothing more, a
    /// blocked output included.
    fn end_overdue(&self) -> bool {
        self.end_wait
            .as_ref()
            .is_some_and(|wait| wait.since.is_none())
    }

    /// Counts a publication that is not taken.
    fn note_not_taken(&mut self, first: u8) {
        if first >> 4 == 3
            && let Some(count) = self.not_taken.get_mut(usize::from((first >> 1) & 3))
        {
            *count = count.saturating_add(1);
        }
    }

    /// Whether a packet of first byte `first`, read before the end of the
    /// input, is given up in its turn: any request for new work once the
    /// limit of the wait was reached, and a publication at QoS 1 or 2 once an
    /// earlier one was given up. None is then taken out of its order.
    fn gives_up(&self, first: u8) -> bool {
        let [_, qos1, qos2] = self.not_taken;
        self.end_wait.is_some()
            && (business_header(first) && self.end_overdue()
                || first >> 4 == 3 && first & 0x06 != 0 && (qos1 | qos2) != 0)
    }

    /// Gives up the publication that waits for a place of its window.
    fn give_up_deferred(&mut self) {
        if let Some(deferred) = self.deferred_publish.take()
            && let InboundPacket::Publish { qos, .. } = &deferred.packet
        {
            self.note_not_taken((3 << 4) | ((*qos as u8) << 1));
        }
    }

    /// Gives up the requests for new work that wait in the connection. What
    /// else its client sent, its DISCONNECT included, is read to its end.
    fn give_up_waiting(&mut self) {
        self.give_up_deferred();
        self.requests = None;
        for packet in std::mem::take(&mut self.behind).into_packets() {
            if business_header(packet.0) {
                self.note_not_taken(packet.0);
            } else {
                self.behind.keep(packet).expect("it had room before");
            }
        }
        if let Some((first, ..)) = self.held_packet
            && business_header(first)
        {
            self.held_packet = None;
            self.note_not_taken(first);
        }
    }
}

/// Compact per-connection state (~96 bytes in release vs 944 bytes previously).
/// Rare fields live in `cold`, and QoS 1/2 receive windows live in `receiving`.
struct Peer {
    io: net::Connection,
    /// The instant from which its CONNECT is waited for, in nanoseconds since
    /// `Runtime::started`: the acceptance, or the beginning of its TLS
    /// handshake, `u64::MAX` until that is over (`Runtime::authenticated`).
    created_ns: u64,
    /// The instant the coordinator took its CONNECT, never before
    /// `created_ns`, in nanoseconds since `Runtime::started`; `u64::MAX`
    /// until then (`Peer::connect_since`).
    connect_taken_ns: u64,
    last_packet_ns: u64,
    ingress: u64,
    arrived: Arrived,
    opened_by_seq: u64,
    session: Option<SessionId>,
    receiving: Option<Box<crate::receiving::Window>>,
    cold: Option<Box<PeerCold>>,
    connect_expiry: SessionExpiry,
    max_packet: u32,
    receive_maximum: u16,
    /// The exchanges that the client may have open (`Applied::window`).
    window: u16,
    keep_alive: u16,
    version: Option<Version>,
    /// A Mosquitto bridge that says so (`codec::of_a_bridge`).
    bridge: bool,
    connected: bool,
    pending: bool,
    will_managed: bool,
    has_opened_by: bool,
    /// Active since its queues were last shrunk with a queue above its
    /// idle capacity or a receive window: they are shrunk once it has been
    /// idle long enough (`PeerDeadline::IdleShrink`).
    shrink_listed: bool,
    /// The kinds of deadline with an entry in `Runtime::peer_deadlines`.
    armed: u8,
    /// An entry of `Runtime::peer_deadlines` fired: the next visit runs
    /// the connection's checks.
    deadline_due: bool,
    /// A deadline charged to the peer (Keep Alive, or the CONNECT deadline
    /// before the take) past its instant, deferred to read what the peer
    /// sent (`Runtime::peer_deadline_check`). Kept here rather than in
    /// `cold`: a cold part allocated for a deferral would stay until
    /// something cleared it, and a peer with one leaves the fast paths
    /// that require none.
    read_deferred: ReadDeferral,
    /// The last visit that found the connection active, in nanoseconds
    /// since `Runtime::started`.
    active_ns: u64,
    /// The instant of the entry of each kind `armed`, in nanoseconds since
    /// `Runtime::started`.
    held: [u64; PeerDeadline::ALL.len()],
    /// The last frame recorded for the connection in `Runtime::frames`.
    last_frame: FrameLink,
    /// Whether its output was ever given a live QoS 0 message, which none of
    /// these records (`Runtime::frames_of`).
    live_given: bool,
    /// The listener that accepted the connection.
    listener: ListenerId,
    /// The address the connection came from (the per-source bound of
    /// pending password checks).
    source: Option<std::net::IpAddr>,
    /// The principal its CONNECT established (`connect_authorize`).
    auth: security::PeerAuth,
}
/// A deadline charged to the peer deferred to read what it sent
/// (`Peer::read_grace`), in nanoseconds since `Runtime::started`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReadDeferral {
    /// The instant the deferred deadline runs from; `u64::MAX` for none.
    basis: u64,
    /// The first deferral past it, from which the grace runs. `u64::MAX`: the
    /// system of the peer is asked whether it is there, until `recheck`,
    /// whatever is heard meanwhile.
    first: u64,
    /// The instant the deadline is judged again: later than the last
    /// deferral, and never earlier than before it.
    recheck: u64,
}

impl ReadDeferral {
    const NONE: Self = Self {
        basis: u64::MAX,
        first: 0,
        recheck: 0,
    };

    const fn asks(self) -> bool {
        self.first == u64::MAX
    }
}

/// `at` in nanoseconds since `started`.
#[inline]
fn ns_since(started: Instant, at: Instant) -> u64 {
    u64::try_from(at.saturating_duration_since(started).as_nanos()).unwrap_or(u64::MAX)
}

/// `span` in nanoseconds.
#[inline]
fn span_ns(span: Duration) -> u64 {
    u64::try_from(span.as_nanos()).unwrap_or(u64::MAX)
}

/// The packets kept behind a waiting publication, and their bytes: those of
/// one packet of the largest size. Some libraries of MQTT 3.1.1 send all that
/// they are given without waiting, so the bytes are the bound that counts;
/// that of the packets is for the small ones, which take 58 bytes beside them.
const BEHIND_PACKETS: usize = 1_024;
const BEHIND_BYTES: usize = net::MAX_PACKET_BYTES;

/// What `Runtime::take_up_decoded_prefix` did with a connection's decoded
/// prefix.
#[derive(Clone, Copy)]
enum PrefixOutcome {
    /// Nothing in it decides the close.
    Nothing,
    /// Its deciding packet was read by the ordinary path, which decided
    /// the close (its refusal and flush, or the close itself).
    Read,
    /// Its decision is latched, the ordinary reading having decided
    /// nothing.
    Latched(PrefixDecision),
}

/// The close the second phase of the expiry of CONNECTs past their budget
/// owes one of them (`Runtime::after_connect_expiry`): latched in the
/// first, performed then, after the inputs before a prefix's decision when
/// one decided it.
#[derive(Clone, Copy)]
struct ConnectExpiry {
    generation: ConnectionGeneration,
    code: &'static str,
    after_inputs: bool,
}

/// What the packets a transport decoded, read next in order without
/// admitting any, decide (`Runtime::judge_prefix`).
#[derive(Clone, Copy)]
enum PrefixDecision {
    /// The client's valid DISCONNECT: its Session Expiry Interval and its
    /// Will decision.
    Disconnect(Option<SessionExpiry>, bool),
    /// A protocol error the broker establishes, by its close code.
    Refused(&'static str),
}

impl PrefixDecision {
    fn code(self) -> &'static str {
        match self {
            Self::Disconnect(..) => "client_disconnect",
            Self::Refused(code) => code,
        }
    }
}

/// The receive window as reading a prefix would leave it
/// (`Runtime::judge_prefix`). A publication over it takes the place of an
/// occurrence whose terminal answer may be written
/// (`Runtime::window_releases`), or that comes free without the client
/// (`Window::frees_a_place`), that occurrence leaving: what
/// `Runtime::packet_at` does when it defers such a publication until the
/// place is free, then admits it. With none left, it is a Receive
/// Maximum violation. Of MQTT 5 only: MQTT 3.1.1 announces no maximum, a burst
/// beyond the window is pressure.
struct ShadowWindow {
    window: crate::receiving::Window,
    releases: Vec<(u16, Option<u64>, crate::receiving::Terminal)>,
}

impl ShadowWindow {
    /// Reads a publication of `id` at `qos`: whether it is admissible.
    fn admit(&mut self, id: u16, qos: Qos) -> bool {
        if self.window.publish_qos(id, 0, qos).is_ok() {
            return true;
        }
        while let Some((left, serial, terminal)) = self.releases.pop() {
            if self.window.complete_frame(left, serial, terminal) {
                return self.window.publish_qos(id, 0, qos).is_ok();
            }
        }
        self.window.free_a_place() && self.window.publish_qos(id, 0, qos).is_ok()
    }
}

/// The close codes of the sink and of a delivery shard that the broker
/// decides for its own reason, not on a packet of the connection read
/// before: a delivery or a frame of the broker over the client's maximum
/// packet size, or one it cannot encode. What the connection's transport
/// decoded before comes first (`Runtime::close_decided`).
fn broker_own_close(code: &str) -> bool {
    matches!(code, "outgoing_packet_limit" | "outgoing_encode_failed")
}

/// `Owner::owe_suback`, told to the shard that keeps the lane of `session` too,
/// before any message that the core takes after it.
fn owe_suback(
    owner: &mut Owner,
    shards: Option<&mut crate::delivery_shard::ShardPool>,
    session: SessionId,
    owed: bool,
) {
    owner.owe_suback(session, owed);
    if let Some(shards) = shards {
        shards.hold_qos0(session, false, owner.stored_qos0_open(session));
    }
}

/// What the journal says of a SUBSCRIBE with a filter that its client may not
/// use, once for each.
fn subscribe_denied(generation: ConnectionGeneration) -> serde_json::Value {
    json!({
        "connection": generation.get().to_string(),
        "details": {"stage": "subscribe", "reason": 0x87},
    })
}

/// A DISCONNECT may not raise a Session Expiry Interval of zero set by the
/// CONNECT: a protocol error.
fn disconnect_expiry_forbidden(connect: SessionExpiry, disconnect: Option<SessionExpiry>) -> bool {
    connect == SessionExpiry::OnDisconnect
        && disconnect.is_some_and(|value| value != SessionExpiry::OnDisconnect)
}

/// The Packet Identifier of a raw PUBLISH above QoS 0. A packet too short
/// to hold one has none: the codec refuses it when its turn comes.
fn raw_publish_id(first: u8, body: &[u8]) -> Option<u16> {
    if first >> 4 != 3 || first & 0x06 == 0 {
        return None;
    }
    let topic = usize::from(u16::from_be_bytes([*body.first()?, *body.get(1)?]));
    Some(u16::from_be_bytes([
        *body.get(2 + topic)?,
        *body.get(3 + topic)?,
    ]))
}

impl Peer {
    /// The publications that its transport decoded and the broker does not
    /// take, by QoS, once its close is decided: what waited in the
    /// connection, and what its lane still has.
    fn not_taken(&mut self) -> [u32; 3] {
        let mut lane = VecDeque::new();
        if self.io.has_pending_incoming() {
            let _ = self.io.drain_incoming(&mut lane, net::INPUT_SLOTS + 1);
        }
        if self.cold.is_none() && lane.is_empty() {
            return [0; 3];
        }
        let cold = self.cold_mut();
        cold.give_up_waiting();
        for incoming in lane {
            if let net::Incoming::Packet { first, .. } = incoming {
                cold.note_not_taken(first);
            }
        }
        cold.not_taken
    }

    /// Whether its packets wait for room in its output: neither when its
    /// transport failed nor past the limit of its end.
    fn output_awaited(&self) -> bool {
        self.io.terminal_reason().is_none()
            && !self.cold.as_deref().is_some_and(PeerCold::end_overdue)
    }

    /// Whether only the end of its input may be left: nothing that came
    /// before it is known to wait in the connection.
    fn may_reach_end(&self) -> bool {
        self.io.input_ended() && !self.cold.as_deref().is_some_and(PeerCold::holds_packets)
    }

    /// The packets behind its CONNECT wait: its session is being opened,
    /// or its password checked.
    fn input_held(&self) -> bool {
        self.pending || self.cold.as_deref().is_some_and(|c| c.authenticating)
    }

    #[inline]
    fn cold_mut(&mut self) -> &mut PeerCold {
        self.cold.get_or_insert_with(Default::default)
    }

    #[inline]
    fn gc_cold(&mut self) {
        if self.cold.as_ref().is_some_and(|c| c.is_empty()) {
            self.cold = None;
        }
    }

    #[inline]
    fn max_packet_bytes(&self) -> usize {
        self.max_packet as usize
    }

    #[inline]
    fn created_instant(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.created_ns)
    }

    /// Whether the coordinator has taken its CONNECT.
    #[inline]
    fn connect_taken(&self) -> bool {
        self.connect_taken_ns != u64::MAX
    }

    /// The instant the CONNECT deadline runs from: the acceptance until
    /// the coordinator takes the CONNECT, then the take. The peer meets its
    /// part when its CONNECT is received within the deadline of the
    /// acceptance; what the broker does for a CONNECT it has taken (the
    /// password check, a hold for a policy reload, the session open) has
    /// the same duration from the take.
    #[inline]
    fn connect_since(&self, started: Instant) -> Instant {
        let since = if self.connect_taken() {
            self.connect_taken_ns
        } else {
            self.created_ns
        };
        started + Duration::from_nanos(since)
    }

    #[inline]
    fn last_packet_instant(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.last_packet_ns)
    }

    /// The last packet the transport received, or the last the core took
    /// for a transport that reported none: Keep Alive runs from it.
    #[inline]
    fn last_heard_or_packet(&self, started: Instant) -> Instant {
        self.io
            .last_heard()
            .unwrap_or_else(|| self.last_packet_instant(started))
    }

    /// Whether a deadline charged to the peer (Keep Alive, or the CONNECT
    /// deadline before the take), past its instant counted from `basis`,
    /// may still wait at `now` for the transport to read what the peer
    /// sent: for `READ_DEFER_GRACE` from the first deferral past that
    /// deadline, not from the deadline. A packet heard since moves a Keep
    /// Alive `basis` and starts a new grace at the next deadline it misses.
    ///
    /// The deadline is judged again one `READ_DEFER_STEP` later, and at the
    /// end of the grace at the latest (`read_deferred_at`); past the grace,
    /// a deferral (a packet recorded meanwhile) waits one step. The instant
    /// is later than `now` and never moves earlier: the coordinator's wait
    /// ends there, not at once.
    ///
    /// The grace starts when the broker reads. While it leaves unread what the
    /// peer sent, it has no end, and `keep_alive_waits` judges the deadline. The
    /// standard counts from the last packet that the server receives
    /// (MQTT-3.1.2-22). One that the broker holds and has not read, in the
    /// socket or in the transport, is received.
    ///
    /// The first deferral's instant is read from the clock when it is
    /// recorded, not taken from `now`: the pass read `now` before the
    /// process may have stopped, and a grace counted from it could be spent
    /// before the broker runs again to read. Whether the deferral is within
    /// the grace is judged at `now`, the instant the pass read what it saw.
    fn read_grace(&mut self, basis: Instant, now: Instant, started: Instant) -> bool {
        let (basis, now) = (ns_since(started, basis), ns_since(started, now));
        let mut from = now;
        if self.read_deferred.basis != basis {
            from = now.max(ns_since(started, crate::mono::now()));
            self.read_deferred = ReadDeferral {
                basis,
                first: from,
                recheck: from,
            };
        }
        let grace_end = self
            .read_deferred
            .first
            .saturating_add(span_ns(READ_DEFER_GRACE))
            .saturating_add(1);
        let step = from.saturating_add(span_ns(READ_DEFER_STEP));
        let within = now < grace_end;
        let recheck = if within { step.min(grace_end) } else { step };
        self.read_deferred.recheck = self.read_deferred.recheck.max(recheck);
        within
    }

    /// Whether Keep Alive, running from `basis` and past its instant at `now`,
    /// waits: for the transport to read (`read_grace`), or, while this one leaves
    /// unread what waits in its socket, for what the system says of that
    /// (`Connection::judge_unread`). `mark` is the `heard_mark` read before.
    fn keep_alive_waits(
        &mut self,
        basis: Instant,
        mark: u64,
        now: Instant,
        started: Instant,
    ) -> bool {
        let unread = self.io.leaves_unread();
        let mut asked = self.read_deferred.asks();
        if asked && !(unread && self.read_deferred.basis == ns_since(started, basis)) {
            self.io.ask_no_more();
            self.read_deferred = ReadDeferral::NONE;
            asked = false;
            if (self.keep_alive_at(basis, started)).is_some_and(|at| now < at) {
                return true;
            }
        }
        if !self.io.may_have_heard_since(mark) {
            return false;
        }
        if !unread {
            return self.read_grace(basis, now, started) || self.io.heard_mark() != mark;
        }
        let span = Duration::from_millis(keep_alive_ms(self.keep_alive));
        let (after, asks) = match self.io.judge_unread(span, asked) {
            None => {
                // Read meanwhile: its clock starts again with these bytes.
                self.read_deferred = ReadDeferral::NONE;
                return self.io.heard_mark() != mark;
            }
            Some(net::JudgedAgain::After(after)) => (after, false),
            Some(net::JudgedAgain::Asked(after)) => (after, true),
        };
        let from = ns_since(started, now.max(crate::mono::now()));
        let recheck = from.saturating_add(span_ns(after));
        self.read_deferred = ReadDeferral {
            basis: ns_since(started, basis),
            first: if asks { u64::MAX } else { recheck },
            recheck,
        };
        true
    }

    /// The instant a deadline charged to the peer, counted from `basis`
    /// and first due at `fire`, is judged: `fire`, or the instant it is
    /// judged again while a deferral of it waits for the transport to read
    /// (`read_grace`), when later.
    #[inline]
    fn read_deferred_at(&self, basis: Instant, fire: Instant, started: Instant) -> Instant {
        let deferral = self.read_deferred;
        let recheck = started + Duration::from_nanos(deferral.recheck);
        if deferral.asks() {
            return recheck;
        }
        if deferral.basis == u64::MAX || deferral.basis != ns_since(started, basis) {
            return fire;
        }
        fire.max(recheck)
    }

    /// Whether its TLS handshake is not over (`Runtime::authenticated`).
    #[inline]
    fn is_arriving(&self) -> bool {
        self.created_ns == u64::MAX
    }

    /// The instant the CONNECT deadline of `span` is judged at: strict
    /// from `connect_since`, and, while the peer's part is deferred, at the
    /// deferral's next judgment. The index arms it at this instant
    /// (`peer_deadlines::deadline_of`) and the check decides on it
    /// (`Runtime::peer_deadline_check`). Once a takeover began for the
    /// taken CONNECT, which only happens inside its budget, the budget is
    /// extended once by the close-flush fallback the incumbent's close may
    /// take (`CLOSE_FLUSH_FALLBACK`): the broker's own wait is not charged
    /// to the successor. `None` when not representable.
    #[inline]
    fn connect_at(&self, started: Instant, span: Duration) -> Option<Instant> {
        // Its transport keeps the time until then.
        if self.is_arriving() {
            return None;
        }
        if self.connect_taken() {
            let span = if self.cold.as_deref().is_some_and(|cold| cold.takeover_begun) {
                span.saturating_add(CLOSE_FLUSH_FALLBACK)
            } else {
                span
            };
            return peer_deadlines::end_instant(self.connect_since(started), span, true);
        }
        let since = self.connect_since(started);
        let fire = peer_deadlines::fire_instant(since, span, true)?;
        let at = self.read_deferred_at(self.created_instant(started), fire, started);
        Some(crate::gaps::judged_at(since, at))
    }

    /// The instant Keep Alive, running from `basis` (the last packet heard
    /// or taken), is judged at: strict, and, while it is deferred, at the
    /// deferral's next judgment. The index arms it at this instant and the
    /// check decides on it. `None` without Keep Alive or when not
    /// representable.
    #[inline]
    fn keep_alive_at(&self, basis: Instant, started: Instant) -> Option<Instant> {
        // A client that ended its input has nothing more to say.
        if self.keep_alive == 0
            || self
                .cold
                .as_deref()
                .is_some_and(|cold| cold.end_wait.is_some())
        {
            return None;
        }
        let fire = peer_deadlines::fire_instant(
            basis,
            Duration::from_millis(keep_alive_ms(self.keep_alive)),
            true,
        )?;
        let at = self.read_deferred_at(basis, fire, started);
        Some(crate::gaps::judged_at(basis, at))
    }

    /// Whether the queues of this connection are shrunk once it has been
    /// idle long enough: active since they were last shrunk, established
    /// and plain.
    #[inline]
    fn shrink_eligible(&self) -> bool {
        self.shrink_listed && self.connected && !self.pending && self.cold.is_none()
    }

    /// Since when this connection is idle, on the coordinator's clock:
    /// its last active visit (every packet heard makes the next visit
    /// active) or the last packet the core took, the later.
    #[inline]
    fn idle_since(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.active_ns.max(self.last_packet_ns))
    }

    #[inline]
    fn opened_by(
        &self,
        origin: (StoreIncarnation, RunEpoch, LogicalOwnerId),
    ) -> Option<OperationId> {
        if !self.has_opened_by {
            return None;
        }
        if let Some(foreign) = self.cold.as_ref().and_then(|c| c.opened_by_foreign) {
            return Some(foreign);
        }
        Some(OperationId::new(
            origin.0,
            origin.1,
            origin.2,
            OperationSeq::new(self.opened_by_seq),
        ))
    }

    #[inline]
    fn set_opened_by(
        &mut self,
        id: OperationId,
        origin: (StoreIncarnation, RunEpoch, LogicalOwnerId),
    ) {
        self.has_opened_by = true;
        if (id.incarnation(), id.epoch(), id.owner()) == origin {
            self.opened_by_seq = id.sequence().get();
            if let Some(c) = self.cold.as_mut() {
                c.opened_by_foreign = None;
            }
        } else {
            self.cold_mut().opened_by_foreign = Some(id);
        }
    }

    /// Latches close facts as a decision to close at `decided` would
    /// (tests that place the decision in time).
    #[cfg(test)]
    fn decide_close_for_test(&mut self, code: &'static str, decided: Instant) {
        self.cold_mut().closing = Some(CloseFacts {
            code,
            decided,
            observed_at: Some(0),
            expiry: None,
            will: None,
        });
    }

    /// The code and the instant of the decision to close, once taken.
    #[inline]
    fn closing(&self) -> Option<(&'static str, Instant)> {
        self.cold
            .as_ref()
            .and_then(|c| c.closing)
            .map(|facts| (facts.code, facts.decided))
    }

    /// A closing reply was queued: its code and the instant of the
    /// decision, unless a decision came before. The connection is closing
    /// from now on (no shard frame, no packet read). The step that called
    /// this latches the session clock and arms the flush
    /// (`Runtime::settle_closing`).
    #[inline]
    fn set_closing(&mut self, value: (&'static str, Instant)) {
        let cold = self.cold_mut();
        cold.closing.get_or_insert(CloseFacts {
            code: value.0,
            decided: value.1,
            observed_at: None,
            expiry: None,
            will: None,
        });
        self.io.mark_closing();
    }

    #[inline]
    fn retire_code(&self) -> Option<&'static str> {
        self.cold.as_ref().and_then(|c| c.retire_code)
    }

    #[inline]
    fn blocked_output(&self) -> Option<EffectId> {
        self.cold.as_ref().and_then(|c| c.blocked_output)
    }

    #[inline]
    fn deferred_publish(&self) -> Option<&DeferredPublish> {
        self.cold.as_ref().and_then(|c| c.deferred_publish.as_ref())
    }

    #[inline]
    #[cfg(test)]
    fn held_packet(&self) -> Option<&(u8, net::FrameBytes, net::FrameObservation)> {
        self.cold.as_ref().and_then(|c| c.held_packet.as_ref())
    }

    #[inline]
    fn receiving_mut(&mut self) -> &mut crate::receiving::Window {
        let window = self.window;
        self.receiving
            .get_or_insert_with(|| Box::new(crate::receiving::Window::new(window)))
    }

    #[inline]
    fn receiving_can_complete(&self, id: u16, serial: Option<u64>, terminal: Terminal) -> bool {
        self.receiving
            .as_ref()
            .is_some_and(|w| w.can_complete_frame(id, serial, terminal))
    }

    #[inline]
    fn receiving_complete(&mut self, id: u16, serial: Option<u64>, terminal: Terminal) -> bool {
        self.receiving
            .as_mut()
            .is_some_and(|w| w.complete_frame(id, serial, terminal))
    }

    #[inline]
    fn receiving_contains(&self, id: u16) -> bool {
        self.receiving.as_ref().is_some_and(|w| w.contains(id))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    #[inline]
    fn receiving_serial(&self, id: u16) -> Option<u64> {
        self.receiving.as_ref().and_then(|w| w.serial(id))
    }

    /// Whether this packet goes ahead of the publication that waits for a
    /// slot: only a PUBREL, which completes another exchange and frees its
    /// slot, and commutes with every packet but the PUBLISH of its own
    /// identifier. Everything else keeps its place in the stream. A packet
    /// kept behind that ends the connection is decided before it can pass
    /// (`Runtime::blocking_decision`).
    fn overtakes_deferred(&self, first: u8, body: &[u8]) -> bool {
        if first >> 4 != 6 || body.len() < 2 {
            return false;
        }
        let Some(cold) = self.cold.as_deref() else {
            return true;
        };
        let id = u16::from_be_bytes([body[0], body[1]]);
        let waiting = cold
            .deferred_publish
            .as_ref()
            .and_then(|deferred| match &deferred.packet {
                InboundPacket::Publish { packet_id, .. } => packet_id.map(|id| id.get()),
                _ => None,
            });
        waiting != Some(id)
            // A PUBREL of identifier 0 is refused at once.
            && (id == 0 || !cold.behind.publishes(id))
    }

    /// The retained head cannot be examined again until a receive credit
    /// returns. An independent PUBREL can still pass a completely full prefix.
    fn lookahead_blocked(&self) -> bool {
        self.cold.as_deref().is_some_and(|cold| {
            cold.deferred_publish.is_some()
                && cold.held_packet.as_ref().is_some_and(|(first, body, _)| {
                    !cold.behind.has_room(body.len()) && !self.overtakes_deferred(*first, body)
                })
        })
    }

    /// Keeps a packet behind the waiting publication, or hands it back
    /// when the bound is reached: it then stays the held packet and the
    /// rest stays with the transport.
    fn keep_behind(&mut self, packet: behind::Packet) -> Result<(), behind::Packet> {
        self.cold_mut().behind.keep(packet)
    }

    #[inline]
    fn submitted_output(&mut self, effect: EffectId) -> bool {
        if let Some(cold) = self.cold.as_mut()
            && cold.blocked_output == Some(effect)
        {
            cold.blocked_output = None;
            self.gc_cold();
            return true;
        }
        false
    }

    #[inline]
    fn needs_poll(&self) -> bool {
        // One that waits for its TLS handshake says so when it is over.
        self.pending
            || (!self.connected && !self.is_arriving())
            || self.cold.as_ref().is_some_and(|c| c.needs_poll())
    }
}
/// A SUBSCRIBE or UNSUBSCRIBE served as several requests of the core, in
/// order, and acknowledged once (codec `Packet::Requests`). No other packet
/// of its connection is taken while it lasts.
struct Requests {
    /// What the core has not been given yet, read from `body`.
    left: codec::FilterRequests,
    /// The packet, as it came.
    body: net::FrameBytes,
    /// Its bytes in the room (`arrived`).
    length: u32,
    /// The codes of the filters served so far, in order, as this protocol
    /// version writes them.
    codes: Vec<u8>,
    /// A unit request is with the core and its answer has not come back.
    awaiting: bool,
    /// The journal says that this client may not use one of the filters.
    denied: bool,
}
/// A publication that found no place in the window of its connection. It waits
/// for the answers of the earlier ones as long as they take: the store ends
/// them, and the time of a write bounds their way out.
struct DeferredPublish {
    packet: InboundPacket,
    ingress_order: u64,
}
struct PendingFrame {
    connection: ConnectionKey,
    kind: FrameKind,
    packet_id: Option<u16>,
    receive_serial: Option<u64>,
    terminal: Option<Terminal>,
    wire_released: bool,
    was_retained: bool,
    /// The frame recorded before it on its connection (`Peer::last_frame`).
    before: FrameLink,
}
struct PendingWillConnect {
    connect: codec::Connect,
    awaiting: bool,
    /// The store answered that nothing keeps the session from opening, and the
    /// core does not know the connection yet: it awaits its settings.
    answered: bool,
    reported_pending: bool,
    /// When it asks the store, not before, whether its client still has a
    /// Will. None once it asked, until that Will goes or has its last answer
    /// (`will_went`).
    retry_at: Option<Instant>,
}
struct PendingSession {
    client_id: mqttiumd_contract::packet::SharedBytes,
    connection: ConnectionGeneration,
    operation: Option<OperationId>,
    close_intent: Option<CloseIntent>,
}
/// A generation between the loss of its transport (its seal, at
/// `finish_close`) and its logical retirement (its last closing fact
/// applied): what its close and a takeover of its session wait for, read
/// from here and never inferred from the owner's binding, which a protocol
/// close drops early.
struct ClosingGeneration {
    /// The session it was opened on, fixed at the seal, or at the open's
    /// commit when it was sealed while its open was outstanding.
    session: Option<SessionId>,
    /// What its close ends or detaches, fixed at the seal.
    close_intent: Option<CloseIntent>,
    /// Its inputs in `inputs` and `ack_inputs` not yet disposed of: none
    /// of it is ever deferred once sealed.
    undisposed_inputs: u32,
    /// The packet identifiers of fresh publications of it that were
    /// discarded, sealed, each with the ingress order of the earliest one:
    /// a PUBREL of one received after it is discarded too, one received
    /// before it is not, whenever either is taken.
    suppressed_pubrels: BTreeMap<mqttiumd_contract::ids::InboundPacketId, u64>,
    /// Its session open was outstanding at the seal and is not yet
    /// resolved: its commit queues its closing facts then.
    opening: bool,
    /// Its close intent, an end of its session or a detach other than one
    /// from Never to Never (`intent_gates_successor`), is queued and has not
    /// yet been taken into the lifecycle order: until then a
    /// successor of its Client Identifier waits, settled or not
    /// (`takeover_blocked_by`). Its transport's close, applied meanwhile,
    /// unbinds the session in the owner, which then still holds neither
    /// the end nor the deadline of a finite expiry: a successor's open
    /// would resume a session this generation ended or that has expired.
    intent_queued: bool,
    /// The close condition was found to hold: it holds from then on
    /// (`is_settled`).
    settled: std::cell::Cell<bool>,
}

impl ClosingGeneration {
    /// The close condition: every accepted input of the generation is
    /// disposed of, and no release of its session is unresolved (none
    /// recorded and not submitted, none submitted and unanswered, none
    /// fenced and owed again). The release's `Persist` goes to the
    /// writer's ordinary lane and the close's detach or end to its control
    /// lane, which the writer serves first: only the answer proves the
    /// release committed.
    ///
    /// Once found to hold, it holds until the record retires: nothing of
    /// the generation is left to dispose of or release, and a release of
    /// the session started later belongs to a successor that resumed it,
    /// whose own close waits for it. Read again, it would let that
    /// successor's release hold this generation's last closing fact, and
    /// with it the record's retirement, for as long as the release lasts.
    #[inline]
    fn is_settled(&self, owner: &Owner) -> bool {
        if self.settled.get() {
            return true;
        }
        let settled = self.undisposed_inputs == 0
            && self
                .session
                .is_none_or(|session| !owner.releases_unresolved(session));
        // An open outstanding at the seal has not told the session yet.
        self.settled.set(settled && !self.opening);
        settled
    }

    /// A fresh publication of `packet_id`, received at `ingress_order`,
    /// is discarded: a later PUBREL of its identifier goes with it.
    fn suppress(&mut self, packet_id: mqttiumd_contract::ids::InboundPacketId, ingress_order: u64) {
        let earliest = self
            .suppressed_pubrels
            .entry(packet_id)
            .or_insert(ingress_order);
        *earliest = (*earliest).min(ingress_order);
    }

    /// Whether a PUBREL of `packet_id` received at `ingress_order` follows
    /// a discarded fresh publication of its identifier: in ingress order,
    /// whatever the order in which the lanes give them.
    fn suppresses(
        &self,
        packet_id: mqttiumd_contract::ids::InboundPacketId,
        ingress_order: u64,
    ) -> bool {
        self.suppressed_pubrels
            .get(&packet_id)
            .is_some_and(|discarded| *discarded < ingress_order)
    }
}

#[derive(Clone, Copy)]
struct CloseIntent {
    expiry: SessionExpiry,
    observed_at: u64,
    explicit: bool,
    will: Option<bool>,
}
struct ExpiryTimer {
    guard: SessionGuard,
    detached: SessionDetachment,
    queued: bool,
}
#[derive(Clone)]
struct AppliedSessionChange {
    operation: OperationId,
    connection: Option<ConnectionGeneration>,
    client_id: mqttiumd_contract::packet::SharedBytes,
    change: SessionChange,
}
/// Dense slab storage for live `Peer` records indexed by a compact
/// `SegmentedMap<ConnectionGeneration, u32>`, so empty hash slots cost 16 B instead
/// of `size_of::<Peer>()`.
#[derive(Default)]
struct PeerTable {
    entries: Vec<Option<(ConnectionGeneration, Peer)>>,
    free: Vec<u32>,
    index: SegmentedMap<ConnectionGeneration, u32>,
    len: usize,
}

impl Outputs for PeerTable {
    fn progress(&self, connection: ConnectionKey) -> Option<net::OutputProgress> {
        let peer = self.get(&connection.generation)?;
        Some(peer.io.output_progress())
    }

    fn live_gone(&self, connection: ConnectionKey) -> Option<mqttiumd_contract::live::OutputMark> {
        Some(self.get(&connection.generation)?.io.live_gone())
    }

    fn try_again(&self, connection: ConnectionKey) {
        if let Some(peer) = self.get(&connection.generation) {
            peer.io.try_output();
        }
    }

    fn end(&self, connection: ConnectionKey, queued: u64, taken: u64) {
        if let Some(peer) = self.get(&connection.generation) {
            peer.io.end_for_room(queued, taken);
        }
    }
}

impl PeerTable {
    fn new(connections: usize) -> Self {
        Self {
            entries: Vec::new(),
            free: Vec::new(),
            index: SegmentedMap::with_limit(connections),
            len: 0,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn contains_key(&self, key: &ConnectionGeneration) -> bool {
        self.index.contains_key(key)
    }

    #[inline]
    fn get(&self, key: &ConnectionGeneration) -> Option<&Peer> {
        let &slot = self.index.get(key)?;
        self.entries[slot as usize].as_ref().map(|(_, p)| p)
    }

    #[inline]
    fn get_mut(&mut self, key: &ConnectionGeneration) -> Option<&mut Peer> {
        let &slot = self.index.get(key)?;
        self.entries[slot as usize].as_mut().map(|(_, p)| p)
    }

    /// The row of `key` in the table, for `heard_at_row`.
    #[inline]
    fn row(&self, key: &ConnectionGeneration) -> Option<u32> {
        self.index.get(key).copied()
    }

    /// What the transport of `key` has heard (`net::Connection::heard_mark`),
    /// read at its `row` without the index: `None` when the row holds
    /// another connection or none.
    #[inline]
    fn heard_at_row(&self, row: u32, key: ConnectionGeneration) -> Option<u64> {
        match self.entries.get(row as usize) {
            Some(Some((held, peer))) if *held == key => Some(peer.io.heard_mark()),
            _ => None,
        }
    }

    fn insert(&mut self, key: ConnectionGeneration, peer: Peer) -> Option<Peer> {
        if let Some(&slot) = self.index.get(&key) {
            return self.entries[slot as usize]
                .replace((key, peer))
                .map(|(_, old)| old);
        }
        let slot = if let Some(free) = self.free.pop() {
            self.entries[free as usize] = Some((key, peer));
            free
        } else {
            let slot = self.entries.len() as u32;
            self.entries.push(Some((key, peer)));
            slot
        };
        self.index.insert(key, slot);
        self.len += 1;
        None
    }

    fn remove(&mut self, key: &ConnectionGeneration) -> Option<Peer> {
        let slot = self.index.remove(key)?;
        let (_, removed) = self.entries[slot as usize].take()?;
        self.len -= 1;
        if self.len == 0 {
            self.entries.clear();
            self.free.clear();
        } else {
            self.free.push(slot);
        }
        Some(removed)
    }

    #[inline]
    fn keys(&self) -> impl Iterator<Item = &ConnectionGeneration> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, _)| k))
    }

    #[inline]
    fn values(&self) -> impl Iterator<Item = &Peer> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(_, p)| p))
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = (&ConnectionGeneration, &Peer)> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, p)| (k, p)))
    }

    #[allow(dead_code)]
    #[inline]
    fn values_mut(&mut self) -> impl Iterator<Item = &mut Peer> + '_ {
        self.entries
            .iter_mut()
            .filter_map(|slot| slot.as_mut().map(|(_, p)| p))
    }
}

impl std::ops::Index<&ConnectionGeneration> for PeerTable {
    type Output = Peer;

    #[inline]
    fn index(&self, key: &ConnectionGeneration) -> &Self::Output {
        self.get(key).expect("peer generation present")
    }
}

impl std::ops::IndexMut<&ConnectionGeneration> for PeerTable {
    #[inline]
    fn index_mut(&mut self, key: &ConnectionGeneration) -> &mut Self::Output {
        self.get_mut(key).expect("peer generation present")
    }
}

/// The connections with input or work left (`Runtime::pending_peers`): a
/// dense list, with the place of each in an index. A walk visits the
/// connections listed and nothing else, where a flat table visits every
/// place it grew to while many connections were pending at once (a burst
/// of accepts), at every pass after.
#[derive(Default)]
struct PendingPeers {
    listed: Vec<ConnectionGeneration>,
    places: SegmentedMap<ConnectionGeneration, u32>,
}

impl PendingPeers {
    fn new(connections: usize) -> Self {
        Self {
            listed: Vec::new(),
            places: SegmentedMap::with_limit(connections),
        }
    }

    /// The connections listed (tests).
    #[cfg(test)]
    fn len(&self) -> usize {
        self.listed.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.listed.is_empty()
    }

    /// Lists `generation`; `false` when it already was.
    #[inline]
    fn insert(&mut self, generation: ConnectionGeneration) -> bool {
        if self.places.contains_key(&generation) {
            return false;
        }
        self.places.insert(generation, self.listed.len() as u32);
        self.listed.push(generation);
        true
    }

    /// Takes `generation` off the list; `false` when it was not listed.
    /// The last connection listed takes its place.
    #[inline]
    fn remove(&mut self, generation: &ConnectionGeneration) -> bool {
        let Some(place) = self.places.remove(generation) else {
            return false;
        };
        self.listed.swap_remove(place as usize);
        if let Some(moved) = self.listed.get(place as usize)
            && let Some(moved_place) = self.places.get_mut(moved)
        {
            *moved_place = place;
        }
        true
    }

    /// The connections listed, in no order.
    #[inline]
    fn iter(&self) -> std::slice::Iter<'_, ConnectionGeneration> {
        self.listed.iter()
    }

    /// The places a walk visits: one per connection listed (tests).
    #[cfg(test)]
    fn slots(&self) -> usize {
        self.listed.len()
    }
}

impl std::fmt::Debug for PendingPeers {
    /// The connections listed, in order of generation: two lists of the
    /// same connections read the same.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut listed = self.listed.clone();
        listed.sort_unstable();
        f.debug_set().entries(listed).finish()
    }
}

impl IntoIterator for PeerTable {
    type Item = (ConnectionGeneration, Peer);
    type IntoIter = std::iter::Flatten<std::vec::IntoIter<Option<(ConnectionGeneration, Peer)>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter().flatten()
    }
}

/// What `Runtime::admit_connect` decided for a CONNECT.
pub enum ConnectAdmission {
    /// Served now by `Runtime::connect`.
    Ready,
    /// Waits for the verdict on its credentials.
    Pending,
    /// Refused by its ClientID's own rules, before any credential.
    Answered,
}

/// A transport accepted when there was no room for it: it waits
/// (`Runtime::next_newcomer`), and those of its listener behind it.
struct Newcomer {
    listener: ListenerId,
    stream: std::net::TcpStream,
    /// The late connection whose room it took, if any: the room is for it.
    room_of: Option<ConnectionGeneration>,
}

/// What there is for the next transport of a listener (`Runtime::room`).
enum Room {
    Free,
    /// That of a late connection of this listener.
    Late(ListenerId),
    /// None before a TLS handshake ends, or a silent client is late.
    Later,
    /// None: it is refused.
    None,
}

struct Runtime<'a> {
    /// Counts what a pass achieved: a value taken from a lane, an applied
    /// transition, an effect accepted by an adapter. A pass that leaves it
    /// unchanged has nothing to do until a producer signals `wake`.
    progress: u64,
    wake: crate::wake::Wake,
    limits: Limits,
    /// The listeners, indexed by `ListenerId`: one today.
    listeners: Vec<ListenerRuntime>,
    /// The transports that wait for room, at most one for each listener, in
    /// the order in which they came.
    newcomers: Vec<Newcomer>,
    /// The acceptor's lane a pass reads first: the one after the last that had
    /// a connection taken. They share what room and close credit there is.
    first_lane: usize,
    /// The configuration of the pinned-certificate listener, if there is
    /// one (`SecurityMode::PinnedMtls`; never with another listener).
    security: Option<Security>,
    /// The access policy in force (`AllowAll` without access rules). The
    /// coordinator replaces it only through `swap_access`.
    #[allow(dead_code)]
    access: mqttiumd_contract::access::SharedAccess,
    /// The listeners' authentication settings, the password checks in
    /// flight and their pool.
    auth: crate::auth::gate::AuthState,
    /// The reload of the configuration asked for by SIGHUP.
    reload: reload::Reload,
    message_expiry_request: Option<(MessageTime, Option<ExpiryCursor>)>,
    message_expiry_retry: bool,
    message_expiry_retry_attempts: u8,
    /// The page the store deferred (`ControlResponse::MessageExpiryDeferred`)
    /// is sent again from this instant, not counted as an attempt.
    message_expiry_deferred:
        wait_bound::OwedInstant<{ wait_bound::DeadlineSource::MessageExpiry as u8 }>,
    message_expiry_observation: Option<MessageTime>,
    message_expiry_after: Option<ExpiryCursor>,
    message_expiry_scan: Instant,
    message_expiry_input: Option<Input>,
    /// The kept part of a wait's bound (`wait_bound::WaitBound`),
    /// discarded once one of its inputs changed (`Runtime::scalars_moved`).
    wait_bound: std::cell::Cell<wait_bound::WaitBound>,
    /// A message-expiry scan can go on at once and no producer announces
    /// it: a page left a cursor to the next one, or an unknown answer asks
    /// for the page again. The next request clears it.
    message_scan_left: bool,
    /// The last session-expiry scan stopped at its budget before a due
    /// session it did not queue.
    session_scan_left: bool,
    /// The clock reading of the pass in progress (`turn_at`), which the
    /// pass's own interval checks use instead of reading the clock again.
    pass_now: Option<Instant>,
    /// When the counters summary is owed: `COUNTERS_INTERVAL` after the
    /// first pass that found a count unwritten (`counters_at`); none while
    /// every count is written.
    counters_due: wait_bound::OwedInstant<{ wait_bound::DeadlineSource::CountersSummary as u8 }>,
    /// The topics of the broker (`$SYS`).
    sys: sys_tree::SysTree,
    /// The manager told that the run is alive, and when it is next
    /// (`Runtime::serves`); none if it does not ask for it.
    manager: ServiceManager,
    alive_due: wait_bound::OwedInstant<{ wait_bound::DeadlineSource::Watchdog as u8 }>,
    /// The fast counts this coordinator makes on its own thread, added into
    /// the journal's shared counters when the summary takes them.
    local_tallies: crate::events::LocalTallies,
    /// The message expiry was handed back by the core since the last
    /// productive pass or its last queueing; the lanes count their own
    /// refusals (`lane::Lane`, `Runtime::after_pass`).
    message_expiry_refused: bool,
    /// The writer's control lane refused the last submission of a
    /// message-expiry sweep (a page, its continuation or a retry): the
    /// sweep waits for a place of the lane, which the lane signals, and
    /// bounds no wait meanwhile.
    message_expiry_blocked: bool,
    /// The writer's control lane refused the last Will barrier offered:
    /// the barriers due wait for a place of the lane, which the lane
    /// signals, and bound no wait meanwhile.
    will_barrier_blocked: bool,
    /// The resource of the last input the core handed back.
    last_refusal: Option<Resource>,
    /// The deadlines of the connections, earliest first
    /// (`peer_deadlines::PeerDeadlines`): `connections_at` visits a
    /// connection when one of its deadlines is due.
    peer_deadlines: PeerDeadlines,
    message_last_time: Option<MessageTime>,
    last_message_clock_sync: Instant,
    message_clock_needed: bool,
    clock: Arc<BrokerClock>,
    /// The civil clock, as the next anchor records it.
    civil: CivilClock,
    system_clock: bool,
    clock_anchor: SessionClockAnchor,
    clock_checkpoint: Option<(SessionClockReading, Instant)>,
    last_clock_checkpoint: Instant,
    /// Whether the anchor was used (`Runtime::anchor_is_used`) at the last
    /// pass.
    anchor_used: bool,
    /// The clock checkpoint the store deferred
    /// (`ControlResponse::ClockCheckpointDeferred`) is submitted again from
    /// this instant.
    clock_checkpoint_deferred:
        wait_bound::OwedInstant<{ wait_bound::DeadlineSource::SessionExpiry as u8 }>,
    checkpoint_degraded: bool,
    expiry_timers: BTreeMap<SessionId, ExpiryTimer>,
    /// The deadlines of `expiry_timers`, earliest first, and the
    /// boot-time timer armed at the earliest
    /// (`session_deadlines::SessionDeadlines`).
    session_deadlines: SessionDeadlines,
    /// Every waiting lifecycle operation (opens, close, Will end and
    /// detach intents, due expiries) and the choice of the next set to
    /// admit (`lifecycle_queue::waiting::LifecycleQueue`, ADR 0069).
    lifecycle: lifecycle_queue::waiting::LifecycleQueue,
    last_expiry_inventory: Option<(usize, bool)>,
    owner: Owner,
    _authority: OwnerAuthority,
    shards: Option<crate::delivery_shard::ShardPool>,
    shard_notices: Vec<crate::delivery_shard::ShardToCoord>,
    pending_suback_notify: SegmentedSet<SessionId>,
    incarnation: StoreIncarnation,
    epoch: RunEpoch,
    writer: StoreHandle<'a>,
    events: Events,
    peers: PeerTable,
    topic_cache: codec::TopicCache,
    ready_peers: Arc<net::ReadyQueue>,
    /// What `ready_peers` was last told (`net::ReadyQueue::want_room`).
    room_wanted: bool,
    /// The room of the packets that arrive, of every connection.
    input_room: Arc<net::InputRoom>,
    /// The connections of which packets were admitted since the room was last
    /// told (`arrived`).
    admitted_of: Vec<ConnectionGeneration>,
    ready_raw: Vec<u64>,
    pending_peers: PendingPeers,
    capacity_waiters: usize,
    retiring: Retiring,
    /// The clients' phase of the stop has begun: an end may be left to the
    /// next start (`left_to_the_next_start`).
    stopping: bool,
    sessions: Sessions,
    session_ids: BTreeSet<SessionId>,
    session_revisions: SegmentedMap<SessionId, Revision>,
    session_requests: SessionRequests,
    will_connects: BTreeMap<ConnectionGeneration, PendingWillConnect>,
    /// The generations sealed and not yet retired (`ClosingGeneration`):
    /// empty while no connection is closing.
    closing_generations: BTreeMap<ConnectionGeneration, ClosingGeneration>,
    /// The incumbent generation of each session, from the commit of its
    /// open to the retirement of its closing record or the commit of a
    /// successor's open: an unbind does not clear it.
    incumbents: SegmentedMap<SessionId, ConnectionGeneration>,
    will_reads: Option<EffectId>,
    /// The answers the writer's business lane owes outside the queues of
    /// inputs, kept where they change: the store requests in flight, the
    /// Will read in flight, and the pages' share (the reads in flight with
    /// delivery shards, `page_quota` reserved whole without them). Read
    /// for the reply room before each step (`reply_room`) and by the sink
    /// (`Sink::writer_reply_room`); recomputed and compared before every
    /// step in test builds (`check_writer_pending`).
    writer_pending: usize,
    last_will_deferred: Option<(OperationId, mqttiumd_core::owner::WillDeferredReason)>,
    next_session_request: u64,
    generation: ConnectionGeneration,
    peer_cursor: usize,
    peer_keys: Vec<ConnectionGeneration>,
    scratch_incoming: VecDeque<net::Incoming>,
    scratch_written: Vec<net::Written>,
    scratch_progress: Vec<net::WireProgress>,
    scratch_responses: Vec<Response>,
    /// The per-session queue bound's journal: receivers skipped and not
    /// yet recorded, and when each session's last record was written.
    queue_dropped: QueueDroppedJournal,
    sink_close: Vec<(ConnectionGeneration, &'static str)>,
    /// The connections of `sink_close` whose output lane has ended: a
    /// failure of their transport (record 0076), closed after what the
    /// transport decoded (`Runtime::close_at_transport_end`).
    sink_output_ended: Vec<ConnectionGeneration>,
    sink_mark_pending: Vec<ConnectionGeneration>,
    sink_work_targets: Vec<SessionId>,
    sink_attach_ready: Vec<ConnectionKey>,
    sink_suback_ready: Vec<SessionId>,
    inputs: Ordered,
    /// FIFO lane for credit-releasing subscriber acknowledgements
    /// (`ObservedPuback` / `ObservedQos2Ack`), favoured over new inbound
    /// `PUBLISH` packets (`ACK_SHARE`) so fan-in subscribers release Receive
    /// Maximum slots and store references before new admissions overflow
    /// the inline window. One the core refuses is parked at its head: the
    /// acknowledgements behind it keep their order (PUBRECs their ranks).
    ack_inputs: Ordered,
    /// The acknowledgements selected in a row while an ordinary input was
    /// selectable too, across passes (`pop_ordinary_input`).
    ack_streak: u8,
    /// The releases parked inputs wait for (`lane::Releases`).
    releases: Releases,
    control_inputs: Lane,
    /// The closes of transports that need no store work
    /// (`Input::ConnectionClosed`), first in first out: the lifecycle
    /// closes wait in `lifecycle`. Both take places of the closing bound.
    closing_inputs: Closes,
    terminal_inputs: Results,
    terminal_effects: ScopedSeqMap<EffectId, u32>,
    deferred_inputs: VecDeque<Input>,
    /// How many packets each connection has there and in `wide`.
    deferred_by_conn: SegmentedMap<ConnectionGeneration, usize>,
    /// The places of the ordinary lane a business packet leaves free
    /// (`business_waits`): the profile's control reserve, or every place
    /// while a policy reload has not swapped, so that no business packet
    /// is read between its flush and its request (`reload_progress`).
    business_reserve: usize,
    /// The read of the Wills is asked for and waits in `deferred_inputs`.
    will_read_waits: bool,
    /// The PUBLISH, SUBSCRIBE and UNSUBSCRIBE packets, and the deadline of
    /// a fenced retained PUBLISH, among `deferred_inputs`, counted where
    /// they are deferred and taken back (`route_admission_deferred`).
    deferred_route_packets: usize,
    /// A packet waits in `deferred_inputs` for room in the effect box.
    effects_awaited: bool,
    /// How many deferred packets may be tried again, from the oldest,
    /// because what they wait for may be there: an answer of the store, the
    /// terminal receipt of a frame or a closed connection (each can end an
    /// exchange and return its credit), or effects the adapters accepted.
    /// The head of `deferred_inputs` is served ahead of everything else;
    /// when it still cannot be served it keeps its place and the retries
    /// stop, so a wake costs one failed attempt whatever the number of
    /// packets that wait, and nothing behind the head overtakes it.
    deferred_retries: usize,
    /// The refusal of the head of `deferred_inputs`. If it lacks a receipt,
    /// only a collection brings one back, so no other wake grants a retry. If
    /// it waits for a client, the read of the Wills goes past it
    /// (`head_waits_for_a_client`).
    deferred_refusal: Option<Park>,
    /// The messages that wait for the wide command in flight, and the later
    /// packets of their connections.
    wide: wide_line::WideLine,
    /// The operations that wait for the subscription changes went before the
    /// one at the head of `deferred_inputs`: that one goes next
    /// (`head_lets_others_go`).
    others_went: bool,
    /// When the broker last ended an exchange or applied an answer of the
    /// store, and when the head of `deferred_inputs` last left. A connection
    /// that waits for a credit, or its end for what it has in that line
    /// (`EndWait`), is closed only when nothing of the kind happened for
    /// [`CAPACITY_WAIT`]: a wait behind other work that progresses is
    /// pressure, however long it lasts.
    progress_at: peer_deadlines::Progress,
    /// The store result a test makes the core refuse once for want of an
    /// effect slot, as a full effect box does.
    #[cfg(test)]
    force_result_capacity: Option<OperationId>,
    /// The connection whose every packet a test makes the core refuse for
    /// this resource (waiting for a delivered result), as a store result
    /// withheld does.
    #[cfg(test)]
    force_packet_capacity: Option<(ConnectionGeneration, Resource)>,
    /// The connection whose every observed acknowledgement a test makes
    /// the core refuse for want of a receipt slot, as a full receipt window
    /// does while its oldest operation's result is outstanding.
    #[cfg(test)]
    force_ack_capacity: Option<ConnectionGeneration>,
    /// A one-shot refusal of `force_result_capacity` fired: the release
    /// that the refusal simulated the lack of is owed (`release_for_test`).
    #[cfg(test)]
    forced_release_owed: bool,
    /// The PUBRECs of a connection (of one packet identifier, or all) a
    /// test makes the core refuse for want of this resource while it is
    /// set, with the resource's wake.
    #[cfg(test)]
    force_pubrec_capacity: Option<(ConnectionGeneration, Option<OutboundPacketId>, Resource)>,
    /// The inputs a test makes the core refuse for want of result slots
    /// while it is set, as a transition that needs a control receipt does
    /// while they are all taken.
    #[cfg(test)]
    force_result_slots: Option<fn(&Input) -> bool>,
    /// The session whose work a test makes the core refuse for want of an
    /// effect slot while it is set, as a full effect box does.
    #[cfg(test)]
    force_work_capacity: Option<SessionId>,
    /// A test holds the next `DeliveryClaimed` result back from the lanes
    /// (`held_results`), leaving its delivery in `ClaimPending`.
    #[cfg(test)]
    hold_delivery_claimed: bool,
    /// A test keeps every effect in the owner's box while it is set: no
    /// dispatch hands one on, and no step submits one inline, as a writer
    /// that takes nothing would.
    #[cfg(test)]
    hold_effects: bool,
    /// The answer of the next committed release of an inbound exchange
    /// (`InboundReleased`) is held back from the lanes (`held_results`),
    /// as a writer that has not answered it yet holds it.
    #[cfg(test)]
    hold_inbound_released: bool,
    /// A test holds every answer of a receipt collection back from the
    /// lanes (`held_results`) while it is set: the collection stays
    /// outstanding.
    #[cfg(test)]
    hold_receipts_collected: bool,
    /// A test holds the next page with a Will back from the lanes
    /// (`held_results`): the read stays outstanding in the owner. An empty
    /// page passes: the first read of a run may come just before the Will.
    #[cfg(test)]
    hold_will_page: bool,
    /// A test holds the answer of this connection's Will barrier back
    /// (`held_barrier`) and applies it itself.
    #[cfg(test)]
    hold_barrier_of: Option<ConnectionGeneration>,
    /// A test keeps the lifecycle queue from planning while it is set:
    /// every operation waiting there stays local to the coordinator, as
    /// behind a lifecycle that admits nothing.
    #[cfg(test)]
    hold_lifecycle_plan: bool,
    #[cfg(test)]
    held_barrier: Option<ControlResponse>,
    #[cfg(test)]
    held_results: Vec<Input>,
    /// Each selection of `drain_inputs` (runtime tests).
    #[cfg(test)]
    selection_trace: Option<Vec<String>>,
    /// `model-trace`: the session and the two generations of a `takeover`
    /// run, whose steps of the core are recorded.
    #[cfg(feature = "model-trace")]
    takeover_trace: Option<TakeoverTrace>,
    timers: timers::Timers,
    inflight: ScopedSeqMap<EffectId, OperationId>,
    /// Admission credit of the control lane: each lifecycle `Persist` the
    /// writer has not answered, with its operation, at most
    /// `LIFECYCLE_IN_FLIGHT`. A terminal answer for the operation returns
    /// the credit even when the `Persist`'s own answer is lost. It is no
    /// correlation: every lifecycle answer goes to the owner, which judges
    /// it against the effects it retains (ADR 0071).
    lifecycle_inflight: BTreeMap<EffectId, OperationId>,
    /// The room reserved for the answers of the control lane
    /// (`crate::writer::permits`): a permit is taken before a lifecycle,
    /// Will or collection request is accepted and returns once its answer's
    /// input is disposed of.
    reply_pools: Arc<crate::writer::permits::ReplyPools>,
    /// The permits of the answers queued as inputs, by effect, each
    /// returned at its input's disposition.
    answer_permits: Vec<(EffectId, crate::writer::ReplyPermit)>,
    /// An input waits for room for the answer of a lifecycle request
    /// (`Owner::set_persist_room`, `Owner::set_resolution_room`):
    /// the next disposition of such an answer takes the refused inputs of
    /// every lane back.
    lifecycle_room_waits: bool,
    /// A release that may settle a sealed generation's close came since
    /// the unsettled lifecycle closes were last looked at
    /// (`settle_lifecycle_closes`).
    lifecycle_settle_due: bool,
    /// The members of the set just admitted after its first: steps the
    /// drain's budget grows by (`drain_inputs`).
    lifecycle_extra_steps: usize,
    /// Every decision of the lifecycle choice, in order (tests).
    #[cfg(test)]
    lifecycle_plans: Vec<lifecycle_queue::waiting::Decision>,
    /// An input waits for room for the answer of a business request
    /// (`Owner::set_reply_room`): the next disposition of a business
    /// answer takes the refused inputs of every lane back.
    reply_room_waits: bool,
    /// `ControlResponse::Barrier` answers received (shutdown only).
    control_barriers_answered: u64,
    scratch_lifecycle_ops: Vec<OperationId>,
    /// Lifecycle/Will `ResolveAndFence` effect IDs currently tracked in the
    /// core's outbox: preserved until removed from the outbox so a stale
    /// lifecycle probe never falls through to the business lane even if its
    /// `Finished` record is evicted from the bounded finished ring.
    outbox_lifecycle_resolves: BTreeSet<EffectId>,
    last_session_change: Option<OperationId>,
    batch_session_changes: Vec<OperationId>,
    session_cardinality_dirty: bool,
    last_session_cardinality: Option<[usize; 13]>,
    work_reads: ScopedSeqMap<EffectId, SessionId>,
    /// The page permit of each read of stored work (K = 0), by the effect
    /// of its `LoadWork`: taken before the core emitted the read, held
    /// while the read waits in the outbox, at the writer, and while its
    /// page is queued, returned at the page's disposition
    /// (`Runtime::dispose_page`).
    page_permits: ScopedSeqMap<EffectId, crate::writer::ReplyPermit>,
    /// The sessions whose read of stored work the core selected while others
    /// waited, or without a page permit or room for the page: the first is
    /// offered its work again once it may read (`Runtime::offer_first_reader`).
    read_line: ReadLine,
    /// Who holds the room that a read or a message lacks.
    room: RoomWatch,
    /// The sessions whose work turn found no place in the ordinary lane,
    /// oldest first.
    pending_work: Turns,
    queued_work_sessions: SegmentedSet<SessionId>,
    cached_bindings: SegmentedMap<SessionId, ConnectionGeneration>,
    bindings_dirty: bool,
    /// The sessions whose binding may differ from the one cached: those
    /// the owner bound or unbound (`Owner::take_rebound`) and those that entered
    /// or left the cache, since the bindings were last refreshed.
    rebound: Vec<SessionId>,
    /// The buffer of `refresh_bindings`, empty between two calls.
    scratch_rebound: Vec<ConnectionKey>,
    timers_dirty: bool,
    receipt_pressure_blocked: bool,
    last_work_scan: Instant,
    last_will_scan: Instant,
    last_maintenance_flush: Instant,
    maintenance_needed: bool,
    /// What a receipt collection could do when a refusal last asked for
    /// maintenance (`collection_eligibility`).
    maintenance_asked: Option<(u64, Option<(usize, usize)>)>,
    #[cfg(feature = "test-hooks")]
    work_cache: BTreeMap<DeliveryId, WorkItem>,
    #[cfg(feature = "test-hooks")]
    deferred_work: VecDeque<Response>,
    #[cfg(feature = "test-hooks")]
    emission_barriers: VecDeque<HeldEmission>,
    #[cfg(feature = "test-hooks")]
    last_consume_result: Option<(EffectId, OperationId, StoreReply)>,
    started: Instant,
    #[cfg(feature = "test-hooks")]
    captured: Option<(ConnectionGeneration, codec::Connect)>,
    #[cfg(feature = "test-hooks")]
    hooks: Hooks,
    #[cfg(feature = "test-hooks")]
    deferred_ack: Option<(EffectId, ConnectionKey, usize, Instant)>,
    #[cfg(feature = "test-hooks")]
    deferred_ack_used: bool,
    retained_output: crate::retained_output::RetainedOutput,
    frames: ScopedSeqMap<EffectId, PendingFrame>,
    puback_observation: u64,
    #[cfg(feature = "test-hooks")]
    copied_puback: Option<CopiedPuback>,
    #[cfg(feature = "test-hooks")]
    deferred_outgoing_written: Option<(EffectId, ConnectionKey, usize, Instant)>,
    #[cfg(feature = "test-hooks")]
    copied_outgoing_frame: Option<(EffectId, ConnectionKey, FrameProgress)>,
    #[cfg(feature = "test-hooks")]
    last_finish_result: Option<(EffectId, OperationId, StoreReply)>,
    #[cfg(feature = "test-hooks")]
    copied_session_change: Option<AppliedSessionChange>,
    #[cfg(feature = "test-hooks")]
    copied_session_close: Option<SessionCloseObservation>,
}
/// The places left in the ordinary lane, `reservations` counted as taken.
#[inline]
fn ordinary_room(inputs: &Ordered, reservations: usize, limit: usize) -> usize {
    limit.saturating_sub(inputs.ordinary() + reservations)
}
impl Runtime<'_> {
    #[inline]
    fn origin(&self) -> (StoreIncarnation, RunEpoch, LogicalOwnerId) {
        (self.incarnation, self.epoch, LogicalOwnerId::new(0))
    }

    #[inline]
    fn elapsed_ns(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.started).as_nanos()).unwrap_or(u64::MAX)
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

    #[cfg(test)]
    fn expire_messages(&mut self) -> Result<(), Failure> {
        self.expire_messages_at(crate::mono::now())
    }

    /// One bounded scan request; a completed page rearms the next page without
    /// allocating a historical timer or an operation receipt.
    fn expire_messages_at(&mut self, now_instant: Instant) -> Result<(), Failure> {
        // Set again below if the lane refuses what this pass submits.
        if self.message_expiry_blocked {
            self.message_expiry_blocked = false;
            self.scalars_moved();
        }
        if let Some((now, after)) = self.message_expiry_request {
            if self.message_expiry_retry {
                let deferred = self.message_expiry_deferred.get();
                if deferred.is_some_and(|at| now_instant < at) {
                    return Ok(());
                }
                if deferred.is_none()
                    && self.message_expiry_retry_attempts >= MESSAGE_EXPIRY_RETRIES
                {
                    self.events
                        .emit(
                            "message_expiry_retry_exhausted",
                            json!({"details":crate::writer::message_expiry_details(now, after)}),
                        )
                        .map_err(event_failure)?;
                    return Err(Failure::plain("message_expiry_retry_exhausted"));
                }
                self.message_scan_left = false;
                match self.writer.try_send_control(ControlRequest::MessageExpiry {
                    now,
                    after,
                    limit: MESSAGE_EXPIRY_PAGE_SIZE,
                }) {
                    Ok(()) => {
                        // An accepted request is progress: the direct
                        // store's answer waits in its local queue, unsignalled.
                        self.progress = self.progress.wrapping_add(1);
                        self.message_expiry_retry = false;
                        self.scalars_moved();
                        if deferred.is_some() {
                            // A deferral is no failed attempt.
                            self.message_expiry_deferred.set(None);
                            return Ok(());
                        }
                        self.message_expiry_retry_attempts = self
                            .message_expiry_retry_attempts
                            .checked_add(1)
                            .ok_or_else(|| Failure::plain("message_expiry_retry_exhausted"))?;
                        let mut details = crate::writer::message_expiry_details(now, after);
                        details["attempt"] = json!(self.message_expiry_retry_attempts);
                        self.events
                            .emit("message_expiry_retry", json!({"details":details}))
                            .map_err(event_failure)?;
                    }
                    Err(TrySendError::Full(_)) => {
                        self.message_expiry_blocked = true;
                        self.scalars_moved();
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        return Err(Failure::plain("writer_control_disconnected"));
                    }
                }
            }
            return Ok(());
        }
        if self.message_expiry_input.is_some()
            || (self.message_expiry_after.is_none()
                && now_instant.saturating_duration_since(self.message_expiry_scan)
                    < Duration::from_millis(100))
        {
            return Ok(());
        }
        let after = self.message_expiry_after;
        let now = if after.is_some() {
            self.message_expiry_observation
                .ok_or_else(|| Failure::plain("message_expiry_scan_observation"))?
        } else {
            let now = self.message_now()?;
            if self.message_expiry_observation == Some(now) {
                // Reusing a completed header could give an old duplicated page
                // authority over a later scan while the provider is stopped.
                self.message_expiry_scan = now_instant;
                self.scalars_moved();
                return Ok(());
            }
            if skips_empty_message_expiry_sweeps()
                && !self.owner.has_expiring_messages()
                && self.writer.skip_empty_message_expiry_sweep()
            {
                self.message_expiry_scan = now_instant;
                self.message_expiry_observation = Some(now);
                self.scalars_moved();
                return Ok(());
            }
            now
        };
        // A refused request waits for a place of the lane, which the lane
        // signals; the next pass offers it again, unchanged.
        self.message_scan_left = false;
        match self.writer.try_send_control(ControlRequest::MessageExpiry {
            now,
            after,
            limit: MESSAGE_EXPIRY_PAGE_SIZE,
        }) {
            Ok(()) => {
                // An accepted request is progress: the direct store's
                // answer waits in its local queue, unsignalled.
                self.progress = self.progress.wrapping_add(1);
                self.message_expiry_request = Some((now, after));
                self.message_expiry_observation = Some(now);
                self.message_expiry_retry_attempts = 0;
                self.scalars_moved();
            }
            Err(TrySendError::Full(_)) => {
                self.message_expiry_blocked = true;
                self.scalars_moved();
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(Failure::plain("writer_control_disconnected"));
            }
        }
        Ok(())
    }
    fn emit_session_clock_anchor(&self) -> Result<(), Failure> {
        let reading = self.clock_anchor.reading;
        self.events
            .emit(
                "session_clock_anchor",
                json!({"details":{
                    "domain":hex_domain(reading.domain),"tick":reading.tick.to_string(),
                    "civil":reading.civil.to_string(),
                    "logical":self.clock_anchor.logical.to_string(),
                    "origin_status":self.clock.host().origin_status()
                }}),
            )
            .map_err(event_failure)
    }
    fn session_now(&self) -> Result<u64, Failure> {
        self.clock
            .now()
            .map(|now| now.logical)
            .map_err(|e| Failure::plain(e.code()))
    }

    fn closure_input(
        session: SessionId,
        generation: ConnectionGeneration,
        opened_by: Option<OperationId>,
        intent: CloseIntent,
    ) -> Option<Input> {
        let connection = ConnectionKey {
            session,
            generation,
        };
        if let Some(publish) = intent.will {
            return Some(Input::EndSessionWill {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
                publish,
            });
        }
        match intent.expiry {
            SessionExpiry::OnDisconnect => Some(Input::EndSession {
                connection,
                opened_by,
                reason: if intent.explicit {
                    SessionEndReason::Disconnect
                } else {
                    SessionEndReason::TransportLost
                },
            }),
            SessionExpiry::After(_) => Some(Input::DetachSession {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
            }),
            SessionExpiry::Never if intent.explicit => Some(Input::DetachSession {
                connection,
                opened_by,
                expiry: intent.expiry,
                observed_at: intent.observed_at,
            }),
            SessionExpiry::Never => None,
        }
    }

    /// Whether a stop leaves `end`, of a session whose expiry in the store is
    /// `stored`, to the next start: a stop commits only what the next start
    /// could not find out by itself.
    ///
    /// The next start publishes the Will of every session that still has one,
    /// then erases every session of zero expiry, as after a crash, and keeps
    /// every session that never expires (record 0034 for the Will). It
    /// cannot find the instant a finite interval counts from, an expiry the
    /// DISCONNECT changed, nor a Will the DISCONNECT cancelled. No successor
    /// can meet the session meanwhile: a stop opens none (`close_sessions`).
    fn left_to_the_next_start(&self, end: &Input, stored: SessionExpiry) -> bool {
        let expiry = match end {
            Input::EndSession { .. } => SessionExpiry::OnDisconnect,
            Input::DetachSession { expiry, .. }
            | Input::EndSessionWill {
                expiry,
                publish: true,
                ..
            } => *expiry,
            _ => return false,
        };
        self.stopping
            && expiry == stored
            && matches!(stored, SessionExpiry::OnDisconnect | SessionExpiry::Never)
    }

    /// The stop begins: of the ends that wait in the lifecycle queue, those
    /// `left_to_the_next_start` go. One already handed to the owner is
    /// committed. An expiry already due is too: where the next start does
    /// not recognise the clock, it goes on from the last instant committed,
    /// and the session would live again until its deadline comes once more.
    fn leave_waiting_ends(&mut self) {
        let mut lifecycle = std::mem::take(&mut self.lifecycle);
        lifecycle.withdraw_closes(|waiting| {
            waiting
                .client
                .as_ref()
                .and_then(|client| self.sessions.get(client.as_slice()))
                .filter(|held| Some(held.id) == waiting.session)
                .is_some_and(|held| self.left_to_the_next_start(&waiting.input, held.expiry))
        });
        self.lifecycle = lifecycle;
    }

    /// Whether a successor of the closing generation's Client Identifier
    /// waits until its close input `input` is taken into the lifecycle
    /// order (`ClosingGeneration::intent_queued`): an end, with or without
    /// a Will, and every detach but one that keeps an expiry of Never
    /// (`stored`). A finite interval, changed or not, gives the session an
    /// absolute deadline only when its detach is applied: before that,
    /// neither the owner nor the store knows that the session may already
    /// have expired, and a successor would resume it. A detach from Never
    /// to Never changes nothing a successor would resume: the successor may
    /// join an open's batch meanwhile.
    fn intent_gates_successor(input: &Input, stored: SessionExpiry) -> bool {
        match input {
            Input::EndSession { .. } | Input::EndSessionWill { .. } => true,
            Input::DetachSession { expiry, .. } => {
                !(*expiry == SessionExpiry::Never && stored == SessionExpiry::Never)
            }
            _ => true,
        }
    }

    /// One keyed wakeup per live detached session, at most
    /// `SESSION_EXPIRY_PER_TURN` due expiries queued per turn, earliest
    /// deadline first (`session_deadlines`).
    /// The periodic work scan and socket controls retain their own budgets.
    fn expire_sessions(&mut self) -> Result<(), Failure> {
        self.session_scan_left = false;
        self.session_deadlines.checkpoint_refused = false;
        if !self.expiry_timers.is_empty() {
            let now = self.session_now()?;
            let mut budget = SESSION_EXPIRY_PER_TURN;
            while let Some(session) = self.session_deadlines.due(now) {
                if budget == 0 {
                    // The next pass queues it: nothing else would.
                    self.session_scan_left = true;
                    break;
                }
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                self.session_deadlines.taken();
                let Some(timer) = self.expiry_timers.get_mut(&session) else {
                    continue;
                };
                let input = Input::ExpireSession {
                    guard: timer.guard,
                    detached: timer.detached,
                    now,
                };
                timer.queued = true;
                self.queue_expiry(input);
                budget -= 1;
            }
        }
        let used = self.anchor_is_used();
        if used
            && !self.anchor_used
            && let Some(due) = self.clock_now().checked_sub(CHECKPOINT_PERIOD)
        {
            // An anchor that nothing used is not late: it is due now.
            self.last_clock_checkpoint = self.last_clock_checkpoint.max(due);
        }
        self.anchor_used = used;
        if used
            && self
                .clock_now()
                .saturating_duration_since(self.last_clock_checkpoint)
                >= CHECKPOINT_PERIOD
        {
            if self.clock_checkpoint.is_none()
                && self
                    .clock_checkpoint_deferred
                    .get()
                    .is_none_or(|at| self.clock_now() >= at)
            {
                let reading = self.read_clocks()?;
                self.submit_checkpoint(reading)?;
            }
            if self
                .clock_now()
                .saturating_duration_since(self.last_clock_checkpoint)
                > CHECKPOINT_LATE
                && !self.checkpoint_degraded
            {
                self.checkpoint_degraded = true;
                self.events.emit("session_clock_degraded", json!({
                    "details": {
                        "code": "checkpoint_late",
                        "age_ms": crate::mono::since(self.last_clock_checkpoint).as_millis().to_string(),
                    },
                })).map_err(event_failure)?;
            }
        }
        // A deferred checkpoint is still asked for: its attempts, as many as
        // the store refuses, are not recorded one by one.
        let inventory = (
            self.expiry_timers.len(),
            self.clock_checkpoint.is_some() || self.clock_checkpoint_deferred.get().is_some(),
        );
        if self.last_expiry_inventory != Some(inventory) {
            self.events
                .emit(
                    "expiry_inventory",
                    json!({
                        "details": {
                            "finite_timers": inventory.0,
                            "checkpoint_inflight": inventory.1,
                            "queued": self.lifecycle.expiries_waiting(),
                            "period_ms": 30000,
                        },
                    }),
                )
                .map_err(event_failure)?;
            self.last_expiry_inventory = Some(inventory);
        }
        Ok(())
    }

    /// One pass over every source, in the fixed order of the reactor, at
    /// `now`, read once by the caller for the whole pass: the served loop
    /// reuses it for its own interval checks.
    fn turn_at(&mut self, now: Instant) -> Result<(), Failure> {
        self.pass_now = Some(now);
        let before = self.progress;
        let turned = self.turn_from(now).and_then(|()| self.counters_at(now));
        if self.alive_due.get().is_some_and(|due| now >= due) {
            self.alive_due.set(self.manager.alive(now));
        }
        self.pass_now = None;
        if self.progress != before {
            self.forget_refusals();
        }
        turned
    }

    /// The clients are served from now on: the service manager is told, and
    /// told that the run is alive until it stops.
    fn serves(&mut self, manager: &ServiceManager) {
        manager.ready();
        self.manager = manager.clone();
        if let StoreHandle::Direct(direct) = &mut self.writer {
            direct.manager = manager.clone();
        }
        self.alive_due.set(manager.alive(crate::mono::now()));
    }

    /// The counters summary after a pass at `now`: owed from the first
    /// pass that finds a count unwritten, whichever thread made it (its
    /// announcement signalled this coordinator, `events::Tallies`); written
    /// when due; owed again only if a count was made since its drain.
    fn counters_at(&mut self, now: Instant) -> Result<(), Failure> {
        if self.counters_due.get().is_none() && self.events.tallies_dirty() {
            self.counters_due.defer(now, now + COUNTERS_INTERVAL);
        }
        if self.counters_due.get().is_some_and(|due| now >= due) {
            self.local_tallies.add_into_shared();
            self.events.flush_tallies().map_err(event_failure)?;
            // A count made between the drain's clear and its take of that
            // counter is written by this flush, yet its announcement raised
            // `dirty`: one more summary is owed, finds nothing and writes no
            // record; nothing is owed after it. Accepted: one redundant
            // deadline per such race, never a count left unwritten.
            if self.events.tallies_dirty() {
                self.counters_due.defer(now, now + COUNTERS_INTERVAL);
            } else {
                self.counters_due.set(None);
            }
        }
        Ok(())
    }

    /// The journal, with this coordinator's fast counts kept local.
    #[inline]
    fn counted(&self) -> crate::events::Counted<'_> {
        self.events.counted(&self.local_tallies)
    }

    /// Tests: `counted`.
    #[cfg(test)]
    pub(crate) fn counted_for_test(&self) -> crate::events::Counted<'_> {
        self.counted()
    }

    /// The clock reading of the pass in progress, or a fresh one outside a
    /// pass. A check that uses it is at most one pass late.
    #[inline]
    fn clock_now(&self) -> Instant {
        self.pass_now.unwrap_or_else(crate::mono::now)
    }

    fn turn_from(&mut self, now: Instant) -> Result<(), Failure> {
        // However many lanes the turn serves, each reactor thread is woken
        // once, when the turn ends.
        let _wakes = net::hold_wakes();
        if now.saturating_duration_since(self.last_message_clock_sync) >= IDLE_TICK {
            self.message_clock_needed = true;
        }
        // Before any channel, reload, outbox effect or input is read: every
        // CONNECT past its budget at `now` is decided here, whatever the
        // steps below and the drains nested in them would have read for it.
        // Its deadline is in the index, so with no entry due nothing is.
        // Tests check, by a scan of every connection on every turn, that a
        // guard saying nothing is due is right.
        let any_due = self.peer_deadlines.earliest().is_some_and(|at| at <= now);
        if any_due {
            self.expire_overdue_connects(now)?;
            // Once every CONNECT past its budget is decided: none of them
            // takes the place another gave back.
            self.promote_checks_owed()?;
        } else {
            #[cfg(test)]
            self.assert_no_connect_overdue(now);
        }
        self.writer_results()?;
        if self.shards.is_some() {
            self.drain_shard_notices()?;
        }
        // No password check queued since the lane was last read: nothing is
        // on it that would serve a CONNECT, or fill it.
        if self.auth.lane_due() {
            self.drain_auth_results()?;
        }
        self.answer_signals()?;
        self.promote_checks_owed()?;
        if !self.owner.outbox_is_empty() {
            self.dispatch()?;
        }
        #[cfg(feature = "model-trace")]
        self.trace_head();
        #[cfg(test)]
        if let Some(hook) = self.reload.test_mid_pass {
            hook(self);
        }
        if self.reload.event.is_some() {
            self.reload_progress(now)?;
        }
        #[cfg(feature = "model-trace")]
        self.trace_step();
        self.connections_at(now)?;
        self.discover_work_at(now);
        self.drain_pending_work();
        self.sys_topics_at(now)?;
        self.expire_messages_at(now)?;
        self.expire_sessions()?;
        self.due_deadlines_at(now)?;
        #[cfg(feature = "test-hooks")]
        self.controls()?;
        self.drain_inputs()?;
        self.drain_pending_work();
        self.dispatch()?;
        // The pass closed a connection whose check had a place in the pool:
        // nothing else would tell the coordinator, once it sleeps, that the
        // place is free.
        while self.auth.promote_needed() {
            self.promote_checks()?;
            self.drain_inputs()?;
            self.drain_pending_work();
            self.dispatch()?;
        }
        self.writer.on_timer(now);
        self.settle_peer_deadlines(now);
        #[cfg(test)]
        self.assert_closing_abandoned();
        if !self.session_deadlines.at_rest() {
            self.session_deadlines.settle(&self.clock, &self.wake);
            if let Some(fallback) = self.session_deadlines.fallback_changed(&self.clock) {
                self.report_timer_fallback(fallback)?;
            }
        }
        Ok(())
    }

    /// Journals that the wait entered the boot-time timer's fallback, for
    /// its cause, or left it (`TIMER_FALLBACK_RECHECK`).
    #[cold]
    fn report_timer_fallback(
        &self,
        fallback: Option<session_deadlines::Fallback>,
    ) -> Result<(), Failure> {
        let details = match fallback {
            Some(cause) => json!({"state": "entered", "cause": cause.code()}),
            None => json!({"state": "left"}),
        };
        self.events
            .emit("session_timer_fallback", json!({ "details": details }))
            .map_err(event_failure)
    }

    /// Ends a pass's work on the connections' deadlines: arms those owed
    /// by the connections the pass left pending (whatever changed a
    /// connection's state after its visit lists it there: a close begun,
    /// a credit awaited, a publication deferred, a grace entered), then
    /// revalidates the entries past. The wait that follows a pass settles
    /// the earliest entry first (`settle_wait`).
    fn settle_peer_deadlines(&mut self, now: Instant) {
        #[cfg(test)]
        SETTLE_WALKED.with(|walked| walked.set(walked.get() + self.pending_peers.slots() as u64));
        for generation in self.pending_peers.iter() {
            if let Some(peer) = self.peers.get_mut(generation) {
                self.peer_deadlines
                    .arm(*generation, peer, self.started, self.progress_at);
            }
        }
        self.peer_deadlines
            .prune(now, &mut self.peers, self.started, self.progress_at);
    }

    /// Before a wait after a pass at `now`: the earliest connection
    /// deadline is settled, exact or less than a cell of `SETTLE_GRID`
    /// early, so that the wait ends at its instant or within its cell, not
    /// at an older one that activity has moved a cell or more
    /// (`PeerDeadlines::settle`). A wait that ends early within the cell
    /// finds nothing due and moves the entry to its instant.
    pub(super) fn settle_wait(&mut self, now: Instant) {
        self.peer_deadlines
            .settle(now, &mut self.peers, self.started, self.progress_at);
    }

    /// A delivery shard's notice that a connection must close: its
    /// refusal first when it has one and the output takes it, then the
    /// closing flush; after what the transport decoded when the output
    /// lane has ended (`transport_ended`); at once otherwise.
    fn shard_close(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
        disconnect_reason: Option<u8>,
        transport_ended: bool,
    ) -> Result<(), Failure> {
        self.progress = self.progress.wrapping_add(1);
        // A close the broker decides for its own reason: what the transport
        // decoded before comes first (its notice is written only then).
        if !transport_ended && (broker_own_close(code) || code == "session_taken_over") {
            match self.take_up_decoded_prefix(generation)? {
                PrefixOutcome::Nothing => {}
                PrefixOutcome::Read => return Ok(()),
                PrefixOutcome::Latched(decision) => {
                    self.drain_inputs()?;
                    return self.close(generation, decision.code());
                }
            }
        }
        let mut flushing = false;
        if let Some(reason) = disconnect_reason
            && let Some(peer) = self.peers.get_mut(&generation)
            && peer.connected
            && peer.version == Some(Version::V5)
            && peer.closing().is_none()
        {
            let bytes = codec::disconnect_reason(reason);
            if bytes.len() <= peer.max_packet_bytes()
                && peer
                    .io
                    .try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                flushing = true;
            }
        }
        if flushing {
            self.begin_closing_flush(generation, code)?;
        } else if transport_ended {
            self.close_at_transport_end(generation, code)?;
        } else {
            self.close(generation, code)?;
        }

        Ok(())
    }

    fn drain_shard_notices(&mut self) -> Result<(), Failure> {
        let mut notices = std::mem::take(&mut self.shard_notices);
        notices.clear();
        let drain_res = if let Some(shards) = self.shards.as_mut() {
            shards.drain_notices(&mut notices)
        } else {
            Ok(())
        };
        let apply_res = (|| -> Result<(), Failure> {
            for notice in notices.drain(..) {
                match notice {
                    crate::delivery_shard::ShardToCoord::CloseConnection {
                        generation,
                        code,
                        disconnect_reason,
                        transport_ended,
                    } => {
                        self.shard_close(generation, code, disconnect_reason, transport_ended)?;
                    }
                    crate::delivery_shard::ShardToCoord::ReplayRoom { session } => {
                        self.owner.replay_room_given(session);
                        self.ask_replay_page(session);
                    }
                    crate::delivery_shard::ShardToCoord::Fatal(err) => return Err(err),
                }
            }
            Ok(())
        })();
        self.shard_notices = notices;
        drain_res.and(apply_res)
    }

    /// Attaches the sessions whose CONNACK is queued to their shards. A
    /// connection that cannot be attached is closed with the reason: left
    /// open, it would get no delivery and nothing would say why.
    fn attach_ready_shards(&mut self, ready: &[ConnectionKey]) -> Result<(), Failure> {
        if ready.is_empty() || self.shards.is_none() {
            return Ok(());
        }
        for &connection in ready {
            let pending_inline = self
                .owner
                .pending_delegated_inline_count(connection.session);
            let Some(peer) = self.peers.get(&connection.generation) else {
                continue;
            };
            if peer.closing().is_some() {
                continue;
            }
            let (Some(revision), Some(reader)) = (
                self.session_revisions.get(&connection.session).copied(),
                self.owner.session_reader(connection.session),
            ) else {
                self.close_decided(connection.generation, "shard_attach_without_revision")?;
                continue;
            };
            let version = peer.version.unwrap_or_default();
            let bridge = peer.bridge;
            let receive_maximum = peer.receive_maximum;
            let max_packet = peer.max_packet;
            let outgoing = peer.io.outgoing_handle();
            if let Some(shards) = self.shards.as_mut() {
                let route = shards.route_for(connection);
                if !peer.io.install_shard_route(route) {
                    self.close_decided(connection.generation, "shard_attached_twice")?;
                    continue;
                }
                self.owner.shard_attached(connection);
                shards.attach_session(
                    connection.session,
                    reader,
                    revision,
                    connection.generation,
                    receive_maximum,
                    max_packet,
                    version,
                    bridge,
                    outgoing,
                    pending_inline,
                    self.owner.stored_qos0_open(connection.session),
                );
                if let Some(most_left) = self.owner.take_replay_room_request(connection.session) {
                    shards.request_replay_room(connection.session, most_left);
                }
            }
            self.ask_replay_page(connection.session);
        }
        Ok(())
    }

    /// `settled` but for the peers listed as pending: in the single-owner
    /// mode they are visited on the next pass, at most `DEFERRED_WAIT`
    /// later.
    pub(super) fn settled_but_peers(&self) -> bool {
        self.settled_core()
    }

    /// Whether the pass that just ran left nothing that only another pass
    /// would find. The served loop then waits at once instead of making a
    /// pass that confirms idleness: whatever a producer publishes after its
    /// source was read sets the wake's `pending` flag, which `Wake::wait`
    /// consumes under its lock (model `MWake`), so the wait returns at once.
    /// What no producer announces must be absent: the core's input queues
    /// and retries, queued work, the outbox and retained output, answers of
    /// the direct store, peers with unread input or pending work (a per-peer
    /// budget leaves them in `pending_peers`), pending will connects and the
    /// stale-frame sweep. A threaded writer, delivery shards, unit tests
    /// (whose std-channel peers are polled every pass) and file-polled test
    /// controls keep the confirming pass. Wall-clock work is bounded by
    /// `idle_wait`, as after an idle pass.
    fn settled(&self) -> bool {
        self.pending_peers.is_empty() && self.settled_core()
    }

    fn settled_core(&self) -> bool {
        #[cfg(feature = "test-hooks")]
        if self.hooks.directory.is_some() {
            return false;
        }
        #[cfg(test)]
        if !SETTLES_IN_TESTS.with(std::cell::Cell::get) {
            return false;
        }
        // A parked input whose release has not come is no work: the step
        // or the producer that releases it signals (`lane::Releases`).
        self.shards.is_none()
            && !self.writer.results_pending()
            && self.selectable(&self.inputs) == 0
            && self.inputs_released_aside() == 0
            && self.selectable(&self.ack_inputs) == 0
            && self.control_inputs.is_empty()
            && self.closing_inputs.is_empty()
            && self.terminal_inputs.is_empty()
            && self.lifecycle.is_empty()
            && self.message_expiry_input.is_none()
            && !self.reload_immediate_work()
            && self.deferred_retries == 0
            && self.deferred_packets() == 0
            && self.pending_work.is_empty()
            && self.will_connects.is_empty()
            && self.owner.outbox_is_empty()
            && self.retained_output.is_empty()
    }

    /// How the pass that just ran ends (model `MDeadlineWait`, repaired
    /// decision). Another pass at once while something is runnable: a
    /// productive pass that left work, an expiry scan that can go on (no
    /// producer announces it), or an input no attempt refused since the
    /// last productive pass (a budget of the drain left it untried, or it
    /// was queued after the drain). Otherwise a wait that a signal ends:
    /// every input left was refused for a resource whose release signals
    /// the coordinator's `Wake` (`WaitFor`, the first such remainder
    /// named), or nothing is left (`WaitUntil`); the earliest core
    /// deadline bounds both, and so does the tick or the boot-time timer's
    /// fallback (`tick_bound`). `idle`: the pass
    /// made no progress; `now` is its clock reading.
    #[cfg(test)]
    pub(super) fn after_pass(&self, idle: bool, accepts_drained: bool, now: Instant) -> PassEnd {
        if let Some(runnable) = self.pass_runnable(idle, accepts_drained) {
            return PassEnd::Again(runnable);
        }
        let until = self.wait_end(now);
        match self.remainder() {
            Some(blocked) => PassEnd::WaitFor(blocked, until),
            None => PassEnd::WaitUntil(until),
        }
    }

    /// `after_pass` for the served loop, which then waits: what is
    /// runnable is decided once, and a pass that waits first settles the
    /// earliest connection deadline (`settle_wait`). Its wait carries no
    /// remainder: only the tests of the decision name one (`after_pass`),
    /// and a wait for a resource and a wait for nothing both end at the
    /// same signal or instant.
    pub(super) fn end_pass(&mut self, idle: bool, accepts_drained: bool, now: Instant) -> PassEnd {
        if let Some(runnable) = self.pass_runnable(idle, accepts_drained) {
            return PassEnd::Again(runnable);
        }
        if self.wide_line_moves() || self.tell_if_room_waits() {
            return PassEnd::Again(Runnable::Progress);
        }
        self.settle_wait(now);
        PassEnd::WaitUntil(self.wait_end(now))
    }

    /// Before a wait: tells the transports whether something waits for what a
    /// written message gives back. Its report ends the wait only then
    /// (`net::WriteReport::Room`). Returns whether one may have come before
    /// they were told, for another pass.
    ///
    /// It gives back two things: the bytes of its content, which a read of
    /// stored messages waits for, and its place among `frames`, which an
    /// effect waits for in the box or in `retained_output`. An input that the
    /// core refused waits for one of these effects, or for something else.
    pub(super) fn tell_if_room_waits(&mut self) -> bool {
        let wanted = self.owner.reads_may_wait()
            || !self.owner.outbox_is_empty()
            || !self.retained_output.is_empty();
        let told = std::mem::replace(&mut self.room_wanted, wanted);
        told != wanted && self.ready_peers.want_room(wanted) && wanted
    }

    /// How a pass of the served loop ends (`runtime/start.rs`; the
    /// replay's coordinator makes the same decision): a signal raised
    /// during the pass would end the wait at once (`Wake::wait_until`
    /// consumes it first), so it is consumed here, whatever the pass left,
    /// and the next pass follows without the wait's decision and bound
    /// (`None`); otherwise `end_pass`.
    #[inline]
    pub(super) fn served_end(
        &mut self,
        idle: bool,
        accepts_drained: bool,
        now: Instant,
    ) -> Option<PassEnd> {
        if self.wake.take_pending() {
            #[cfg(feature = "model-trace")]
            self.trace_drain(now, None);
            return None;
        }
        let end = self.end_pass(idle, accepts_drained, now);
        #[cfg(feature = "model-trace")]
        self.trace_drain(now, Some(&end));
        Some(end)
    }

    /// The bound of the wait after a pass at `now` that leaves nothing
    /// runnable (`after_pass`), with its oracles in a test build.
    #[inline]
    fn wait_end(&self, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        self.check_peer_deadlines(now);
        #[cfg(test)]
        self.check_session_deadlines(now);
        let until = self.wait_bound(now);
        #[cfg(test)]
        self.check_scalar_deadlines(now, until);
        #[cfg(test)]
        if !self.ticked() {
            let bound = match (self.tick_obligation(), until) {
                (Some(obligation), _) => obligation,
                (None, Some(_)) => "deadline",
                (None, None) => "signal",
            };
            WAIT_BOUNDS.with(|bounds| *bounds.borrow_mut().entry(bound).or_default() += 1);
        }
        until
    }

    /// What ends a pass in another pass at once (`after_pass`), decided
    /// without the wait's bound, which only a pass that waits needs.
    #[inline]
    pub(super) fn pass_runnable(&self, idle: bool, accepts_drained: bool) -> Option<Runnable> {
        if self.message_scan_left || self.session_scan_left || self.reload_immediate_work() {
            return Some(Runnable::ScanLeft);
        }
        if !idle && !(accepts_drained && self.settled()) {
            return Some(Runnable::Progress);
        }
        if self.untried_inputs() != 0 {
            return Some(Runnable::Untried);
        }
        None
    }

    /// The inputs of the core's lanes a pass would take: none of them may
    /// be left after a pass that made no progress unless an attempt since
    /// the last productive pass, or since it was queued, refused it (each
    /// lane counts its own refusals, `lane::Lane`). A close behind an older
    /// input of its connection is refused by that input. The deferred
    /// packets wait for a retry their release grants.
    fn untried_inputs(&self) -> usize {
        self.selectable(&self.inputs)
            + self.selectable(&self.ack_inputs)
            + self.inputs_released_aside()
            + self.control_inputs.untried()
            + self.closing_inputs.untried()
            + self.terminal_inputs.untried()
            + self.lifecycle_untried()
            + usize::from(self.message_expiry_input.is_some() && !self.message_expiry_refused)
            + self.deferred_retries.min(self.deferred_inputs.len())
    }

    /// Every input of the core's lanes, tried or not.
    #[cfg(test)]
    fn queued_inputs(&self) -> usize {
        self.inputs.total()
            + self.ack_inputs.len()
            + self.control_inputs.len()
            + self.closing_inputs.len()
            + self.terminal_inputs.len()
            + self.lifecycle.len()
            + usize::from(self.message_expiry_input.is_some())
    }

    /// The control inputs that may still be queued. The bound applies to
    /// the inputs no attempt refused: one the core refused waits for a
    /// release, which may be an answer of the store (receipt collection,
    /// a lifecycle result) read into this same lane, so refused inputs
    /// never keep that answer out. They are bounded by their producers
    /// (one maintenance, one Will discovery, the lifecycle requests in
    /// flight, one collection, the timers).
    ///
    /// The answers of the store are not counted: each holds the room its
    /// permit reserved (`answer_permits`).
    fn control_room(&self) -> usize {
        let untried = self
            .control_inputs
            .iter()
            .take(self.control_inputs.untried())
            .filter(|input| !Self::control_answer(input))
            .count();
        crate::writer::CONTROL_QUEUE.saturating_sub(untried)
    }

    /// Whether `input` of the control lane is an answer of the store.
    fn control_answer(input: &Input) -> bool {
        matches!(
            input,
            Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
        )
    }

    /// Queues an answer of the store in the control lane with its permit.
    /// An answer read without one is a repetition (only a test or a
    /// duplication hook makes one): identical to an answer the lane holds,
    /// it is discarded, that one reaching the owner; otherwise it takes a
    /// permit of the bounded duplicate pool, and the run stops when none is
    /// left rather than stop reading the lane or grow it without bound.
    fn retain_answer(
        &mut self,
        input: Input,
        mut permit: crate::writer::ReplyPermit,
    ) -> Result<(), Failure> {
        let effect = match &input {
            Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. } => *effect,
            _ => unreachable!("an answer of the store"),
        };
        if permit.pool().is_none() {
            if self.control_inputs.iter().any(|queued| *queued == input) {
                return Ok(());
            }
            permit = self
                .reply_pools
                .take(crate::writer::permits::Pool::Duplicate, None)
                .ok_or_else(|| Failure::plain("control_duplicate_budget"))?;
        }
        permit.advance(crate::writer::permits::Stage::Input);
        self.control_inputs.push_back(input);
        self.answer_permits.push((effect, permit));
        Ok(())
    }

    /// The disposition of the answer of `effect` (applied, absorbed or
    /// discarded): one of its permits returns, a duplicate's first.
    /// A business answer was disposed of while an input waited for its
    /// room (`reply_room_waits`): the inputs handed back for want of it are
    /// taken up again, in their lanes, and the deferred packets walked.
    #[cold]
    fn reply_room_returned(&mut self) -> Result<(), Failure> {
        self.reply_room_waits = false;
        self.control_inputs.forget_refusals();
        self.closes_may_settle();
        self.terminal_inputs.forget_refusals();
        self.lifecycle.clear_latch();
        self.retry_deferred();
        self.releases.resource("business answer disposed")
    }

    fn dispose_answer(&mut self, effect: EffectId) -> Result<(), Failure> {
        let mut found = None;
        for (index, (id, permit)) in self.answer_permits.iter().enumerate() {
            if *id == effect {
                let duplicate = permit.pool() == Some(crate::writer::permits::Pool::Duplicate);
                if found.is_none() || duplicate {
                    found = Some(index);
                }
                if duplicate {
                    break;
                }
            }
        }
        if let Some(index) = found {
            let (_, permit) = self.answer_permits.swap_remove(index);
            let pool = permit.pool();
            drop(permit);
            // The room of a resolution's answer: the deadlines handed back
            // for want of it are taken up again.
            if pool == Some(crate::writer::permits::Pool::Resolve) {
                self.control_inputs.forget_refusals();
            }
            // The room of a lifecycle `Persist`'s answer, returned
            // here or (a terminal resolution's) to the lifecycle credits at
            // its read: the inputs handed back for want of it are taken up
            // again, in their lanes (a close in the
            // closing lane, a deadline or a lifecycle answer in the control
            // lane); a lifecycle operation refused is planned again.
            if self.lifecycle_room_waits
                && matches!(
                    pool,
                    Some(
                        crate::writer::permits::Pool::Persist
                            | crate::writer::permits::Pool::Resolve
                    )
                )
            {
                self.lifecycle_room_waits = false;
                self.control_inputs.forget_refusals();
                self.closes_may_settle();
                self.lifecycle.clear_latch();
                self.releases.resource("lifecycle answer disposed")?;
            }
        }
        Ok(())
    }

    /// The pool of the permit the disposition of the answer of `effect`
    /// returns (`dispose_answer`): a duplicate's first.
    fn disposed_pool(&self, effect: EffectId) -> Option<crate::writer::permits::Pool> {
        let mut found = None;
        for (id, permit) in &self.answer_permits {
            if *id == effect {
                let pool = permit.pool();
                if pool == Some(crate::writer::permits::Pool::Duplicate) {
                    return pool;
                }
                found = found.or(pool);
            }
        }
        found
    }

    /// The room for the `Persist`s of lifecycle operations the core may
    /// emit in the step of `input` (`Owner::set_persist_room`):
    /// the free Persist permits and lifecycle credits, the smaller, with
    /// the permit the step returns if it disposes of a `Persist`'s answer
    /// (`answer`): a follow-up of that answer reuses it, dispatched after
    /// the disposition.
    fn persist_room(&self, answer: Option<EffectId>) -> mqttiumd_core::owner::PersistRoom {
        use crate::writer::permits::Pool;
        let own = answer.is_some_and(|effect| self.disposed_pool(effect) == Some(Pool::Persist));
        let permits = self.reply_pools.free(Pool::Persist) + usize::from(own);
        let credits = LIFECYCLE_IN_FLIGHT.saturating_sub(self.lifecycle_inflight.len());
        mqttiumd_core::owner::PersistRoom {
            free: permits.min(credits),
        }
    }

    /// Whether a deferred `input` is one that waits for the live operations
    /// that change the routes: a SUBSCRIBE, an UNSUBSCRIBE, a PUBLISH that is given
    /// to the store (not one at QoS 0 without RETAIN), the page of a Will, or
    /// the deadline at which a fenced retained PUBLISH or a fenced session end
    /// goes again (no other is deferred, `requeue_needing_capacity`).
    fn is_route_packet(input: &Input) -> bool {
        match input {
            Input::Deadline { .. } | Input::WillPage { .. } => true,
            Input::Packet { packet, .. } => match packet {
                InboundPacket::Publish { qos, retain, .. } => *qos != Qos::AtMostOnce || *retain,
                InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. } => true,
                _ => false,
            },
            _ => false,
        }
    }
    fn is_subscription_change(input: &Input) -> bool {
        matches!(
            input,
            Input::Packet {
                packet: InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. },
                ..
            }
        )
    }
    /// Whether what is to be tried next lets the lifecycle operations that
    /// may go do so before it.
    ///
    /// A subscription change does so until one of them that changes the routes
    /// has gone. No such operation starts beside the changes in flight, and no
    /// change joins these once it waits (`lifecycle_plan`); but those of the
    /// line would follow at once, and clients that subscribe without pause would
    /// hold it for ever. So the first change of the next group gives way to one
    /// group of these operations, and goes after it, with the changes behind it:
    /// no other operation that changes the routes joins that group.
    ///
    /// The read of the Wills does so each time: the page that it brings
    /// holds the operations that come meanwhile, and would hold these too.
    fn head_lets_others_go(&self) -> bool {
        self.deferred_retries > 0
            && match self.deferred_inputs.front() {
                Some(Input::DiscoverWills) => true,
                Some(head) => {
                    !self.others_went
                        && Self::is_subscription_change(head)
                        && self.owner.changes_in_flight() == ChangesInFlight::None
                }
                None => false,
            }
    }
    /// Whether the subscription change that is to be tried next still waits for
    /// an operation that changes the routes, which waits itself for the live
    /// ones: their answers bring the retry back. If none is live, something
    /// else holds that operation, and the change does not wait for it.
    fn gives_way_to_live(&self) -> bool {
        self.head_lets_others_go()
            && (self.deferred_inputs.front()).is_some_and(Self::is_subscription_change)
            && self.owner.lifecycle_count() != 0
            && !self.owner.lifecycle_mutates_routes()
            && self.lifecycle.route_change_waits(
                &self.owner,
                &self.lifecycle_external(),
                self.session_now().ok(),
                LIFECYCLE_LIMITS,
            )
    }
    /// Whether a packet that waits holds back the operations that change the
    /// routes, once one of them is live: unless what goes next lets them go
    /// first.
    fn route_packet_holds_lifecycle(&self) -> bool {
        self.route_admission_deferred() && !self.head_lets_others_go()
    }
    /// Whether a deferred packet may wait for the live operations that change
    /// the routes: a PUBLISH, SUBSCRIBE or UNSUBSCRIBE, or the page of a Will
    /// (ADR 0069, the drain barrier). One deferred for another reason
    /// raises the barrier too: with the store full, one always waits, for a
    /// place, and it waits for these operations as soon as it has one. Read
    /// from the count kept where packets are deferred and taken back.
    fn route_admission_deferred(&self) -> bool {
        #[cfg(test)]
        assert_eq!(
            self.deferred_route_packets,
            self.deferred_inputs
                .iter()
                .filter(|input| Self::is_route_packet(input))
                .count(),
            "deferred_route_packets_out_of_step"
        );
        self.deferred_route_packets != 0
    }
    /// The answers the writer's business lane can still admit
    /// (`Owner::set_reply_room`): its reply storage (`WRITER_INPUTS`) less
    /// the pages' share (`page_quota`, reserved whole without delivery
    /// shards; the reads in flight with them), the Will read in flight, the
    /// business requests in flight and the answers queued. Plain reads of
    /// counts the coordinator keeps: no walk.
    #[inline]
    fn reply_room(&self) -> usize {
        // An answer a test holds back from its lane keeps its charge
        // until it is put back and disposed of.
        #[cfg(test)]
        let held = self
            .held_results
            .iter()
            .filter(|input| matches!(input, Input::StoreResult { .. } | Input::WillPage { .. }))
            .count();
        #[cfg(not(test))]
        let held = 0;
        WRITER_INPUTS.saturating_sub(
            self.writer_pending
                + held
                + usize::from(self.will_page_waits())
                + reply_storage_taken()
                + self.inputs.replies(),
        )
    }

    /// Whether the page of a Will waits in `deferred_inputs`, where it
    /// keeps the room of an answer (`defer_will_page`).
    fn will_page_waits(&self) -> bool {
        matches!(self.deferred_inputs.front(), Some(Input::WillPage { .. }))
    }

    /// What `writer_pending` keeps, recomputed from its sources.
    fn writer_pending_now(&self) -> usize {
        writer_pending_of(
            self.shards.is_some(),
            self.limits.in_flight,
            self.work_reads.len(),
            self.inflight.len(),
            self.will_reads.is_some(),
        )
    }

    /// The kept count of the answers owed outside the queues equals its
    /// recomputation (test builds, before every step).
    #[cfg(test)]
    fn check_writer_pending(&self) {
        assert_eq!(
            self.writer_pending,
            self.writer_pending_now(),
            "writer_pending_out_of_step"
        );
    }

    /// Installs or removes the delivery shards: the pages' share of the
    /// reply room changes with them (`writer_pending`).
    pub(super) fn set_shards(&mut self, shards: Option<crate::delivery_shard::ShardPool>) {
        self.shards = shards;
        self.writer_pending = self.writer_pending_now();
    }

    /// Replaces the limits (tests): the messages of the clients in flight
    /// follow the in-flight limit.
    #[cfg(test)]
    pub(super) fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
        self.owner
            .set_messages_in_flight(limits.in_flight - limits.in_flight / 8);
        self.set_in_flight_limit(limits.in_flight);
    }

    /// Sets the in-flight limit alone (tests): the pages' share of the reply
    /// room follows it (`writer_pending`).
    #[cfg(test)]
    pub(super) fn set_in_flight_limit(&mut self, in_flight: usize) {
        self.limits.in_flight = in_flight;
        self.business_reserve = self.limits.control_reserve();
        self.writer_pending = self.writer_pending_now();
    }

    /// Takes the delivery shards out (`set_shards`).
    pub(super) fn take_shards(&mut self) -> Option<crate::delivery_shard::ShardPool> {
        let shards = self.shards.take();
        self.writer_pending = self.writer_pending_now();
        shards
    }

    /// Whether the step of `input`, unless it is an answer of the store
    /// that holds a reply permit, may emit a lifecycle `Persist`.
    fn may_persist_lifecycle(input: &Input) -> bool {
        matches!(
            input,
            Input::OpenSession { .. }
                | Input::OpenSessionAt { .. }
                | Input::OpenSessionWillAt { .. }
                | Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ExpireSession { .. }
                | Input::RevokeSession { .. }
                | Input::ConnectionClosed { .. }
                | Input::Deadline { .. }
        )
    }

    /// The conservation of the reply permits, checked at a read, a refusal,
    /// a retry and a disposition: per pool, the permits free, in requests,
    /// in answers and held by inputs make its total; the inputs' permits
    /// are those of `answer_permits`, and each names an answer still queued
    /// (control or ordinary lane, or held by a test). Tests.
    #[cfg(test)]
    pub(super) fn check_reply_permits(&self, at: &str) {
        use crate::writer::permits::Pool;
        let pools = &self.reply_pools;
        for pool in Pool::ALL {
            let (free, [requests, replies, inputs]) = pools.counts(pool);
            assert_eq!(
                free + requests + replies + inputs,
                pool.total(),
                "{at}: {pool:?} permits: {free} free, {requests} in requests, {replies} in answers, {inputs} held by inputs"
            );
            if pool == Pool::Page {
                continue;
            }
            let listed = self
                .answer_permits
                .iter()
                .filter(|(_, permit)| permit.pool() == Some(pool))
                .count();
            assert_eq!(
                listed, inputs,
                "{at}: {pool:?} permits held by inputs: {inputs}, listed {listed}"
            );
        }
        let answer_of = |input: &Input| match input {
            Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. } => {
                Some(*effect)
            }
            _ => None,
        };
        for (effect, _) in &self.answer_permits {
            let held = self
                .answer_permits
                .iter()
                .filter(|(id, _)| id == effect)
                .count();
            let queued = self
                .control_inputs
                .iter()
                .chain(self.inputs.all())
                .chain(self.held_results.iter())
                .filter(|input| answer_of(input) == Some(*effect))
                .count();
            assert!(
                queued >= held,
                "{at}: {held} permits for the answer of {effect:?}, {queued} queued"
            );
        }
        self.check_page_permits(at);
    }

    /// The conservation of the page permits (K = 0), checked at each
    /// transition of a read of stored work (planning, dispatch, receipt,
    /// park, disposition) and with the other pools: the permits free and
    /// held make the pool's total; the coordinator lists each one held
    /// (`page_permits`), no more than `page_quota` of them unless a test
    /// lowered the limit meanwhile; a permit before its page names one
    /// read, in the core's outbox or at the writer; a permit at its page
    /// names one page, queued or parked; and every such read and page
    /// holds one. Tests.
    #[cfg(test)]
    pub(super) fn check_page_permits(&self, at: &str) {
        use crate::writer::permits::{Pool, Stage};
        if self.shards.is_some() {
            return;
        }
        let (free, [requests, replies, inputs]) = self.reply_pools.counts(Pool::Page);
        assert_eq!(
            free + requests + replies + inputs,
            Pool::Page.total(),
            "{at}: page permits: {free} free, {requests} before their page, {replies} in answers, {inputs} at their page"
        );
        assert_eq!(
            requests + replies + inputs,
            self.page_permits.len(),
            "{at}: page permits held {}, listed {}",
            requests + replies + inputs,
            self.page_permits.len()
        );
        let outbox: Vec<EffectId> = self
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWork { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id)
            .collect();
        #[cfg(feature = "test-hooks")]
        let held: Vec<EffectId> = self
            .deferred_work
            .iter()
            .filter_map(|response| match response {
                Response::Work { effect, .. } => Some(*effect),
                _ => None,
            })
            .collect();
        #[cfg(not(feature = "test-hooks"))]
        let held: Vec<EffectId> = Vec::new();
        let pages: Vec<EffectId> = self
            .inputs
            .all()
            .chain(self.deferred_inputs.iter())
            .chain(self.held_results.iter())
            .filter_map(|input| match input {
                Input::WorkPage { effect, .. } => Some(*effect),
                _ => None,
            })
            .collect();
        for (effect, permit) in self.page_permits.iter() {
            // A page a test holds back is still correlated with its read.
            let reads = outbox.iter().filter(|id| **id == effect).count()
                + usize::from(self.work_reads.contains_key(&effect) || held.contains(&effect));
            let queued = pages.iter().filter(|id| **id == effect).count();
            match permit.stage() {
                Some(Stage::Request) => assert!(
                    reads == 1 && queued == 0,
                    "{at}: the permit of the read {effect:?} names {reads} reads and {queued} pages"
                ),
                Some(Stage::Input) => assert!(
                    reads == 0 && queued == 1,
                    "{at}: the permit of the page {effect:?} names {reads} reads and {queued} pages"
                ),
                stage => panic!("{at}: the page permit of {effect:?} at {stage:?}"),
            }
        }
        for effect in outbox
            .iter()
            .copied()
            .chain(self.work_reads.keys())
            .chain(held.iter().copied())
            .chain(pages.iter().copied())
        {
            assert!(
                self.page_permits.contains_key(&effect),
                "{at}: the read or page {effect:?} holds no page permit"
            );
        }
    }

    /// Every effect in the box whose answer the owner disposes of was
    /// reserved before its emission: per resource and quota, the effects
    /// queued in the box plus the charges held stay within the quota.
    /// Tests.
    #[cfg(test)]
    pub(super) fn check_reservations(&self, at: &str) {
        self.check_will_discovery(at);
        for resource in Reserved::ALL {
            for quota in self.reservations(resource) {
                assert!(
                    quota.queued + quota.held <= quota.total,
                    "{at}: {resource:?} {}: {} queued in the box, {} held, quota {}",
                    quota.name,
                    quota.queued,
                    quota.held,
                    quota.total
                );
            }
        }
    }

    /// The discovery of the Wills is one correlated read: while the owner
    /// awaits the page of a read, exactly that read is outstanding, queued
    /// in the box (`LoadWills`), in flight at the writer (`will_reads`) or
    /// returned (its `WillPage` in a lane or held by a test), until its page
    /// steps; while it awaits none, no read is queued or in flight (a page
    /// of no read the owner awaits is discarded at its step). Tests.
    #[cfg(test)]
    fn check_will_discovery(&self, at: &str) {
        let read = self.owner.will_read();
        let reads: Vec<EffectId> = self
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWills { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id)
            .chain(self.will_reads)
            .collect();
        let pages = self
            .inputs
            .all()
            .chain(self.control_inputs.iter())
            .chain(self.deferred_inputs.iter())
            .chain(self.held_results.iter())
            .filter(
                |input| matches!(input, Input::WillPage { effect, .. } if Some(*effect) == read),
            )
            .count();
        match read {
            Some(read) => assert!(
                reads.iter().all(|id| *id == read) && reads.len() + pages == 1,
                "{at}: Will discovery of {read:?}: reads {reads:?} queued or in flight, {pages} pages returned"
            ),
            None => assert!(
                reads.is_empty(),
                "{at}: Will reads {reads:?} queued or in flight, none awaited"
            ),
        }
    }

    /// The quotas of `resource` as they stand (`check_reservations`).
    #[cfg(test)]
    fn reservations(&self, resource: Reserved) -> Vec<Quota> {
        use crate::writer::permits::Pool;
        match resource {
            Reserved::Persist => {
                let queued = self.owner.outbox().control_persists();
                let (_, [requests, replies, inputs]) = self.reply_pools.counts(Pool::Persist);
                vec![
                    Quota {
                        name: "permits",
                        queued,
                        held: requests + replies + inputs,
                        total: Pool::Persist.total(),
                    },
                    Quota {
                        name: "lifecycle credits",
                        queued,
                        held: self.lifecycle_inflight.len(),
                        total: LIFECYCLE_IN_FLIGHT,
                    },
                ]
            }
            Reserved::Continuation => vec![Quota {
                name: "continuations",
                queued: self
                    .owner
                    .outbox()
                    .pending()
                    .filter(|effect| matches!(effect.effect(), Effect::Continue { .. }))
                    .count(),
                held: self
                    .inputs
                    .all()
                    .filter(|input| matches!(input, Input::Continue { .. }))
                    .count(),
                total: CONTINUATIONS,
            }],
            // With delivery shards the reads of work take the storage as
            // they are dispatched, unreserved: no quota is checked there.
            Reserved::Reply if self.shards.is_some() => Vec::new(),
            Reserved::Reply => {
                let permitted = |input: &Input| {
                    matches!(input, Input::StoreResult { effect, .. }
                        if self.answer_permits.iter().any(|(id, _)| id == effect))
                };
                let queued_answers = self
                    .inputs
                    .all()
                    .chain(self.held_results.iter())
                    .filter(|input| {
                        matches!(input, Input::StoreResult { .. } | Input::WillPage { .. })
                            && !permitted(input)
                    })
                    .count();
                vec![Quota {
                    name: "reply storage",
                    queued: self.owner.waiting_business_replies(),
                    held: self.inflight.len()
                        + usize::from(self.will_reads.is_some())
                        + usize::from(self.will_page_waits())
                        + queued_answers,
                    total: WRITER_INPUTS
                        .saturating_sub(page_quota(self.limits.in_flight) + reply_storage_taken()),
                }]
            }
        }
    }

    /// Every reply permit is free: the coordinator holds no answer and the
    /// writer none it was asked for. Tests.
    #[cfg(test)]
    pub(super) fn reply_permits_all_free(&self) -> bool {
        crate::writer::permits::Pool::ALL
            .iter()
            .all(|pool| self.reply_pools.free(*pool) == pool.total())
    }

    /// The answers of the store (lifecycle results, receipt
    /// collections) the control lane holds, tried or not. Tests.
    #[cfg(test)]
    fn control_answers(&self) -> usize {
        self.control_inputs
            .iter()
            .filter(|input| {
                matches!(
                    input,
                    Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
                )
            })
            .count()
    }

    /// A productive pass, or a release that no lane sees: every input may
    /// be tried again.
    fn forget_refusals(&mut self) {
        self.control_inputs.forget_refusals();
        self.closes_may_settle();
        self.terminal_inputs.forget_refusals();
        self.message_expiry_refused = false;
        self.reload_forget_refusal();
        self.last_refusal = None;
    }

    /// A release of `resource`, as the step or dispatch that frees it
    /// makes it, published before the coordinator is woken. Tests.
    #[cfg(test)]
    pub(super) fn release_for_test(&mut self, resource: Resource) {
        match resource {
            Resource::ReceiptSlots => self.releases.receipt("test"),
            Resource::ExchangeSlots | Resource::PayloadBytes | Resource::Reservations => {
                self.releases.resource("test")
            }
            Resource::EffectSlots => self.releases.effect("test"),
            _ => self.releases.result("test"),
        }
        .expect("a release counter of a test");
        self.wake.wake();
    }

    /// The inputs parked for a resource, with what they wait for and the
    /// last release, for the reports of tests.
    #[cfg(test)]
    pub(super) fn parked_report(&self) -> String {
        fn describe(input: &Input) -> String {
            match input {
                Input::StoreResult {
                    operation, reply, ..
                } => {
                    let reply = format!("{reply:?}");
                    let kind: String = reply.chars().take(60).collect();
                    format!("StoreResult {operation:?} {kind}")
                }
                other => format!("{other:?}").chars().take(80).collect(),
            }
        }
        let mut report = Vec::new();
        for (lane, ordered) in [("ack", &self.ack_inputs), ("ordinary", &self.inputs)] {
            if let Some((at, park)) = ordered.parked() {
                report.push(format!(
                    "{lane} head at {at}: {} waits for {:?} (released: {}, seen {:?})",
                    describe(&ordered[*at]),
                    park.need,
                    self.released(park),
                    park.seen,
                ));
            }
        }
        for (input, park) in self.inputs.aside() {
            report.push(format!(
                "aside: {} waits for {:?} (released: {}, seen {:?})",
                describe(input),
                park.need,
                self.released(park),
                park.seen,
            ));
        }
        if report.is_empty() {
            return "no input parked".into();
        }
        format!("{}; releases now {:?}", report.join("; "), self.releases)
    }

    /// The inputs of a lane a pass may take now: those ahead of its parked
    /// head while the head waits, all of them otherwise.
    #[inline]
    fn selectable(&self, lane: &Ordered) -> usize {
        match lane.parked() {
            Some((at, park)) if !self.released(park) => *at,
            _ => lane.len(),
        }
    }

    /// Whether the next input of a lane may be taken now.
    #[inline]
    fn front_selectable(&self, lane: &Ordered) -> bool {
        !lane.is_empty() && lane.parked_front().is_none_or(|park| self.released(park))
    }

    /// Whether `input` is a lifecycle operation, which waits in the
    /// lifecycle queue: an open, a close, Will end or detach intent, a
    /// due expiry.
    fn lifecycle_input(input: &Input) -> bool {
        matches!(
            input,
            Input::OpenSession { .. }
                | Input::OpenSessionAt { .. }
                | Input::OpenSessionWillAt { .. }
                | Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ExpireSession { .. }
                | Input::RevokeSession { .. }
        )
    }

    /// The client of the stored session `session`, as the owner holds it.
    /// Writes the receivers the queue bound skipped: one
    /// `session_queue_dropped` record per session, at most one per
    /// `QUEUE_DROPPED_INTERVAL`, counting every skip since the last one.
    /// A count left pending is due at the end of its interval, a bound of
    /// the coordinator's wait (`QueueDroppedJournal::due`).
    fn journal_queue_dropped(&mut self) -> Result<(), Failure> {
        self.write_queue_dropped(false)
    }

    /// At an orderly stop: writes every count still pending, inside its
    /// interval too, so that no skip goes unreported.
    fn flush_queue_dropped(&mut self) -> Result<(), Failure> {
        self.write_queue_dropped(true)
    }

    /// `journal_queue_dropped`; `all`: every pending count, due or not.
    fn write_queue_dropped(&mut self, all: bool) -> Result<(), Failure> {
        let journal = &mut self.queue_dropped;
        self.owner.take_queue_dropped(&mut journal.taken);
        for (session, count) in journal.taken.drain(..) {
            let held = journal.pending.get_or_insert_default(session);
            held.1 = held.1.saturating_add(count);
            self.events.count_dropped(count);
        }
        if journal.pending.is_empty() {
            return Ok(());
        }
        let now = crate::mono::now();
        let mut due = Vec::new();
        for (session, (last, count)) in journal.pending.iter_mut() {
            if *count > 0
                && (all || last.is_none_or(|at| now.duration_since(at) >= QUEUE_DROPPED_INTERVAL))
            {
                due.push((*session, *count));
                *last = Some(now);
                *count = 0;
            }
        }
        // A session quiet for an interval leaves the table.
        journal.pending.retain(|_, (last, count)| {
            *count > 0 || last.is_some_and(|at| now.duration_since(at) < QUEUE_DROPPED_INTERVAL)
        });
        journal.due.set(journal.due_recomputed());
        // In the order of the sessions, whatever that of the table.
        due.sort_unstable();
        for (session, count) in due {
            let client = self.client_of_session(session);
            self.events
                .emit_with("session_queue_dropped", || {
                    json!({
                        "session": session.get().to_string(),
                        "client_id": client
                            .as_ref()
                            .map(|c| String::from_utf8_lossy(c.as_slice()).into_owned())
                            .unwrap_or_default(),
                        "details": {
                            "dropped": count,
                            "max_queued_messages": self.limits.settings.max_queued_messages,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        Ok(())
    }

    fn client_of_session(&self, session: SessionId) -> Option<SharedBytes> {
        self.owner.session_client(session).cloned()
    }

    /// Queues a due expiry, or a revocation, in the lifecycle queue's
    /// background class.
    fn queue_expiry(&mut self, input: Input) {
        let (Input::ExpireSession { guard, .. } | Input::RevokeSession { guard }) = &input else {
            unreachable!("an expiry or a revocation");
        };
        let session = guard.session;
        let client = self.client_of_session(session);
        self.lifecycle
            .push_expiry(lifecycle_queue::waiting::Waiting {
                input,
                client,
                session: Some(session),
                connection: None,
            });
    }

    /// Queues a close, Will end or detach intent in the lifecycle queue,
    /// at its arrival stamp, or at the number of an earlier CONNECT of its
    /// client that waits for it (ADR 0069): unsettled while its
    /// generation's close condition does not hold.
    fn queue_lifecycle_close(&mut self, input: Input) {
        let generation = closing_generation(&input).expect("a lifecycle close");
        let session = match &input {
            Input::EndSessionWill { connection, .. }
            | Input::EndSession { connection, .. }
            | Input::DetachSession { connection, .. } => connection.session,
            _ => unreachable!("a lifecycle close"),
        };
        let client = self.client_of_session(session);
        self.next_session_request = self.next_session_request.saturating_add(1);
        let own = self.next_session_request;
        let stamp = client
            .as_ref()
            .and_then(|c| self.session_requests.earliest_sequence_of(c.as_slice()))
            .map_or(own, |waiting| waiting.min(own));
        // Queued unsettled: its generation is sealed after its close
        // intent is queued (`finish_close`); the condition is read before
        // the next plan (`settle_lifecycle_closes`).
        self.lifecycle_settle_due = true;
        self.lifecycle.push_close(
            stamp,
            generation,
            false,
            lifecycle_queue::waiting::Waiting {
                input,
                client,
                session: Some(session),
                connection: Some(generation),
            },
        );
    }

    /// Queues a session open in the lifecycle queue at the number of its
    /// CONNECT (`session_requests`).
    fn queue_open(&mut self, input: Input) {
        let (connection, client_id) = match &input {
            Input::OpenSession {
                connection,
                client_id,
                ..
            }
            | Input::OpenSessionAt {
                connection,
                client_id,
                ..
            }
            | Input::OpenSessionWillAt {
                connection,
                client_id,
                ..
            } => (*connection, client_id.clone()),
            _ => unreachable!("an open"),
        };
        let stamp = self
            .session_requests
            .sequence_of(connection)
            .unwrap_or_else(|| {
                self.next_session_request = self.next_session_request.saturating_add(1);
                self.next_session_request
            });
        let session = self.sessions.get(client_id.as_slice()).map(|s| s.id);
        self.lifecycle.push_open(
            stamp,
            lifecycle_queue::waiting::Waiting {
                input,
                client: Some(client_id),
                session,
                connection: Some(connection),
            },
        );
    }

    /// A release that may make a sealed generation's close condition hold:
    /// a transport's close refused for it may go, and so may a lifecycle
    /// close waiting unsettled (`settle_lifecycle_closes`).
    fn closes_may_settle(&mut self) {
        self.closing_inputs.forget_refusals();
        self.lifecycle_settle_due = true;
    }

    /// The unsettled lifecycle closes whose close condition now holds
    /// become candidates: read once after each release that may settle
    /// them (`closes_may_settle`), not at every plan.
    fn settle_lifecycle_closes(&mut self) {
        self.lifecycle_settle_due = false;
        let generations = &self.closing_generations;
        let owner = &self.owner;
        self.lifecycle.settle(|waiting| {
            waiting.connection.is_none_or(|generation| {
                generations
                    .get(&generation)
                    .is_none_or(|closing| closing.is_settled(owner))
            })
        });
    }

    /// The lifecycle operations a pass would still try: the members of a
    /// set not yet stepped, and one plan owed when its signature changed
    /// since it last held.
    #[inline]
    fn lifecycle_untried(&self) -> usize {
        if self.lifecycle.is_empty() {
            return 0;
        }
        self.lifecycle_untried_waiting()
    }

    /// `lifecycle_untried` while operations wait (out of line).
    #[inline(never)]
    fn lifecycle_untried_waiting(&self) -> usize {
        self.lifecycle.count_call();
        self.lifecycle.planned_len()
            + usize::from(
                self.lifecycle.planned_len() == 0
                    && (self.lifecycle_settle_due
                        || (self.lifecycle.has_candidates()
                            && self.lifecycle.plan_owed(
                                &self.lifecycle_signature(),
                                &self.owner,
                                self.session_now().ok(),
                            ))),
            )
    }

    /// The conditions of the lifecycle choice outside the queue and the
    /// live set (ADR 0069), read now. The owner's persist room is the one
    /// a lifecycle step would be given.
    fn lifecycle_external(&self) -> lifecycle_queue::External {
        let persist = self.persist_room(None).free;
        let room = self.owner.lifecycle_room();
        let persist = if persist == usize::MAX {
            usize::MAX
        } else {
            persist.saturating_sub(self.owner.outbox().control_persists())
        };
        let holds = self.route_packet_holds_lifecycle();
        let outbox_ops = self.owner.outbox().free_slots() / LIFECYCLE_STEP_EFFECTS;
        lifecycle_queue::External {
            route_deferred: holds,
            route_retry_ready: self.deferred_retries.min(self.deferred_inputs.len()) > 0
                && !self.head_lets_others_go(),
            changes_in_flight: room.changes != ChangesInFlight::None,
            persist_room: persist > 0,
            // No count beyond a whole set changes a decision: it must not
            // change the signature either.
            room: persist.min(outbox_ops).min(LIFECYCLE_LIMITS.places),
            control_receipts: room.control_receipts.min(LIFECYCLE_LIMITS.places),
            open_receipts: room.open_receipts.min(LIFECYCLE_LIMITS.places),
            fresh_room: room.fresh_sessions,
        }
    }

    /// Everything a plan reads, summed up: equal signatures, equal plans.
    fn lifecycle_signature(&self) -> lifecycle_queue::waiting::Signature {
        lifecycle_queue::waiting::Signature {
            external: self.lifecycle_external(),
            changes: self.owner.subscription_changes_counted(),
            live: self.owner.lifecycle_digest(),
            mutations: self.lifecycle.mutations(),
            turn: self.lifecycle.turn,
        }
    }

    /// Whether lifecycle operations go now, before what lets them: they are
    /// planned.
    #[cold]
    #[inline(never)]
    fn lifecycle_goes(&mut self) -> Result<bool, Failure> {
        Ok(!self.lifecycle.is_empty() && self.lifecycle_plan()?)
    }

    /// Plans the lifecycle when a plan is owed (ADR 0069): `true` when a
    /// set was admitted, its members in the planned set, each open given
    /// the clock read for its step. The box is first handed on while the
    /// lifecycle is empty and lacks room for a whole set; a set is never
    /// held for room: what fits is admitted. The subscription changes in
    /// flight hold the operations that change the routes, and no other change
    /// joins them once such an operation waits.
    fn lifecycle_plan(&mut self) -> Result<bool, Failure> {
        #[cfg(test)]
        if self.hold_lifecycle_plan {
            return Ok(false);
        }
        if self.lifecycle_settle_due {
            self.settle_lifecycle_closes();
        }
        if !self.lifecycle.has_candidates() {
            return Ok(false);
        }
        let signature = self.lifecycle_signature();
        let now = self.session_now()?;
        if !self.lifecycle.plan_owed(&signature, &self.owner, Some(now)) {
            return Ok(false);
        }
        if self.owner.lifecycle_count() == 0
            && !self.owner.outbox_is_empty()
            && self.owner.outbox().free_slots() / LIFECYCLE_STEP_EFFECTS
                < mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS
        {
            self.dispatch_returning_accepted()?;
            if !self.lifecycle.is_empty() && self.lifecycle.planned_len() != 0 {
                // A drain nested in the dispatch planned already.
                return Ok(true);
            }
            if !self.lifecycle.has_candidates() {
                return Ok(false);
            }
        }
        // The persist room the steps will be given, and the one the
        // choice reads.
        self.owner.set_persist_room(self.persist_room(None));
        let signature = self.lifecycle_signature();
        let ext = signature.external;
        if self.owner.changes_in_flight() == ChangesInFlight::Open
            && (self.lifecycle).route_change_waits(&self.owner, &ext, Some(now), LIFECYCLE_LIMITS)
        {
            self.owner.close_changes();
        }
        let decided = self
            .lifecycle
            .decide(&self.owner, &ext, Some(now), LIFECYCLE_LIMITS);
        #[cfg(test)]
        {
            self.lifecycle.check_consistent();
            self.lifecycle.check_decision(
                &self.owner,
                &ext,
                Some(now),
                LIFECYCLE_LIMITS,
                &decided.decision,
            );
            self.lifecycle_plans.push(decided.decision.clone());
        }
        let planned = self.lifecycle.adopt(decided, signature);
        if let lifecycle_queue::waiting::Planned::Admit(admitted) = planned {
            // The members after the first take their steps of the drain's
            // budget too, which grows by them: the inputs already counted
            // keep their places (`drain_inputs`).
            self.lifecycle_extra_steps = admitted.saturating_sub(1);
            let mut opens = 0;
            for input in self.lifecycle.planned_inputs_mut() {
                if let Input::OpenSessionWillAt { now: at, .. }
                | Input::OpenSessionAt { now: at, .. } = input
                {
                    *at = now;
                    opens += 1;
                }
            }
            self.opens_went(opens);
            return Ok(true);
        }
        Ok(false)
    }

    /// The owner refused the member of a planned set being stepped: it
    /// and the members behind it go back to their keys, and no plan is
    /// made until an answer of the store or a dispatch. A refusal the
    /// choice did not foresee: in test builds, only one a test forces.
    #[cold]
    fn lifecycle_member_refused(
        &mut self,
        input: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
    ) -> Result<(), Failure> {
        #[cfg(test)]
        assert!(
            self.lifecycle_refusal_forced(),
            "lifecycle_member_refused: the owner refused a member the choice admitted ({need:?})"
        );
        let _ = need;
        if self.lifecycle.member_refused(input) {
            Ok(())
        } else {
            Err(Failure::plain("lifecycle_input_unplanned"))
        }
    }

    /// The kept bits of the lifecycle choice after a step that took the
    /// live lifecycle from `live_before` flights (ADR 0069, section 3): from
    /// empty, the class of the planned member leads the cohort, or, for an
    /// operation that joined without a plan (a fenced end issued again),
    /// the class that does not lead next; to empty, the background leads
    /// next if the interactive class led and it waits. A step that keeps
    /// the count (an in-place follow-up) writes nothing. A member the
    /// owner accepted leaves the queue. One that changes the routes is what
    /// the subscription change that waits first gave way to.
    #[inline(never)]
    fn lifecycle_stepped(&mut self, live_before: usize, applied: bool) {
        self.lifecycle.count_call();
        let live_after = self.owner.lifecycle_count();
        #[cfg(test)]
        let turn_before = self.lifecycle.turn;
        let class = self.lifecycle.current_class();
        if applied {
            self.lifecycle.member_applied();
        }
        if live_before == 0 && live_after > 0 {
            self.lifecycle.turn = match class {
                Some(class) => self.lifecycle.turn.on_first(class),
                None => self
                    .lifecycle
                    .turn
                    .on_unplanned_first(self.lifecycle.background_waits()),
            };
        } else if live_before > 0 && live_after == 0 {
            self.lifecycle.turn = self
                .lifecycle
                .turn
                .on_empty(self.lifecycle.background_waits());
        }
        if live_after > live_before
            && self.owner.lifecycle_mutates_routes()
            && (self.deferred_inputs.front()).is_some_and(Self::is_subscription_change)
        {
            self.others_went = true;
        }
        #[cfg(test)]
        self.check_lifecycle_bits(turn_before, live_before, live_after, class);
    }
    /// The closing facts waiting: transports' closes and lifecycle
    /// closes (tests).
    #[cfg(test)]
    pub(super) fn closing_facts(&self) -> usize {
        self.closing_inputs.len() + self.lifecycle.closes_waiting()
    }

    /// Every closing fact waiting, transports' closes first (tests).
    #[cfg(test)]
    pub(super) fn closing_facts_iter(&self) -> impl Iterator<Item = &Input> {
        self.closing_inputs.iter().chain(
            self.lifecycle
                .all()
                .map(|w| &w.input)
                .filter(|input| Self::closing_input(input)),
        )
    }

    /// A test forces the owner's refusals (one of the `force_*` hooks, or
    /// effects held): a lifecycle member may then be refused.
    #[cfg(test)]
    fn lifecycle_refusal_forced(&self) -> bool {
        self.force_result_capacity.is_some()
            || self.force_packet_capacity.is_some()
            || self.force_result_slots.is_some()
            || self.force_work_capacity.is_some()
            || self.hold_effects
            || FORCE_REPLY_ROOM.with(std::cell::Cell::get).is_some()
            || RESOLUTIONS_UNBOUNDED.with(std::cell::Cell::get)
    }

    /// The kept bits recomputed from the transition a step made (ADR 0069),
    /// at every step: written exactly at the live lifecycle's 0 to 1 and 1
    /// to 0, and when the background class empties; never elsewhere.
    #[cfg(test)]
    fn check_lifecycle_bits(
        &self,
        before: lifecycle_queue::Turn,
        live_before: usize,
        live_after: usize,
        class: Option<lifecycle_queue::Class>,
    ) {
        let bg_waits = self.lifecycle.background_waits();
        let mut expected = before;
        if live_before == 0 && live_after > 0 {
            expected.cohort_bg = match class {
                Some(class) => class == lifecycle_queue::Class::Background,
                None => !(before.bg_next && bg_waits),
            };
        } else if live_before > 0 && live_after == 0 {
            expected.bg_next = !before.cohort_bg && bg_waits;
        }
        if !bg_waits && !self.lifecycle.planned_has_background() {
            expected.bg_next = false;
        }
        assert_eq!(
            self.lifecycle.turn, expected,
            "lifecycle_bits_out_of_step: live {live_before} -> {live_after}, member {class:?}"
        );
        if !bg_waits && !self.lifecycle.planned_has_background() {
            assert!(
                !self.lifecycle.turn.bg_next,
                "bg_next with no background waiting"
            );
        }
    }

    /// At the end of every drain (tests): nothing waits that the choice
    /// would admit now and that no plan is owed for. A plan is owed when
    /// its signature changed; otherwise the decision recomputed now must
    /// be the hold it recorded. The containers' indexes are checked too.
    #[cfg(test)]
    fn check_lifecycle_idle(&mut self) {
        self.lifecycle.check_consistent();
        // Every expiry waiting (not one being stepped) has its session's
        // timer: an expiry outliving its timer is stale.
        // No close settled without a release that says so: otherwise it
        // would wait unsettled with nothing to look at it again.
        if !self.lifecycle_settle_due {
            let (_, _, unsettled) = self.lifecycle.classes();
            for (_, waiting) in unsettled {
                let settled = waiting.connection.is_none_or(|generation| {
                    self.closing_generations
                        .get(&generation)
                        .is_none_or(|closing| closing.is_settled(&self.owner))
                });
                assert!(
                    !settled,
                    "lifecycle_close_settled_unseen: a close settled with no release flagged"
                );
            }
        }
        self.check_lifecycle_held();
    }

    /// After every step outside the data plane and at every drain's end
    /// (tests): a decision that held is still a hold unless a plan is owed:
    /// nothing it read changed without changing its signature.
    #[cfg(test)]
    fn check_lifecycle_held(&mut self) {
        // Every expiry waiting (not one being stepped) has its session's
        // timer: an expiry outliving its timer is stale.
        for waiting in self.lifecycle.all() {
            if let Input::ExpireSession { guard, .. } = &waiting.input
                && self.session_ids.contains(&guard.session)
            {
                assert!(
                    self.expiry_timers.contains_key(&guard.session),
                    "lifecycle_stale_expiry: an expiry of {:?} waits without its timer",
                    guard.session
                );
            }
        }
        if self.lifecycle.is_empty()
            || self.lifecycle.latched()
            || self.lifecycle.planned_len() != 0
            || self.lifecycle_settle_due
            || !self.lifecycle.has_candidates()
        {
            return;
        }
        let signature = self.lifecycle_signature();
        let now = self.session_now().ok();
        if self.lifecycle.plan_owed(&signature, &self.owner, now) {
            return;
        }
        let decision = self
            .lifecycle
            .decide(&self.owner, &signature.external, now, LIFECYCLE_LIMITS)
            .decision;
        assert!(
            !matches!(decision, lifecycle_queue::waiting::Decision::Admit(_)),
            "lifecycle_idle_with_admission: the choice would admit {decision:?} and no plan is owed"
        );
    }

    /// The ordinary inputs waiting aside whose release came.
    fn inputs_released_aside(&self) -> usize {
        if self.inputs.aside().is_empty() {
            return 0;
        }
        self.inputs
            .aside()
            .iter()
            .filter(|(_, park)| self.released(park))
            .count()
    }

    /// Whether what `park` waits for was released since its refusal.
    #[inline]
    fn released(&self, park: &Park) -> bool {
        park_released(&self.releases, self.owner.outbox().free_slots(), park)
    }

    /// The wait of an input refused for `need`, registered now: any
    /// release from here on makes it eligible again.
    /// Every counter moves on the coordinator's thread only (a remote
    /// producer's fact is an input applied here, or a dispatch), and none
    /// moves between the refused attempt and its parking: what is seen
    /// now is what the attempt saw.
    fn park(&self, need: mqttiumd_contract::capacity::CapacityNeed) -> Park {
        debug_assert!(
            !self.owner.outbox().has_live_reservations(),
            "a reservation outlived the step that took it"
        );
        Park {
            need,
            seen: self.releases,
            free: self.owner.outbox().free_slots(),
        }
    }

    /// A refusal for want of a larger work grant: every coordinator input
    /// fits the grant it is given, so none waits for one; the run fails
    /// with the input's class, the grant and the units missing.
    #[cold]
    #[inline(never)]
    fn work_grant_exceeded(&self, input: &Input, grant: WorkUnits, missing: u64) -> Failure {
        let described = format!("{input:?}");
        let class = described
            .split(|c: char| !c.is_ascii_alphanumeric())
            .next()
            .unwrap_or_default();
        match self.events.emit(
            "core_work_grant_exceeded",
            json!({"details": {"input": class, "grant": grant.get(), "missing": missing}}),
        ) {
            Ok(()) => Failure::plain("core_work_grant_exceeded"),
            Err(error) => event_failure(error),
        }
    }

    /// What a receipt collection can do, as far as a refusal sees it: the
    /// collections applied (and recoveries), and the window's span and
    /// unconsumed entries. A refusal asks for maintenance only when it
    /// changed since the last refusal that asked.
    fn collection_eligibility(&self) -> (u64, Option<(usize, usize)>) {
        (
            self.releases.receipts,
            self.owner
                .receipt_status()
                .map(|(_, span, unconsumed)| (span, unconsumed)),
        )
    }

    /// The first kind of work a pass left, whatever the test overrides of
    /// `settled` say: `None` when nothing is left.
    #[cfg(test)]
    fn remainder(&self) -> Option<Blocked> {
        let queued = self.queued_inputs();
        let deferred = self.deferred_packets();
        if let Some(resource) = self.last_refusal
            && queued + deferred != 0
        {
            return Some(Blocked::Core(resource));
        }
        if queued != 0 || deferred != 0 {
            return Some(Blocked::Inputs);
        }
        if self.writer.replies_queued() {
            return Some(Blocked::WriterReplies);
        }
        if !self.owner.outbox_is_empty() {
            return Some(Blocked::Submission);
        }
        if !self.retained_output.is_empty() {
            return Some(Blocked::Output);
        }
        if !self.pending_work.is_empty() {
            return Some(Blocked::OrdinaryRoom);
        }
        if !self.pending_peers.is_empty() {
            return Some(Blocked::Peers);
        }
        if !self.will_connects.is_empty() {
            return Some(Blocked::WillBarrier);
        }
        if self.message_expiry_blocked {
            return Some(Blocked::WriterControlLane);
        }
        None
    }

    /// The earliest instant of a core deadline a pass can queue: a token
    /// already due at `now` whose lane has no room for it stays among the
    /// timers and waits for that room, not for its past instant. The room
    /// comes when one of the deadline inputs queued leaves its lane, by a
    /// step that makes the pass productive, so that the next pass queues
    /// the token (`due_deadlines_at`).
    #[inline]
    fn timers_due(&self, now: Instant) -> Option<Instant> {
        self.timers_due_from(self.timers.earliest()?, now)
    }

    /// `timers_due` from the earliest instant armed, `earliest`.
    #[inline]
    fn timers_due_from(&self, earliest: Instant, now: Instant) -> Option<Instant> {
        if earliest > now {
            return Some(earliest);
        }
        let ordinary_full = self.ordinary_deadline_count() >= DEADLINE_INPUTS;
        let control_full = self.control_room() == 0;
        self.timers
            .iter()
            .find(|&(token, at)| {
                at > now
                    || !if self.maintenance_input(&Input::Deadline {
                        token,
                        now: LogicalTime::new(0),
                    }) {
                        control_full
                    } else {
                        ordinary_full
                    }
            })
            .map(|(_, at)| at)
    }

    /// The instant a wait after a pass at `now` ends for the detached
    /// sessions and the durable clock checkpoint: the earliest expiry, on
    /// the coordinator's clock, and the checkpoint's thresholds.
    fn session_wait_until(&self, now: Instant) -> Option<Instant> {
        let expiry = self
            .session_deadlines
            .earliest()
            .and_then(|due| self.expiry_instant(due, now));
        match (expiry, self.checkpoint_due()) {
            (Some(expiry), Some(checkpoint)) => Some(expiry.min(checkpoint)),
            (expiry, checkpoint) => expiry.or(checkpoint),
        }
    }

    /// The instant of the coordinator's clock at which the session clock
    /// reaches the logical instant `due`: `now` when it already has, or
    /// when it cannot be read (the next pass reports that). The
    /// coordinator's clock is read before the session clock, so that the
    /// instant is never later than the one the session clock gives.
    fn expiry_instant(&self, due: u64, now: Instant) -> Option<Instant> {
        let at = crate::mono::now();
        let Ok(logical) = self.session_now() else {
            return Some(now);
        };
        if due <= logical {
            return Some(now);
        }
        at.checked_add(Duration::from_nanos(due - logical))
    }

    /// The clocks of the host now, as the next anchor records them.
    fn read_clocks(&mut self) -> Result<SessionClockReading, Failure> {
        self.civil
            .record(self.clock.host())
            .map_err(|e| Failure::plain(e.code()))
    }

    /// Asks the store for an anchor at `reading`. Without room in the lane,
    /// the next submission waits for its space signal.
    fn submit_checkpoint(&mut self, reading: SessionClockReading) -> Result<(), Failure> {
        match self
            .writer
            .try_send_control(ControlRequest::ClockCheckpoint {
                expected: self.clock_anchor,
                reading,
            }) {
            Ok(()) => {
                self.progress = self.progress.wrapping_add(1);
                self.clock_checkpoint = Some((reading, self.clock_now()));
            }
            Err(TrySendError::Full(_)) => self.session_deadlines.checkpoint_refused = true,
            Err(TrySendError::Disconnected(_)) => {
                return Err(Failure::plain("writer_control_disconnected"));
            }
        }
        Ok(())
    }

    /// The last anchor of a stop whose sessions have all ended, if the civil
    /// clock no longer says what the one before it does: set since then, it
    /// would else not count this stop, or count its own correction. `false`:
    /// there is none to write, or the store deferred it, which is not tried
    /// again.
    fn anchor_the_stop(&mut self) -> Result<bool, Failure> {
        if self.clock_checkpoint_deferred.get().is_some() {
            return Ok(false);
        }
        let reading = self.read_clocks()?;
        let moved = !same_civil(self.clock_anchor.reading, reading);
        if moved {
            self.submit_checkpoint(reading)?;
        }
        Ok(moved)
    }

    /// Whether the store holds an instant that a later run judges: the
    /// deadline of a detached session, or a message that can expire. The
    /// anchor is then written every 30 s.
    fn anchor_is_used(&self) -> bool {
        !self.expiry_timers.is_empty() || !self.writer.skip_empty_message_expiry_sweep()
    }

    /// The instant of the clock checkpoint's next threshold while the
    /// anchor is used (`anchor_is_used`): its submission at 30 s, unless it
    /// is in flight or waits for room in the writer's control lane (whose
    /// release signals), and its degradation one nanosecond after 31 s
    /// until that is recorded. A reply that advances the checkpoint moves
    /// both.
    fn checkpoint_due(&self) -> Option<Instant> {
        if !self.anchor_is_used() {
            return None;
        }
        let submit = (self.clock_checkpoint.is_none()
            && !self.session_deadlines.checkpoint_refused)
            .then(|| {
                peer_deadlines::fire_instant(self.last_clock_checkpoint, CHECKPOINT_PERIOD, false)
            })
            .flatten()
            .map(|at| {
                self.clock_checkpoint_deferred
                    .get()
                    .map_or(at, |deferred| at.max(deferred))
            });
        let degrade = (!self.checkpoint_degraded)
            .then(|| {
                peer_deadlines::fire_instant(self.last_clock_checkpoint, CHECKPOINT_LATE, true)
            })
            .flatten();
        match (submit, degrade) {
            (Some(submit), Some(degrade)) => Some(submit.min(degrade)),
            (submit, degrade) => submit.or(degrade),
        }
    }

    /// The bound of a wait for the work only a tick of the clock finds:
    /// the file-polled test controls (1 ms), the 20 ms tick while it
    /// applies (`ticked`), and otherwise the boot-time timer's fallback
    /// (`TIMER_FALLBACK_RECHECK`) while a session deadline or a parked
    /// page's expiry owed on a clock a suspend advances has no live timer
    /// armed at it. Every other obligation is armed at its instant: the
    /// connections' deadlines (`peer_deadlines`), the sessions' expiry and
    /// the clock checkpoint (`session_deadlines`) and the scalar
    /// obligations (`scalar_deadlines`).
    fn tick_bound(&self, now: Instant) -> Option<Instant> {
        #[cfg(feature = "test-hooks")]
        if self.hooks.directory.is_some() {
            return now.checked_add(Duration::from_millis(1));
        }
        if self.ticked() {
            return now.checked_add(IDLE_TICK);
        }
        self.session_deadlines
            .fallback(&self.clock)
            .and_then(|_| now.checked_add(TIMER_FALLBACK_RECHECK))
    }

    /// Whether every wait is capped by the 20 ms tick: only the coordinator
    /// of the delivery shards (K > 0), whose waits have not been audited
    /// without it, and in tests that put the tick back (`UNCAPPED_IDLE`).
    #[inline]
    fn ticked(&self) -> bool {
        #[cfg(test)]
        if !UNCAPPED_IDLE.with(std::cell::Cell::get) {
            return true;
        }
        self.shards.is_some()
    }

    /// The first live obligation of `tick_obligations`, by name.
    #[cfg(test)]
    pub(super) fn tick_obligation(&self) -> Option<&'static str> {
        self.tick_obligations(crate::mono::now())
            .first()
            .map(|(name, _)| *name)
    }

    /// The live obligations of the coordinator that only a bounded wait
    /// discovers, each with the instant a pass would act on it: one
    /// re-check interval from `now` (a session's expiry in the boot-time timer's fallback,
    /// `SessionDeadlines::fallback`). Empty when every
    /// wait is for an event, a core deadline (`Runtime::timers`), a
    /// connection's deadline (`Runtime::peer_deadlines`, checked against a
    /// scan of every connection by `check_peer_deadlines`), a session's
    /// expiry or a clock checkpoint's threshold
    /// (`Runtime::session_deadlines`, checked by
    /// `check_session_deadlines`) or a scalar obligation
    /// (`scalar_deadlines`: receipt maintenance, the Will discovery and
    /// barriers, a direct store's snapshot and the message-expiry sweep,
    /// checked by `check_scalar_deadlines`). Left out: the counters
    /// summary (`COUNTERS_INTERVAL`, a record), and the message clock's
    /// refresh (read before the step that needs it).
    #[cfg(test)]
    pub(super) fn tick_obligations(&self, now: Instant) -> Vec<(&'static str, Instant)> {
        let tick = now + TIMER_FALLBACK_RECHECK;
        let mut live = Vec::new();
        // A session deadline owed on a clock that a suspend advances, with no
        // boot-time timer armed for it.
        if self.session_deadlines.needs_tick(&self.clock) {
            live.push(("session_expiry", tick));
        }
        live
    }

    /// The oracle of the sessions' deadline index and of the checkpoint's
    /// selector, at a point where the coordinator is about to wait after a
    /// pass at `now` (tests). Independently of the index, every expiry
    /// timer is read against the session clock as the scan of every timer
    /// read it (`session_now`), and the checkpoint's age as
    /// `expire_sessions` checks it. The earliest `(deadline, session)` the
    /// scan finds is the index's earliest entry; a deadline already passed
    /// when the wait is asked makes it zero; the wait ends no later than
    /// each finite deadline still to come (none missing), and may be at or
    /// before `now` only when a session or a checkpoint threshold is due (a
    /// genuinely idle broker does not wait zero). The boot-time timer's arm
    /// is checked against the scan's earliest deadline
    /// (`SessionDeadlines::check_boot_arm`).
    #[cfg(test)]
    pub(super) fn check_session_deadlines(&self, now: Instant) {
        // Read before the index's: a deadline passed at this reading is
        // passed at the index's.
        let Ok(asked) = self.session_now() else {
            return;
        };
        let used = self.anchor_is_used();
        let until = self.session_wait_until(now);
        if self.anchor_is_used() != used {
            // The writer just removed the last message that could expire.
            return;
        }
        let Ok(logical) = self.session_now() else {
            return;
        };
        // Read after the session clock: no earlier than the instant the
        // index projects.
        let at = crate::mono::now();
        let mut due = false;
        let mut owed: Vec<(String, Instant)> = Vec::new();
        let mut earliest: Option<(u64, SessionId)> = None;
        for (session, timer) in &self.expiry_timers {
            let Some(deadline) = timer.detached.deadline.filter(|_| !timer.queued) else {
                continue;
            };
            if earliest.is_none_or(|first| (deadline, *session) < first) {
                earliest = Some((deadline, *session));
            }
            if logical >= deadline {
                due = true;
            } else if let Some(instant) = at.checked_add(Duration::from_nanos(deadline - logical)) {
                owed.push((format!("session {}", session.get()), instant));
            }
        }
        if used {
            let age = now.saturating_duration_since(self.last_clock_checkpoint);
            if self.clock_checkpoint.is_none() && !self.session_deadlines.checkpoint_refused {
                let at = self.last_clock_checkpoint + Duration::from_secs(30);
                let at = self
                    .clock_checkpoint_deferred
                    .get()
                    .map_or(at, |deferred| at.max(deferred));
                if age >= Duration::from_secs(30) && now >= at {
                    due = true;
                } else {
                    owed.push(("the checkpoint".to_owned(), at));
                }
            }
            if !self.checkpoint_degraded {
                if age > Duration::from_secs(31) {
                    due = true;
                } else {
                    owed.push((
                        "the checkpoint's degradation".to_owned(),
                        self.last_clock_checkpoint
                            + Duration::from_secs(31)
                            + Duration::from_nanos(1),
                    ));
                }
            }
        }
        for (what, instant) in owed {
            assert!(
                until.is_some_and(|until| until <= instant),
                "{what} owes a deadline in {:?} that the index waits for at {:?}",
                instant.saturating_duration_since(now),
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        if let Some(until) = until {
            assert!(
                until > now || due,
                "no session or checkpoint is due, yet the index would wait zero"
            );
        }
        if let Some((deadline, session)) = earliest
            && deadline <= asked
        {
            assert!(
                until.is_some_and(|until| until <= now),
                "session {} is overdue, yet the index waits until {:?}",
                session.get(),
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        let first = self.session_deadlines.first();
        assert_eq!(
            first, earliest,
            "the index's earliest deadline {first:?} is not the scan's {earliest:?}"
        );
        self.session_deadlines.check_owed(&self.expiry_timers);
        self.session_deadlines.check_boot_arm(&self.clock);
    }

    /// The oracle of the connections' deadline index, at a point where the
    /// coordinator is about to wait after a pass at `now` (tests): an
    /// independent scan of every connection, with the checks of
    /// `peer_deadline_check`, of the TLS grace and of the wire progress
    /// retry, finds each deadline a connection owes, by kind, those past
    /// included. The index must hold, for every connection and kind owed,
    /// an entry no later than the deadline (none missing, none masked by
    /// an entry of another kind), and an entry at or before `now` that the
    /// pass revalidated only for a deadline of its connection and kind that
    /// is due (a genuinely idle broker does not wait zero; an entry that
    /// fell due after the pass is a lower bound the next pass meets). It
    /// holds no entry but those the connections have armed. The one-shot
    /// kind is observed apart from the flag the index keeps: the grace from
    /// its entry (`PeerCold::grace_entered`).
    #[cfg(test)]
    pub(super) fn check_peer_deadlines(&self, now: Instant) {
        self.peer_deadlines.check_held(&self.peers);
        let mut indexed: BTreeMap<(ConnectionGeneration, PeerDeadline), Instant> = BTreeMap::new();
        for (at, generation, kind) in self.peer_deadlines.entries(self.started) {
            let earliest = indexed.entry((generation, kind)).or_insert(at);
            *earliest = (*earliest).min(at);
        }
        let mut due = BTreeSet::new();
        let mut owed = Vec::new();
        for (&generation, peer) in self.peers.iter() {
            owed.clear();
            self.scan_peer_deadlines(peer, &mut owed);
            for &(kind, at) in &owed {
                let entry = indexed.get(&(generation, kind)).copied();
                assert!(
                    entry.is_some_and(|entry| entry <= at),
                    "connection {} owes a deadline ({kind:?}) at {} {:?} that the index holds at {:?}",
                    generation.get(),
                    if at > now { "now +" } else { "now -" },
                    if at > now {
                        at.saturating_duration_since(now)
                    } else {
                        now.saturating_duration_since(at)
                    },
                    entry.map(|entry| entry.saturating_duration_since(now)),
                );
                if at <= now {
                    due.insert((generation, kind));
                }
            }
        }
        let revalidated = self
            .peer_deadlines
            .revalidated
            .map_or(now, |revalidated| revalidated.min(now));
        for (&(generation, kind), &at) in &indexed {
            assert!(
                at > revalidated || due.contains(&(generation, kind)),
                "connection {} is not due for {kind:?}, yet the index would wait zero",
                generation.get(),
            );
        }
        // The wait ends at the earliest entry: an idle shrink there, once
        // the wait settled the index at `now` (`PeerDeadlines::settle`,
        // nothing visited or armed since), is armed at the instant it is
        // due or less than a cell of `SETTLE_GRID` before it, not at an
        // earlier one at which the coordinator would wake only to arm it
        // again.
        if let Some((at, generation, PeerDeadline::IdleShrink)) = self.peer_deadlines.first()
            && self.peer_deadlines.settled == Some(now)
            && at > revalidated
            && let Some(peer) = self.peers.get(&generation)
        {
            owed.clear();
            self.scan_peer_deadlines(peer, &mut owed);
            let due = owed
                .iter()
                .find(|(kind, _)| *kind == PeerDeadline::IdleShrink)
                .map(|(_, due)| *due);
            assert!(
                due.is_none_or(|due| due <= at || peer_deadlines::same_cell(self.started, at, due)),
                "connection {} owes its idle shrink at now + {:?}, yet the wait ends earlier, at now + {:?}",
                generation.get(),
                due.map(|due| due.saturating_duration_since(now)),
                at.saturating_duration_since(now),
            );
        }
    }

    /// Each deadline `peer` owes, by kind, past ones included, by the
    /// checks that act on it (tests).
    #[cfg(test)]
    fn scan_peer_deadlines(&self, peer: &Peer, owed: &mut Vec<(PeerDeadline, Instant)>) {
        use peer_deadlines::{end_instant, fire_instant};
        let cold = peer.cold.as_deref();
        let mut owe = |kind, at: Option<Instant>| {
            if let Some(at) = at {
                owed.push((kind, at));
            }
        };
        if let Some(wait) = cold
            .filter(|c| c.closing.is_none() || c.retire_code.is_some())
            .and_then(|c| c.end_wait.as_ref())
        {
            owe(
                PeerDeadline::CapacityWait,
                wait.limit(self.progress_at.line, self.limits.settings.bounds.credit),
            );
        }
        if cold.is_some_and(|c| c.retire_code.is_some()) {
            return;
        }
        if let Some((_, since)) = peer.closing() {
            owe(
                PeerDeadline::CloseFlush,
                end_instant(since, CLOSE_FLUSH_FALLBACK, true),
            );
            if cold.is_some_and(|c| c.grace_entered) {
                owe(
                    PeerDeadline::TlsGrace,
                    end_instant(since, peer_deadlines::TLS_TERMINAL_GRACE, false),
                );
            }
            return;
        }
        if peer.pending || !peer.connected {
            owe(
                PeerDeadline::Connect,
                peer.connect_at(self.started, self.limits.settings.bounds.connect),
            );
        }
        if let Some(since) = cold.and_then(|c| c.capacity_wait) {
            owe(
                PeerDeadline::CapacityWait,
                end_instant(
                    since.max(self.progress_at.credit),
                    self.limits.settings.bounds.credit,
                    true,
                ),
            );
        }
        owe(
            PeerDeadline::Takeover,
            cold.and_then(PeerCold::takes_over_at),
        );
        owe(
            PeerDeadline::KeepAlive,
            peer.keep_alive_at(peer.last_heard_or_packet(self.started), self.started),
        );
        if peer.shrink_listed && peer.connected && !peer.pending && cold.is_none() {
            owe(
                PeerDeadline::IdleShrink,
                fire_instant(
                    peer.idle_since(self.started),
                    peer_deadlines::IDLE_SHRINK,
                    false,
                ),
            );
        }
    }

    /// What the coordinator holds at rest, for the report of a replay that
    /// found nothing enabled: its lanes, its outbox and retained output,
    /// the connections it keeps visiting, its timers, the end its last
    /// pass would take and each connection's state. Tests.
    #[cfg(test)]
    pub(crate) fn rest_report(&self) -> String {
        let now = crate::mono::now();
        let peers: Vec<String> = self
            .peers
            .iter()
            .map(|(generation, peer)| {
                format!(
                    "{}: connected={} pending={} closing={:?} cold={} incoming={} outgoing={:?} session={:?}",
                    generation.get(),
                    peer.connected,
                    peer.pending,
                    peer.closing().map(|(code, _)| code),
                    peer.cold.is_some(),
                    peer.io.has_pending_incoming(),
                    peer.io.queued_first_bytes(),
                    peer.session.map(|session| session.get()),
                )
            })
            .collect();
        format!(
            "inputs={:?} acks={:?} control={:?} closing={:?} terminal={:?} lifecycle={:?} message_expiry={:?} deferred={:?} aside={:?} retries={} requested_releases={} pending_work={:?} outbox={} retained_output_empty={} pending_peers={:?} will_connects={} results_pending={} timers={:?} untried={} end={:?} tick={:?} peers=[{}]",
            self.inputs,
            self.ack_inputs,
            self.control_inputs,
            self.closing_inputs,
            self.terminal_inputs,
            self.lifecycle.all().map(|w| &w.input).collect::<Vec<_>>(),
            self.message_expiry_input,
            self.deferred_inputs,
            self.wide.iter().collect::<Vec<_>>(),
            self.deferred_retries,
            self.owner.releases_requested(),
            self.pending_work,
            self.owner.outbox().len(),
            self.retained_output.is_empty(),
            self.pending_peers
                .iter()
                .map(|g| g.get())
                .collect::<Vec<_>>(),
            self.will_connects.len(),
            self.writer.results_pending(),
            self.timers
                .iter()
                .map(|(_, due)| due.saturating_duration_since(now))
                .collect::<Vec<_>>(),
            self.untried_inputs(),
            self.after_pass(true, true, now),
            self.tick_obligation(),
            peers.join("; "),
        )
    }

    /// Until when the single-owner loop's `epoll_wait` may block after a
    /// pass at `now` that left nothing to poll: the end of the wait of
    /// `after_pass`, `None` for a wait only a signal ends.
    pub(super) fn idle_until(&self, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        self.check_peer_deadlines(now);
        #[cfg(test)]
        self.check_session_deadlines(now);
        let until = self.wait_bound(now);
        #[cfg(test)]
        self.check_scalar_deadlines(now, until);
        until
    }

    /// The open connections `listener` accepted.
    fn connections_of(&self, listener: ListenerId) -> usize {
        let open = self.listeners.get(listener.index()).map_or(0, |on| on.open);
        #[cfg(test)]
        assert_eq!(
            open,
            self.peers
                .values()
                .filter(|peer| peer.listener == listener)
                .count(),
            "the connections kept as open on a listener are those it accepted"
        );
        open
    }

    /// Whether the next accepted transport waits in the acceptor's lane
    /// instead of being taken: the hard limits (transports open, the
    /// retiring ones included, and pending session requests) leave it room,
    /// but its close credit is not there yet. Each live peer owes two
    /// places of the closing lane, each queued closing fact holds one, and
    /// so does each peer that left while its session Open is outstanding:
    /// the Open's late commit queues its two facts then. The credit
    /// returns when a closing fact is consumed or a pending Open is
    /// settled; a transport the hard limits refuse is taken and refused at
    /// once (`accept`).
    pub(super) fn accept_waits_for_close_credit(&self) -> bool {
        if self.peers.len() + self.retiring.len() >= self.limits.connections
            || self.session_requests.len() >= self.limits.connections
        {
            return false;
        }
        let queued = self.closing_inputs.len() + self.lifecycle.closes_waiting();
        let short = |owing: usize| {
            (self.peers.len() + 1 + owing)
                .checked_mul(2)
                .and_then(|required| required.checked_add(queued))
                .is_none_or(|required| required > self.limits.closing_inputs)
        };
        #[cfg(test)]
        assert_eq!(
            self.session_requests.departed(),
            self.session_requests
                .values()
                .filter(|pending| !self.peers.contains_key(&pending.connection))
                .count(),
            "the requests kept as departed are those whose connection left"
        );
        short(self.session_requests.departed())
    }

    /// Whether the next transports `listener` accepts wait: for close credit,
    /// or behind its newcomer.
    pub(super) fn accept_waits(&self, listener: ListenerId) -> bool {
        self.newcomers
            .iter()
            .any(|other| other.listener == listener)
            || self.accept_waits_for_close_credit()
    }

    /// The newcomer to serve now: one whose own room has come back, as the end
    /// of the connection it took it from is processed, else the first there is
    /// some room for.
    fn next_newcomer(&self) -> Option<usize> {
        if self.accept_waits_for_close_credit() {
            return None;
        }
        let own_room = |newcomer: &Newcomer| {
            newcomer.room_of.is_some_and(|taken| {
                !self.peers.contains_key(&taken) && !self.retiring.holds(taken)
            })
        };
        let some_room = |newcomer: &Newcomer| {
            newcomer.room_of.is_none() && !matches!(self.room(newcomer.listener), Room::Later)
        };
        let first = self.newcomers.iter().position(own_room);
        first.or_else(|| self.newcomers.iter().position(some_room))
    }

    /// Whether a transport that waited for room can now be served.
    pub(super) fn newcomer_is_ready(&self) -> bool {
        self.next_newcomer().is_some()
    }

    /// Serves the transports that wait for room as long as there is some: they
    /// come before those of the lanes. One that takes the room of a late
    /// connection keeps its turn until it has it.
    pub(super) fn accept_newcomers(&mut self) -> Result<(), Failure> {
        while let Some(index) = self.next_newcomer() {
            self.progress = self.progress.wrapping_add(1);
            let newcomer = &self.newcomers[index];
            if newcomer.room_of.is_none()
                && let Room::Late(of) = self.room(newcomer.listener)
            {
                let on = self.listeners.get(of.index());
                // None if that one had a place meanwhile: it looks again.
                let taken = on.and_then(|on| on.places.take_room());
                self.newcomers[index].room_of = taken.map(ConnectionGeneration::new);
                continue;
            }
            let newcomer = self.newcomers.remove(index);
            self.enter(newcomer.listener, newcomer.stream)?;
        }
        Ok(())
    }

    /// The room there is for the next transport of `listener`, which the
    /// broker or the listener bounds. The connections of a listener whose TLS
    /// handshake is not over never hold more of it than they leave, whatever
    /// its clients do: the other listeners have some. Those that are late do
    /// not count, as they leave theirs to a newcomer. That is done only when
    /// none is free: the listener's own come first, then the oldest of all.
    fn room(&self, listener: ListenerId) -> Room {
        let Some(on) = self.listeners.get(listener.index()) else {
            return Room::None;
        };
        if self.session_requests.len() >= self.limits.connections {
            return Room::None;
        }
        #[cfg(test)]
        assert_eq!(
            on.arriving,
            self.peers
                .values()
                .filter(|peer| peer.listener == listener && peer.is_arriving())
                .count(),
            "the arrivals of a listener are its connections whose handshake is not over"
        );
        // Retiring threads count against the same hard connection budget.
        let held = self.peers.len() + self.retiring.len();
        let of_broker = self.limits.connections.saturating_sub(held);
        let of_listener = on.max_connections.map_or(usize::MAX, |max| {
            max.saturating_sub(self.connections_of(listener))
        });
        let free = of_broker.min(of_listener);
        if on.arriving < free {
            return Room::Free;
        }
        let late = on.places.late();
        let of_all: usize = self.listeners.iter().map(|on| on.places.late()).sum();
        let left = (of_broker + of_all).min(of_listener.saturating_add(late));
        let arriving = on.arriving.saturating_sub(late);
        if arriving > 0 && arriving >= left {
            Room::Later
        } else if free > 0 {
            Room::Free
        } else if late > 0 {
            Room::Late(listener)
        } else if of_listener == 0 {
            Room::None
        } else {
            let first = self
                .listeners
                .iter()
                .filter_map(|on| Some((on.places.first_late()?, on.id)));
            match first.min_by_key(|(number, _)| *number) {
                Some((_, other)) => Room::Late(other),
                None if self.listeners.iter().any(|on| on.arriving > 0) => Room::Later,
                None => Room::None,
            }
        }
    }

    /// The handshake of `generation`, begun at `since`, is over. The CONNECT
    /// timeout counts from there too: the wait for a place is the broker's.
    fn authenticated(
        &mut self,
        generation: ConnectionGeneration,
        since: Instant,
        elapsed: Duration,
    ) -> Result<(), Failure> {
        let since = self.elapsed_ns(since);
        if let Some(peer) = self.peers.get_mut(&generation) {
            if peer.is_arriving()
                && let Some(on) = self.listeners.get_mut(peer.listener.index())
            {
                on.arriving -= 1;
            }
            peer.created_ns = since;
            self.peer_deadlines
                .arm(generation, peer, self.started, self.progress_at);
        }
        crate::events::lifecycle::tls_authenticated(
            &self.events,
            generation,
            elapsed.as_micros() as u64,
        )
        .map_err(event_failure)
    }

    fn transport_limits(&self) -> net::TransportLimits {
        net::TransportLimits {
            room: Some(self.input_room.clone()),
            ..self.limits.settings.bounds.transport()
        }
    }

    /// What a transport needs to become a TLS connection of `listener`; none
    /// on a plain one.
    fn secure_listener(&self, listener: ListenerId) -> Option<net::SecureListener> {
        let on = self.listeners.get(listener.index())?;
        Some(net::SecureListener {
            config: on.tls.clone()?,
            policy: self
                .security
                .as_ref()
                .filter(|_| on.mode.is_pinned())
                .map(|security| security.policy.clone()),
            min_version: on.min_tls_version,
            places: Arc::clone(&on.places),
            websocket: on.websocket.clone(),
            handshake_timeout: self.limits.settings.bounds.tls_handshake,
            limits: self.transport_limits(),
            clock: self.clock.clone(),
            #[cfg(feature = "test-hooks")]
            trace: (self.hooks.clone(), self.events.clone()),
        })
    }

    /// Takes the transport `stream` of `listener`, whether it has become a
    /// peer. When there is no room yet (`Runtime::room`) it waits for some
    /// (`accept_newcomers`); it is refused when none can come.
    fn accept(
        &mut self,
        listener: ListenerId,
        stream: std::net::TcpStream,
    ) -> Result<bool, Failure> {
        self.sys.counts.sockets += 1;
        if matches!(self.room(listener), Room::Late(_) | Room::Later) {
            self.newcomers.push(Newcomer {
                listener,
                stream,
                room_of: None,
            });
            return Ok(false);
        }
        self.enter(listener, stream)
    }

    /// Makes a peer of the transport `stream` of `listener`, or refuses it at a
    /// limit.
    fn enter(
        &mut self,
        listener: ListenerId,
        stream: std::net::TcpStream,
    ) -> Result<bool, Failure> {
        // Retiring threads count against the same hard connection budget.
        let full = self.peers.len() + self.retiring.len() >= self.limits.connections;
        let listener_full = self
            .listeners
            .get(listener.index())
            .and_then(|held| held.max_connections)
            .is_some_and(|max| self.connections_of(listener) >= max);
        let close_reserved = self
            .peers
            .len()
            .checked_add(1)
            .and_then(|peers| peers.checked_mul(2))
            .and_then(|future| {
                future.checked_add(self.closing_inputs.len() + self.lifecycle.closes_waiting())
            })
            .is_some_and(|required| required <= self.limits.closing_inputs);
        let sessions_full = self.session_requests.len() >= self.limits.connections;
        let code = if full || !close_reserved || sessions_full {
            Some("connection_limit")
        } else {
            listener_full.then_some("listener_connection_limit")
        };
        if let Some(code) = code {
            let _ = stream.shutdown(std::net::Shutdown::Both);
            crate::events::lifecycle::connection_refused(&self.events, code)
                .map_err(event_failure)?;
            return Ok(false);
        }
        self.generation = self
            .generation
            .checked_next()
            .map_err(|_| Failure::plain("generation_exhausted"))?;
        let ready = (self.ready_peers.clone(), self.generation.get());
        let source = stream.peer_addr().ok().map(|address| address.ip());
        let secure = self.secure_listener(listener);
        let tls = secure.is_some();
        let on = self.listeners.get(listener.index());
        let websocket = on.and_then(|on| on.websocket.clone());
        let io = match (secure, websocket) {
            (Some(secure), _) => net::spawn_tls(stream, secure, self.wake.clone(), Some(ready)),
            (None, Some(websocket)) => net::spawn_websocket(
                stream,
                self.clock.clone(),
                self.wake.clone(),
                ready,
                self.system_clock,
                self.transport_limits(),
                websocket,
            ),
            (None, None) => net::spawn_with_ready(
                stream,
                self.clock.clone(),
                self.wake.clone(),
                ready,
                self.system_clock,
                self.transport_limits(),
            ),
        }
        .map_err(|_| Failure::plain("socket_spawn"))?;
        let sendbuf = io.send_buffer_bytes();
        let now_ns = self.elapsed_ns(crate::mono::now());
        self.pending_peers.insert(self.generation);
        if let Some(on) = self.listeners.get_mut(listener.index()) {
            on.open += 1;
            if tls {
                on.arriving += 1;
            }
        }
        self.peers.insert(
            self.generation,
            Peer {
                io,
                created_ns: if tls { u64::MAX } else { now_ns },
                connect_taken_ns: u64::MAX,
                last_packet_ns: now_ns,
                ingress: 0,
                arrived: Arrived::default(),
                opened_by_seq: 0,
                session: None,
                receiving: None,
                cold: None,
                connect_expiry: SessionExpiry::OnDisconnect,
                max_packet: 268_435_455,
                receive_maximum: self.limits.settings.window(),
                window: self.limits.settings.window(),
                keep_alive: 0,
                version: None,
                bridge: false,
                connected: false,
                pending: false,
                will_managed: false,
                has_opened_by: false,
                shrink_listed: false,
                armed: 0,
                deadline_due: false,
                read_deferred: ReadDeferral::NONE,
                active_ns: now_ns,
                held: [0; PeerDeadline::ALL.len()],
                last_frame: FrameLink::NONE,
                live_given: false,
                listener,
                source,
                auth: security::PeerAuth::Anonymous,
            },
        );
        if let Some(peer) = self.peers.get_mut(&self.generation) {
            self.peer_deadlines
                .arm(self.generation, peer, self.started, self.progress_at);
        }
        crate::events::lifecycle::connection_opened(&self.events, self.generation, sendbuf)
            .map_err(event_failure)?;
        Ok(true)
    }
    fn queue(&mut self, input: Input) -> Result<(), Failure> {
        #[cfg(feature = "model-trace")]
        match &input {
            Input::ConnectionClosed { connection } => self.trace_finish_close(*connection),
            Input::FrameResult {
                effect,
                connection,
                progress: FrameProgress::Failed,
            } => self.trace_close_failed(*effect, *connection),
            _ => {}
        }
        if matches!(
            input,
            Input::WorkPage { .. }
                | Input::MessagesExpired { .. }
                | Input::Recovery { .. }
                | Input::Packet {
                    packet: InboundPacket::Subscribe { .. },
                    ..
                }
        ) {
            self.message_clock_needed = true;
        }
        if let Input::RevokeSession { guard } = &input {
            if !self.lifecycle.holds(&input) {
                // The revocation supersedes a waiting expiry of its
                // session: the waiting expiries stay within their bound,
                // and none is left stale behind it. The expiry timer stays
                // marked queued: the session's end retires it.
                self.lifecycle.cancel_expiries(guard.session);
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                if let Some(timer) = self.expiry_timers.get_mut(&guard.session) {
                    timer.queued = true;
                    self.session_deadlines.forget(guard.session, timer);
                }
                self.queue_expiry(input);
            }
            return Ok(());
        }
        if matches!(input, Input::ExpireSession { .. }) {
            if !self.lifecycle.holds(&input) {
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                self.queue_expiry(input);
            }
            return Ok(());
        }
        if Self::terminal_input(&input) {
            let eid = Self::terminal_effect(&input);
            if eid.is_some_and(|id| self.terminal_effects.contains_key(&id))
                && self.terminal_inputs.iter().any(|queued| queued == &input)
            {
                return Ok(());
            }
            if self.terminal_inputs.len() >= self.limits.terminal_inputs {
                return Err(Failure::plain("terminal_input_budget"));
            }
            if let Some(id) = eid {
                *self.terminal_effects.get_or_insert_default(id) += 1;
            }
            self.terminal_inputs.push_back(input);
            self.session_cardinality_dirty = true;
            return Ok(());
        }
        if Self::closing_input(&input) {
            // At most one close and one explicit end per configured
            // transport: the close in the closing lane, the end in the
            // lifecycle queue, under one bound.
            let lifecycle = !matches!(input, Input::ConnectionClosed { .. });
            if (lifecycle && self.lifecycle.holds(&input))
                || (!lifecycle
                    && closing_generation(&input).is_some_and(|g| self.closing_inputs.holds(g)))
            {
                return Ok(());
            }
            if self.closing_inputs.len() + self.lifecycle.closes_waiting()
                >= self.limits.closing_inputs
            {
                return Err(Failure::plain("closing_input_budget"));
            }
            if lifecycle {
                self.queue_lifecycle_close(input);
            } else {
                self.closing_inputs.push_back(input);
            }
            self.session_cardinality_dirty = true;
            return Ok(());
        }
        if lane::is_open(&input) {
            self.queue_open(input);
            return Ok(());
        }
        if self.maintenance_input(&input) {
            if self.control_room() == 0 {
                return Err(Failure::plain("core_control_input_budget"));
            }
            if matches!(input, Input::DiscoverWills) {
                self.ask_for_wills();
            } else {
                self.control_inputs.push_back(input);
            }
            return Ok(());
        }
        if Self::writer_input(&input) {
            if self.inputs.total() >= WRITER_INPUTS && self.writer_input_count() >= WRITER_INPUTS {
                return Err(Failure::plain("writer_input_budget"));
            }
        } else if matches!(input, Input::Deadline { .. }) {
            if self.inputs.total() >= DEADLINE_INPUTS
                && self.ordinary_deadline_count() >= DEADLINE_INPUTS
            {
                return Err(Failure::plain("deadline_input_budget"));
            }
        } else if self.ordinary_room() == 0 {
            return Err(Failure::plain("core_input_budget"));
        }
        // A sealed generation queues nothing more: its inputs were
        // counted once at its seal (`seal_inputs`).
        debug_assert!(
            input_connection(&input)
                .is_none_or(|generation| !self.closing_generations.contains_key(&generation)),
            "an input queued for a sealed generation"
        );
        if matches!(
            input,
            Input::ObservedPuback { .. } | Input::ObservedQos2Ack { .. }
        ) {
            self.ack_inputs.push_back(input);
        } else {
            self.inputs.push_back(input);
        }
        Ok(())
    }
    /// Whether a business packet of this connection must wait with its
    /// transport. The last places of the ordinary lane are kept for the
    /// packets that release capacity, and a connection has at most its
    /// announced window of business packets waiting in the core: beyond
    /// it the backlog stays in its socket, where it slows its peer, and
    /// cannot fill the lane (record 0046). Within the window the
    /// publications of a client that respects Receive Maximum are all
    /// taken, so the PUBREL or PUBACK it sends after them is never held
    /// behind one of them.
    fn business_waits(&self, generation: ConnectionGeneration) -> bool {
        self.ordinary_room() < self.business_reserve
            || (!self.deferred_by_conn.is_empty()
                && self.deferred_by_conn.get(&generation).copied().unwrap_or(0)
                    >= usize::from(self.limits.settings.window()))
    }

    /// Whether a packet of this connection that its broker answers with a
    /// frame to it (`answered_with_frame`) waits with its transport, as
    /// the `answers`-th such packet of this visit: a client that does not
    /// read is owed at most one frame beyond what its output can take, so
    /// a few of them cannot fill the shared effect box (whose slots every
    /// open, admission, revocation and Will needs). Asked only once the
    /// output refused a frame or a frame of this visit is owed: the first
    /// such packet of a visit waits only when the output refused and a
    /// frame of the connection is still owed (in the effect box, or a
    /// packet of it in a lane of the core); each further one once the
    /// visit owes as many frames as the output can take (`room`, read
    /// once a visit). A client that reads keeps its room and never waits.
    /// Past the limit of its end, a connection is read to its end.
    #[cold]
    #[inline(never)]
    fn answer_waits(
        &self,
        generation: ConnectionGeneration,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        let Some(peer) = self
            .peers
            .get(&generation)
            .filter(|peer| peer.output_awaited())
        else {
            return false;
        };
        if answers == 0 {
            let of = |input: &Input| input_connection(input) == Some(generation);
            return self.inputs.all().any(of)
                || self.ack_inputs.iter().any(of)
                || self.deferred_inputs.iter().any(of)
                || self.wide.iter().any(of)
                || self.owner.outbox().pending().any(|pending| {
                    matches!(
                        pending.effect(),
                        Effect::EmitFrame { connection, .. } if connection.generation == generation
                    )
                });
        }
        answers >= *room.get_or_insert_with(|| peer.io.output_room().unwrap_or(usize::MAX))
    }

    /// Whether the broker answers the packet of first byte `first` with a
    /// frame to its sender (`answer_waits`): a PINGREQ, a PUBREL (known or
    /// not), a QoS 1 or 2 PUBLISH (admitted, refused or repeated), a PUBREC
    /// (a PUBREL, again for each copy), a SUBSCRIBE or an UNSUBSCRIBE. A
    /// PUBACK, a PUBCOMP, a QoS 0 PUBLISH and a DISCONNECT are not: what
    /// they free may send a delivery, which its window bounds.
    #[inline]
    fn answered_with_frame(first: u8) -> bool {
        match first >> 4 {
            3 => first & 0x06 != 0,
            5 | 6 | 8 | 10 | 12 => true,
            _ => false,
        }
    }

    /// Whether the `answers`-th packet of this visit answered with a frame
    /// waits (`answer_waits`); the first of a visit costs one atomic load
    /// unless the output already refused. A packet answered by no frame
    /// is told apart at the call site, by its first byte.
    #[inline(always)]
    fn answer_held(
        &self,
        generation: ConnectionGeneration,
        first: u8,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        Self::answered_with_frame(first) && self.framed_answer_held(generation, answers, room)
    }

    /// `answer_held` for a packet answered with a frame.
    fn framed_answer_held(
        &self,
        generation: ConnectionGeneration,
        answers: usize,
        room: &mut Option<usize>,
    ) -> bool {
        (answers != 0
            || self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.output_refused()))
            && self.answer_waits(generation, answers, room)
    }

    fn note_deferred_push(&mut self, input: &Input) {
        if let Some(conn) = deferral_connection(input) {
            *self.deferred_by_conn.get_or_insert_default(conn) += 1;
        }
        if Self::is_route_packet(input) {
            self.deferred_route_packets += 1;
        }
        self.will_read_waits |= matches!(input, Input::DiscoverWills);
    }

    fn note_deferred_pop_of(&mut self, conn: ConnectionGeneration) {
        if let Some(count) = self.deferred_by_conn.get_mut(&conn) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.deferred_by_conn.remove(&conn);
            }
        }
        if self
            .peers
            .get(&conn)
            .and_then(|peer| peer.cold.as_deref())
            .is_some_and(|cold| cold.end_wait.is_some())
        {
            self.pending_peers.insert(conn);
        }
    }

    /// Whether `input` of `connection`, which has deferred inputs, waits
    /// behind them. A business packet does. A PUBREL commutes with every
    /// packet of its connection but the PUBLISH of its own identifier: it
    /// passes a deferred publication of another identifier (whose slot its
    /// release may free), and waits behind one of its own, which the
    /// client sent before it and which must be judged before the release.
    #[cold]
    fn waits_behind_deferred(&self, connection: ConnectionGeneration, input: &Input) -> bool {
        let Input::Packet {
            packet: InboundPacket::Pubrel { packet_id },
            ..
        } = input
        else {
            return true;
        };
        let mut waiting = self.deferred_inputs.iter().chain(self.wide.iter());
        waiting.any(|deferred| {
            matches!(deferred, Input::Packet {
                connection: waiting,
                packet: InboundPacket::Publish { packet_id: Some(id), .. },
                ..
            } if *waiting == connection && id == packet_id)
        })
    }

    /// Behind those of its connection, in the line or aside.
    fn push_deferred_back(&mut self, input: Input) {
        self.note_deferred_push(&input);
        if let Some(input) = self.wait_aside(input) {
            self.deferred_inputs.push_back(input);
            self.offer_wide_place(None);
        }
    }

    /// Back to the head, behind the page of a Will that waits there. The
    /// deadlines of the retained messages kept go in their order.
    fn push_deferred_front(&mut self, input: Input) {
        self.note_deferred_push(&input);
        let page = usize::from(self.will_page_waits());
        let earlier = if let Input::Deadline { token, .. } = &input {
            (self.deferred_inputs.iter().skip(page))
                .take_while(|other| matches!(other, Input::Deadline { token: t, .. } if t < token))
                .count()
        } else {
            0
        };
        let at = page + earlier;
        self.deferred_inputs.insert(at, input);
        self.offer_wide_place(None);
    }

    fn pop_deferred_front(&mut self) -> Option<Input> {
        self.deferred_refusal = None;
        let front = self.deferred_inputs.front()?;
        if Self::is_route_packet(front) {
            self.deferred_route_packets -= 1;
        }
        self.will_read_waits &= !matches!(front, Input::DiscoverWills);
        if let Some(conn) = deferral_connection(front) {
            self.note_deferred_pop_of(conn);
        }
        self.deferred_inputs.pop_front()
    }

    /// The next ordinary input: an observed acknowledgement first, at most
    /// `ACK_SHARE` in a row while an ordinary input may be taken too (the
    /// cursor `ack_streak` carries across passes), then the oldest ordinary
    /// input. A lane whose head is parked gives nothing until the head's
    /// release (`lane::Ordered`). The pop is the value returned: the input
    /// moves once, from its lane to the caller's slot.
    #[inline]
    fn pop_ordinary_input(&mut self) -> Option<Input> {
        let ordinary = self.front_selectable(&self.inputs);
        if (self.ack_streak < ACK_SHARE || !ordinary) && self.front_selectable(&self.ack_inputs) {
            self.ack_streak = self.ack_streak.saturating_add(1);
            return self.ack_inputs.pop_front();
        }
        if !ordinary {
            return None;
        }
        self.ack_streak = 0;
        if let Some(Input::WorkAvailable { session }) = self.inputs.front() {
            let session = *session;
            #[cfg(test)]
            if KEEP_WORK_FLAG_AFTER_POP.with(std::cell::Cell::get) {
                return self.inputs.pop_front();
            }
            self.queued_work_sessions.remove(&session);
            #[cfg(test)]
            WORK_TURNS.with(|turns| turns.borrow_mut().push(session));
        }
        self.inputs.pop_front()
    }

    /// The next input of a pass when a lane ahead of the ordinary ones is
    /// not empty, in their order: a deferred packet a wake retries, a
    /// control input, a transport's close and a terminal input within the
    /// budgets of the pass, the lifecycle set planned now (`lifecycle_plan`),
    /// the message expiry, then the ordinary inputs.
    /// As in [`Self::pop_ordinary_input`], each lane's pop is the value
    /// returned.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn pop_selected_input(
        &mut self,
        from_retry: &mut bool,
        control_budget: &mut usize,
        closing_budget: &mut usize,
        terminal_budget: &mut usize,
        expiry_turn: &mut bool,
    ) -> Result<Option<Input>, Failure> {
        // The members of a set the lifecycle choice admitted go first, one
        // after the other, until the set is stepped (record 0069).
        if !self.lifecycle.is_empty()
            && let Some(member) = self.lifecycle.take_planned()
        {
            return Ok(Some(member));
        }
        // A wake serves the oldest packet that waits, ahead of everything
        // else and without moving the others, but for the lifecycle
        // operations that it lets go. That may hand the box on, which may
        // close a client and serve this line: the wake is read again.
        if self.head_lets_others_go() && self.lifecycle_goes()? {
            return Ok(self.lifecycle.take_planned());
        }
        if self.gives_way_to_live() {
            self.deferred_retries = 0;
        }
        if self.deferred_retries > 0 {
            if let Some(head) = self.deferred_inputs.front() {
                self.others_went &= !Self::is_subscription_change(head);
                *from_retry = true;
                let head = self.pop_deferred_front();
                // All of those behind it, whenever they came: if it needs no
                // command, no answer comes after it that would wake them.
                self.deferred_retries = self.deferred_inputs.len();
                self.line_packet_taken(head.as_ref().and_then(deferral_connection));
                return Ok(head);
            }
            self.deferred_retries = 0;
        }
        if *control_budget > 0 && !self.control_inputs.is_empty() {
            // As at the head of that line.
            if matches!(self.control_inputs.front(), Some(Input::DiscoverWills))
                && self.lifecycle_goes()?
            {
                return Ok(self.lifecycle.take_planned());
            }
            *control_budget -= 1;
            return Ok(self.control_inputs.pop_front());
        }
        if *closing_budget > 0 {
            *closing_budget -= 1;
            let closing = self.pop_closing_input();
            if closing.is_some() {
                return Ok(closing);
            }
        }
        if *terminal_budget > 0 {
            *terminal_budget -= 1;
            if !self.terminal_inputs.is_empty() {
                return Ok(self.pop_terminal_input());
            }
        }
        // The lifecycle operations: the set `plan` admits now, if any, its
        // first member taken here, the others ahead of everything until
        // the set is stepped.
        if !self.lifecycle.is_empty() && self.lifecycle_plan()? {
            return Ok(self.lifecycle.take_planned());
        }
        if *expiry_turn && self.message_expiry_input.is_some() {
            *expiry_turn = false;
            self.reload.expired_taken = false;
            self.scalars_moved();
            return Ok(self.message_expiry_input.take());
        }
        // The deliveries a policy reload purged, apart from the sweep's.
        if let Some(expired) = self.reload_expired_take() {
            return Ok(Some(expired));
        }
        Ok(self.pop_ordinary_input())
    }

    /// Advances a SUBSCRIBE or UNSUBSCRIBE served as several requests of
    /// the core: gives the core the next unit request once the previous one
    /// is answered, then sends the one acknowledgement of the whole. What
    /// cannot be done now (no room in the lane, a full output lane) is done
    /// on a later turn.
    fn serve_requests(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let room = self.ordinary_room();
        let shards_active = self.shards.is_some();
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let Some(cold) = p.cold.as_mut() else {
            return Ok(());
        };
        if cold.closing.is_some() {
            return Ok(());
        }
        let Some(requests) = cold.requests.as_mut() else {
            return Ok(());
        };
        if requests.awaiting {
            return Ok(());
        }
        if !requests.left.is_read(&requests.body) && room < 2 {
            return Ok(());
        }
        if let Some(mut packet) = requests
            .left
            .next_request(&requests.body, &mut requests.codes)
            .map_err(|error| Failure::plain(error.code()))?
        {
            // Each unit request is authorized as a request of its own. An
            // UNSUBSCRIBE was, whole, when it came (`packet_at`).
            if let Some(security) = &self.security
                && let InboundPacket::Subscribe {
                    filters, denied, ..
                } = &mut packet
            {
                let Some(principal) = p.io.principal() else {
                    return self.close(generation, "tls_principal_missing");
                };
                *denied = security.policy.denied_filters(principal, filters);
                if *denied != 0 && !std::mem::replace(&mut requests.denied, true) {
                    self.events
                        .emit("authorization_refused", subscribe_denied(generation))
                        .map_err(event_failure)?;
                }
            }
            requests.awaiting = true;
            p.ingress = p
                .ingress
                .checked_add(1)
                .ok_or_else(|| Failure::plain("ingress_exhausted"))?;
            let ingress_order = p.ingress;
            self.progress = self.progress.wrapping_add(1);
            self.note_end_progress(generation);
            return self.queue(Input::Packet {
                connection: generation,
                ingress_order,
                packet,
            });
        }
        // Every unit request is answered: one code per filter, in the order
        // of the request.
        let version = p.version.unwrap_or_default();
        let unsubscribe = requests.left.unsubscribe;
        let silent = unsubscribe && version == codec::Version::V311;
        if !silent && requests.codes.len() != requests.left.filters {
            return Err(Failure::plain("requests_answers_mismatch"));
        }
        let Ok(bytes) = codec::encode_filter_ack(
            version,
            requests.left.packet_id,
            unsubscribe,
            &requests.codes,
        ) else {
            return self.close(generation, "failure_without_wire_ack");
        };
        #[cfg(feature = "mutants")]
        let bytes = crate::mutant::assembled_suback(version, unsubscribe, bytes);
        let length = requests.length;
        let kept = Arrived::kept(length, bytes.len());
        let write = net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from(bytes),
            payload: None,
            report: if kept > 0 {
                net::WriteReport::Complete
            } else {
                net::WriteReport::None
            },
            live: None,
        };
        let sent = if shards_active && !unsubscribe {
            p.io.try_send_suback(write)
        } else {
            p.io.try_send_outgoing(write)
        };
        if sent.is_ok() {
            let notify_session = (!unsubscribe).then_some(p.session).flatten();
            cold.requests = None;
            p.arrived.answered(length, kept);
            p.gc_cold();
            self.progress = self.progress.wrapping_add(1);
            if let Some(session) = notify_session {
                owe_suback(&mut self.owner, self.shards.as_mut(), session, false);
                if !shards_active || self.pending_suback_notify.remove(&session) {
                    self.notify_work(session)?;
                }
            }
        }
        Ok(())
    }

    /// A packet the core handed back waits in order. One that was the
    /// retried head goes back to the head, and the retries stop: what is
    /// behind it waits for the same thing or for its turn.
    fn defer(
        &mut self,
        packet: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
        retried: bool,
    ) {
        if retried || self.deferred_inputs.is_empty() {
            self.deferred_refusal = Some(self.park(need));
        }
        // A change that waits for operations that change the routes has let
        // them go before it.
        if (retried || self.deferred_inputs.is_empty())
            && Self::is_subscription_change(&packet)
            && self.owner.lifecycle_mutates_routes()
        {
            self.others_went = true;
        }
        if retried {
            // The place stays kept for it if it was.
            #[cfg(test)]
            DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(refused.get() + 1));
            self.deferred_retries = 0;
            self.push_deferred_front(packet);
            if self.will_read_waits && self.head_waits_for_a_client() {
                self.will_read_goes_past();
            }
        } else {
            self.push_deferred_back(packet);
        }
    }
    /// Whether the head of the line waits for an exchange. A client may keep one
    /// as long as it likes, and a Will takes none. The room of a content comes
    /// back with the answer of the store.
    fn head_waits_for_a_client(&self) -> bool {
        (self.deferred_refusal).is_some_and(|park| park.need.resource == Resource::ExchangeSlots)
    }
    /// The read of the Wills leaves the line, whose head waits for a client.
    #[cold]
    fn will_read_goes_past(&mut self) {
        self.will_read_waits = false;
        (self.deferred_inputs).retain(|input| !matches!(input, Input::DiscoverWills));
        self.control_inputs.push_back(Input::DiscoverWills);
    }
    /// The page of Wills that waits for the subscription changes, for a
    /// lifecycle operation which may move the routes, or for room, waits as
    /// a PUBLISH does, at the head: the next page is read only once this one
    /// is answered, so at most one passes each packet.
    fn defer_will_page(&mut self, page: Input) {
        self.deferred_retries = 0;
        self.deferred_refusal = None;
        self.push_deferred_front(page);
    }

    /// A Will of `page` is planned, and more are behind it: they go on now,
    /// ahead of the line. One put off is told here, since the next one takes
    /// its place in the owner.
    #[cold]
    #[inline(never)]
    fn will_page_goes_on(&mut self, page: Input) -> Result<(), Failure> {
        self.defer_will_page(page);
        self.deferred_retries = self.deferred_inputs.len();
        self.tell_will_deferred()
    }

    fn tell_will_deferred(&mut self) -> Result<(), Failure> {
        let deferred = self.owner.will_status().deferred;
        if deferred != self.last_will_deferred {
            self.will_deferred_changed(deferred)?;
        }
        Ok(())
    }

    /// Whether a test keeps every effect in the box (`hold_effects`).
    #[inline(always)]
    fn effects_held(&self) -> bool {
        #[cfg(test)]
        {
            self.hold_effects
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    /// The close condition of `generation` (`ClosingGeneration::is_settled`),
    /// which holds for a generation not sealed or already retired. Tests.
    #[cfg(test)]
    fn closing_settled(&self, generation: ConnectionGeneration) -> bool {
        self.closing_generations
            .get(&generation)
            .is_none_or(|closing| closing.is_settled(&self.owner))
    }

    /// The generation a CONNECT of `successor` for `client_id` waits for,
    /// if any: the connection of an earlier CONNECT of the same Client
    /// Identifier (earlier by arrival, `SessionRequests`, whatever the
    /// order of the sockets) whose open is outstanding; the incumbent of the session the identifier
    /// names while its peer is in the table, unbound by the owner or not
    /// (the barrier pump closes it, `live_incumbent`); or that incumbent
    /// sealed while its close condition does not hold or its close intent
    /// is not yet in the lifecycle order (`intent_queued`). The Will barrier is
    /// sent, its answer consumed, its open stepped and its next deadline
    /// computed (`will_barrier_due`) only while it is none.
    fn takeover_blocked_by(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        if let Some(earlier) = self.session_requests.earliest_of(client_id)
            && earlier.connection != successor
        {
            return Some(earlier.connection);
        }
        let old = self.incumbent_of(client_id, successor)?;
        if self.peers.contains_key(&old)
            || self
                .closing_generations
                .get(&old)
                .is_some_and(|closing| closing.intent_queued || !closing.is_settled(&self.owner))
        {
            return Some(old);
        }
        None
    }

    /// Whether `guard` names the session as it is held now: the same
    /// session, opened by the same operation. Read only on a definitive
    /// refusal of a session end.
    #[cold]
    fn session_is_current(&self, guard: SessionGuard) -> bool {
        self.session_ids.contains(&guard.session)
            && self
                .sessions
                .values()
                .any(|held| held.id == guard.session && held.opened_by == guard.opened_by)
    }

    /// The incumbent of the session `client_id` names, other than
    /// `successor`.
    #[inline]
    fn incumbent_of(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        let session = self.sessions.get(client_id)?.id;
        self.incumbents
            .get(&session)
            .copied()
            .filter(|old| *old != successor)
    }

    /// Whether `client_id`'s session belongs to another principal than the
    /// one the CONNECT of `generation` established: the owner of the
    /// session the coordinator holds, or the principal of the connection
    /// that holds it now. Only the owner may take a session over; the
    /// store's comparison at Open stays the authority.
    fn foreign_session(&self, generation: ConnectionGeneration, client_id: &[u8]) -> bool {
        let Some(principal) = self
            .peers
            .get(&generation)
            .map(|peer| peer.auth.principal())
        else {
            return false;
        };
        let owner_differs = self
            .sessions
            .get(client_id)
            .and_then(|cached| self.owner.session_owner(cached.id))
            .is_some_and(|owner| owner.map(SharedBytes::as_slice) != principal);
        owner_differs
            || self
                .live_incumbent(client_id, generation)
                .and_then(|old| self.peers.get(&old))
                .is_some_and(|incumbent| incumbent.auth.principal() != principal)
    }

    /// A CONNECT found, after it was admitted, that the session it would
    /// take over belongs to another principal: it is refused, its incumbent
    /// untouched.
    fn refuse_foreign_takeover(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        self.will_connects.remove(&generation);
        let max_packet = self
            .peers
            .get(&generation)
            .map_or(usize::MAX, |peer| peer.max_packet as usize);
        self.connect_refusal(
            generation,
            "session_owner",
            crate::auth::gate::REFUSAL,
            max_packet,
        )
    }

    /// The incumbent of `client_id`'s session whose peer is still in the
    /// table: a CONNECT taking the session over closes it.
    fn live_incumbent(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        self.incumbent_of(client_id, successor)
            .filter(|old| self.peers.contains_key(old))
    }

    /// Whether a publication of `packet_id` on `session` is fresh: no
    /// exchange of it is owed a PUBREL (`Owner::awaits_release`). A
    /// duplicate of one awaiting its PUBREL is not, nor one whose PUBREC,
    /// sent once, is held again behind earlier answers (a held repeat: the
    /// client may already release it); one whose first PUBREC is not out
    /// is.
    fn fresh_publication(
        &self,
        session: Option<SessionId>,
        packet_id: mqttiumd_contract::ids::InboundPacketId,
    ) -> bool {
        !session.is_some_and(|session| self.owner.awaits_release(session, packet_id))
    }

    /// Seals `generation` (I1): its deferred inputs leave `deferred_inputs`
    /// in their order. A fresh publication is discarded and suppresses a
    /// later PUBREL of its identifier; a PUBREL suppressed, or of no
    /// exchange, is discarded; a PUBREL of a known exchange goes to the
    /// front of the ordinary lane, ahead of its connection's later inputs,
    /// where the core consumes it (a release short of capacity is recorded
    /// on its exchange, never deferred). Then its inputs in the lanes are
    /// counted once: its close waits for them. The line has something of it
    /// only when the limit of `EndWait` was reached; `not_taken` counts the
    /// publications discarded.
    #[cold]
    #[inline(never)]
    fn seal_inputs(
        &mut self,
        generation: ConnectionGeneration,
        closing: &mut ClosingGeneration,
        not_taken: &mut [u32; 3],
    ) {
        self.back_to_line(generation);
        if !self.deferred_inputs.is_empty() {
            let mut releases = Vec::new();
            let mut index = 0;
            let mut head_removed = false;
            while index < self.deferred_inputs.len() {
                if input_connection(&self.deferred_inputs[index]) != Some(generation) {
                    index += 1;
                    continue;
                }
                head_removed |= index == 0;
                let input = self.deferred_inputs.remove(index).expect("indexed");
                if deferral_connection(&input).is_some() {
                    self.note_deferred_pop_of(generation);
                }
                if Self::is_route_packet(&input) {
                    self.deferred_route_packets -= 1;
                }
                match &input {
                    Input::Packet {
                        packet: InboundPacket::Publish { packet_id, qos, .. },
                        ingress_order,
                        ..
                    } => {
                        let fresh =
                            packet_id.is_none_or(|id| self.fresh_publication(closing.session, id));
                        if fresh {
                            not_taken[*qos as usize] += 1;
                        }
                        if fresh && let Some(id) = packet_id {
                            closing.suppress(*id, *ingress_order);
                        }
                    }
                    Input::Packet {
                        packet: InboundPacket::Pubrel { packet_id },
                        ingress_order,
                        ..
                    } if !closing.suppresses(*packet_id, *ingress_order)
                        && closing.session.is_some_and(|session| {
                            self.owner.exchange(session, *packet_id).is_some()
                        }) =>
                    {
                        releases.push(input);
                    }
                    _ => {}
                }
            }
            if head_removed {
                self.others_went = false;
                self.deferred_retries = self.deferred_inputs.len();
                self.progress_at.line = crate::mono::now();
            }
            for release in releases.into_iter().rev() {
                self.inputs.push_front(release);
            }
        }
        self.wide_turn_ends(generation);
        let undisposed = self
            .inputs
            .all()
            .chain(self.ack_inputs.iter())
            .filter(|input| input_connection(input) == Some(generation))
            .count();
        closing.undisposed_inputs = u32::try_from(undisposed).unwrap_or(u32::MAX);
    }

    /// An input taken from its lane while a generation is closing (cold):
    /// one of a sealed generation is disposed of (`Some`), and discarded
    /// here (`Some(true)`) when it is a PUBREL its generation suppressed.
    #[cold]
    #[inline(never)]
    fn sealed_input_taken(&mut self, input: &Input) -> Option<bool> {
        let generation = input_connection(input)?;
        let closing = self.closing_generations.get_mut(&generation)?;
        closing.undisposed_inputs = closing.undisposed_inputs.saturating_sub(1);
        let discarded = matches!(
            input,
            Input::Packet {
                packet: InboundPacket::Pubrel { packet_id },
                ingress_order,
                ..
            } if closing.suppresses(*packet_id, *ingress_order)
        );
        if closing.undisposed_inputs == 0 || discarded {
            self.closes_may_settle();
        }
        Some(discarded)
    }

    /// The generation whose closing record retires once `input`, a fact of
    /// the closing lane just taken, is applied: its last closing fact, its
    /// open resolved (cold).
    #[cold]
    #[inline(never)]
    fn terminal_closing_fact(&self, input: &Input) -> Option<ConnectionGeneration> {
        let generation = closing_generation(input)?;
        let closing = self.closing_generations.get(&generation)?;
        // Its other closing fact, if any, waits in the other queue: the
        // transport's close in the closing lane, the lifecycle close in the
        // lifecycle queue (one per generation, the one being stepped when
        // `input` is it).
        let lifecycle_close = !matches!(input, Input::ConnectionClosed { .. });
        (!closing.opening
            && !self.closing_inputs.holds(generation)
            && (lifecycle_close || !self.lifecycle.has_close_of(generation)))
        .then_some(generation)
    }

    /// Retires the closing record of `generation`: exactly once, at its
    /// last closing fact applied, or when its open resolves after it. Its
    /// session's incumbent is cleared if it is still this generation.
    #[cold]
    #[inline(never)]
    fn retire_closing(&mut self, generation: ConnectionGeneration) {
        if let Some(closing) = self.closing_generations.remove(&generation)
            && let Some(session) = closing.session
            && self.incumbents.get(&session) == Some(&generation)
        {
            self.incumbents.remove(&session);
        }
    }

    /// The request of `generation` left with the result of its open: if it
    /// is sealed and its open was outstanding, the open is resolved with
    /// no commit, and it retires once its closing facts are all applied
    /// (cold).
    #[cold]
    #[inline(never)]
    fn resolve_sealed_open(&mut self, generation: ConnectionGeneration) {
        if let Some(closing) = self.closing_generations.get_mut(&generation)
            && std::mem::take(&mut closing.opening)
            && !self.closing_inputs.holds(generation)
            && !self.lifecycle.has_close_of(generation)
        {
            self.retire_closing(generation);
        }
    }

    /// What deferred packets wait for may be there: they are tried again
    /// from the oldest. So may the room, the receipt or the effect slot a
    /// requested release waits for: its wake is asked for.
    fn retry_deferred(&mut self) {
        // A route packet at the head waits for the live operations that change
        // the routes (record 0069, section 3): while there is one, its retry
        // would be refused again and spend a step of the drain, before the
        // answers that may end them. The answer to the last of them grants
        // the walk. A head that waits for a receipt waits for a collection.
        if !(self.owner.lifecycle_mutates_routes()
            && self
                .deferred_inputs
                .front()
                .is_some_and(Self::is_route_packet))
            && self.deferred_refusal.is_none_or(|park| {
                park.need.resource != Resource::ReceiptSlots || self.released(&park)
            })
        {
            self.deferred_retries = self.deferred_inputs.len();
        }
        if self.owner.release_wake_owed() {
            self.wake_requested_releases();
        }
    }

    /// Asks the owner for the one wake of its requested releases, unless
    /// one is queued: the receipt maintenance plans it first
    /// (`Owner::plan_release_wake`). With the control lane full, the
    /// maintenance owed asks for it in its turn.
    #[cold]
    fn wake_requested_releases(&mut self) {
        if self
            .control_inputs
            .iter()
            .any(|input| matches!(input, Input::MaintainReceipts))
        {
            return;
        }
        if self.control_room() > 0 {
            self.control_inputs.push_back(Input::MaintainReceipts);
        } else {
            self.maintenance_needed = true;
        }
    }

    /// A PUBREL step recorded a release it could not submit, for want of
    /// room for its answer, of effect slots or of receipts: whichever of
    /// them comes back asks for its wake (`retry_deferred`): the disposition
    /// of a business answer (`reply_room_returned`), a dispatch that hands
    /// effects on (`effects_awaited`), a receipt collection applied (an
    /// applied business step), which a full window asks for.
    #[cold]
    fn release_requested(&mut self) {
        self.reply_room_waits = true;
        self.effects_awaited = true;
        if self.owner.control_receipts_full() && self.owner.receipt_status().is_some() {
            self.maintenance_needed = true;
        }
    }

    fn ordinary_room(&self) -> usize {
        ordinary_room(
            &self.inputs,
            self.deferred_packets() + self.will_connects.len() + self.ack_inputs.len(),
            self.limits.ordinary_inputs,
        )
    }
    fn writer_input(input: &Input) -> bool {
        matches!(
            input,
            Input::StoreResult { .. } | Input::WorkPage { .. } | Input::WillPage { .. }
        )
    }
    fn writer_input_count(&self) -> usize {
        self.inputs
            .all()
            .filter(|input| Self::writer_input(input))
            .count()
    }
    fn ordinary_deadline_count(&self) -> usize {
        self.inputs
            .all()
            .filter(|input| matches!(input, Input::Deadline { .. }))
            .count()
    }
    fn terminal_input(input: &Input) -> bool {
        matches!(
            input,
            Input::FrameResult { .. }
                | Input::Qos0EmitRefused { .. }
                | Input::LiveRefused { .. }
                | Input::OutputGone { .. }
        )
    }
    #[inline]
    fn terminal_effect(input: &Input) -> Option<EffectId> {
        match input {
            Input::FrameResult { effect, .. } | Input::Qos0EmitRefused { effect, .. } => {
                Some(*effect)
            }
            _ => None,
        }
    }
    fn pop_terminal_input(&mut self) -> Option<Input> {
        if let Some(id) = Self::terminal_effect(self.terminal_inputs.front()?)
            && let Some(count) = self.terminal_effects.get_mut(&id)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.terminal_effects.remove(&id);
            }
        }
        self.terminal_inputs.pop_front()
    }
    fn closing_input(input: &Input) -> bool {
        matches!(
            input,
            Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ConnectionClosed { .. }
        )
    }
    fn maintenance_input(&self, input: &Input) -> bool {
        matches!(
            input,
            Input::DiscoverWills | Input::ReceiptsCollected { .. } | Input::MaintainReceipts
        ) || matches!(input, Input::StoreResult { operation, .. } if self.owner.lifecycle_operation_is_live(*operation))
            || matches!(input,Input::Deadline {token,..} if self.owner.collection_deadline_is_live(*token) || self.owner.lifecycle_deadline_is_live(*token) || self.owner.will_deadline_is_live(*token))
    }
    /// The one writer of a connection's close facts (`CloseFacts`): the
    /// first decision to close latches its code and the clocks, and the
    /// client's DISCONNECT (`disconnect`: its session expiry, its Will
    /// decision and the session clock at its decoding) its intent. A later
    /// call changes nothing and returns what was latched.
    fn latch_close_facts(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
        disconnect: Option<(Option<SessionExpiry>, Option<bool>, u64)>,
    ) -> Result<Option<CloseFacts>, Failure> {
        if !self.peers.contains_key(&generation) {
            return Ok(None);
        }
        self.abandon_pending_connect(generation);
        let peer = &self.peers[&generation];
        let latched = peer.cold.as_ref().and_then(|c| c.closing);
        if let Some(facts) = latched
            && facts.observed_at.is_some()
        {
            return Ok(Some(facts));
        }
        // The end of the peer's input came first: a closing reply or a
        // close decided while the inputs before it were applied keeps the
        // end's facts. The client's DISCONNECT, read before the end, keeps
        // its own.
        let end = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.input_end.take());
        if let Some(end) = end
            && disconnect.is_none()
        {
            return Ok(self.write_close_facts(generation, end, true));
        }
        let observed_at = match disconnect {
            Some((_, _, observed_at)) => observed_at,
            None => self.session_now()?,
        };
        if let Some(mut facts) = latched {
            // A closing reply's decision (`Peer::set_closing`): its clock.
            facts.observed_at = Some(observed_at);
            return Ok(self.write_close_facts(generation, facts, true));
        }
        let facts = CloseFacts {
            code,
            decided: crate::mono::now(),
            observed_at: Some(observed_at),
            expiry: disconnect.and_then(|(expiry, _, _)| expiry),
            will: disconnect.and_then(|(_, will, _)| will),
        };
        Ok(self.write_close_facts(generation, facts, false))
    }

    /// The one store of `PeerCold::closing` besides the code and instant a
    /// closing reply records (`Peer::set_closing`): once, unless `replace`
    /// (the clock of that reply, or the end of the peer's input, whose
    /// decision came before the reply the same pass applied). Returns what
    /// is latched.
    fn write_close_facts(
        &mut self,
        generation: ConnectionGeneration,
        facts: CloseFacts,
        replace: bool,
    ) -> Option<CloseFacts> {
        self.no_longer_reads(generation);
        let cold = self.peers.get_mut(&generation)?.cold_mut();
        match cold.closing {
            Some(latched) if !replace => Some(latched),
            _ => {
                cold.closing = Some(facts);
                Some(facts)
            }
        }
    }

    /// The end of `generation` begins, by a decision to close it, by the end of
    /// its client's input or of its transport, or by a write that failed.
    /// Whatever that end waits for (`end_waits`), what is published from now on
    /// is for its session, as if it were away (`Owner::connection_leaves`). The
    /// shard, which hears of the end later, sees the mark on the connection. A
    /// CONNECT is still answered, for what its client sent behind it: the step
    /// that gives the core the settings then gives it the mark too.
    fn no_longer_reads(&mut self, generation: ConnectionGeneration) {
        if let Some(peer) = self.peers.get(&generation) {
            peer.io.mark_leaving();
            self.owner.connection_leaves(generation);
        }
    }

    /// The closing flush (ADR 0076): the facts are latched now, the
    /// shard's frames refused, and the connection retires once every frame
    /// admitted so far has left its transport (the watermark,
    /// `Connection::flush_complete`), at the closing fallback, or when its
    /// transport ends. Taken for a closing reply the core queued (a
    /// refusal, its DISCONNECT, a take-over) and for the end of the peer's
    /// input (`on_input_ended`); a second call raises the target to what
    /// was admitted since.
    fn begin_closing_flush(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let Some(facts) = self.latch_close_facts(generation, code, None)? else {
            return Ok(());
        };
        let peer = self.peers.get_mut(&generation).expect("live peer");
        if peer.retire_code().is_some() {
            return Ok(());
        }
        let (target, done) = peer.io.arm_flush();
        // On TLS the visit of the connection retires it, once the frame
        // facts before the flush are applied (its terminal grace).
        if done >= target && !peer.io.is_tls() {
            return self.close(generation, facts.code);
        }
        peer.cold_mut().flush_target = Some(target);
        self.pending_peers.insert(generation);
        Ok(())
    }

    /// The close of a connection is decided by the failure of its
    /// transport or the end of its peer's input while no decision is
    /// latched. Every complete packet the transport decoded before is older
    /// than that decision (record 0076, point 5): that prefix is read once,
    /// in reception order (what waits behind a publication, the held
    /// packet, the transport's lane without waiting, no later bytes) and
    /// judged as `Runtime::judge_prefix` does, a packet held behind a
    /// pending Open included. Nothing of it is admitted: no publication is
    /// taken or acknowledged, no request applied, a PUBREL leaves its
    /// exchange awaiting it. The first established protocol error decides
    /// the close, as a loss; otherwise the first valid DISCONNECT decides
    /// it with its own facts. The read stops at a refused header, a second
    /// CONNECT or an end. With neither, the caller's decision stands. The
    /// deciding packet is read by the ordinary path
    /// (`Runtime::read_deciding_packet`): its refusal is written while the
    /// output still writes (a half-close).
    fn take_up_decoded_prefix(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<PrefixOutcome, Failure> {
        let Some((packet, decision)) = self.decoded_prefix_decision(generation) else {
            return Ok(PrefixOutcome::Nothing);
        };
        // Its reply may be written now and the close latched at the next visit:
        // what is published in between is for the session.
        self.no_longer_reads(generation);
        // Its ordinary reading, with its refusal while the output writes (a
        // half-close); its decision latched should that reading not decide.
        if self.read_deciding_packet(generation, packet, decision)? {
            return Ok(PrefixOutcome::Read);
        }
        self.latch_prefix_decision(generation, decision)?;
        Ok(PrefixOutcome::Latched(decision))
    }

    /// What the decoded prefix of `generation` decides, read once and
    /// judged (`Runtime::judge_prefix`) without reading any packet of it:
    /// the deciding packet and its decision, or `None`.
    fn decoded_prefix_decision(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<((u8, net::FrameBytes, net::FrameObservation), PrefixDecision)> {
        let peer = self.peers.get_mut(&generation)?;
        if peer.retire_code().is_some() || peer.cold.as_deref().is_some_and(|c| c.closing.is_some())
        {
            return None;
        }
        // Before its CONNECT is read a connection has no prefix to read.
        peer.version?;
        let mut prefix: Vec<behind::Packet> = Vec::new();
        if let Some(cold) = peer.cold.as_deref() {
            prefix.extend(cold.behind.iter().cloned());
            if let Some(packet) = &cold.held_packet {
                prefix.push(packet.clone());
            }
        }
        let kept = prefix.len();
        if peer.io.has_pending_incoming() {
            let mut lane = VecDeque::new();
            let _ = peer.io.drain_incoming(&mut lane, net::INPUT_SLOTS + 1);
            for incoming in lane {
                match incoming {
                    net::Incoming::Packet {
                        first,
                        body,
                        observed,
                    } => prefix.push((first, body, observed)),
                    net::Incoming::Authenticated { .. } => {}
                    _ => break,
                }
            }
        }
        if prefix.is_empty() {
            return None;
        }
        let decided = self.judge_prefix(generation, 0, prefix.iter());
        // What the lane had before that packet is read once and goes with it.
        let end = decided.map_or(prefix.len(), |(at, _)| at);
        for &(first, ..) in prefix.get(kept..end).unwrap_or_default() {
            if first >> 4 == 3
                && let Some(peer) = self.peers.get_mut(&generation)
            {
                peer.cold_mut().note_not_taken(first);
            }
        }
        let (at, decision) = decided?;
        Some((prefix.swap_remove(at), decision))
    }

    /// A close the broker decides for its own reason (a deadline, the
    /// bound of what is kept behind a waiting publication, a take-over,
    /// a delivery over the client's maximum packet size, the shutdown),
    /// at an instant when packets of the connection may be decoded and
    /// unread: what they decide comes first, in reception order
    /// (`Runtime::take_up_decoded_prefix`); `code` decides only when
    /// nothing in them does.
    fn close_decided(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        match self.take_up_decoded_prefix(generation)? {
            PrefixOutcome::Nothing => self.close(generation, code),
            PrefixOutcome::Read => Ok(()),
            PrefixOutcome::Latched(decision) => {
                self.drain_inputs()?;
                self.close(generation, decision.code())
            }
        }
    }

    /// The occurrences of `generation`'s receive window whose terminal
    /// answer is queued and may be written: each may free its slot. A
    /// publication over the window waits for one (`Runtime::packet_at`),
    /// and takes its place when read in a prefix (`ShadowWindow`).
    fn window_releases(
        &self,
        generation: ConnectionGeneration,
    ) -> impl Iterator<Item = (u16, Option<u64>, crate::receiving::Terminal)> + '_ {
        let peer = self.peers.get(&generation);
        self.frames.values().filter_map(move |frame| {
            let (id, terminal) = frame.packet_id.zip(frame.terminal)?;
            (frame.connection.generation == generation
                && peer?.receiving_can_complete(id, frame.receive_serial, terminal))
            .then_some((id, frame.receive_serial, terminal))
        })
    }

    /// What `packets`, decoded by `generation`'s transport and read next in
    /// order after its waiting publication, would decide, admitting none of
    /// them: the first protocol error the broker establishes, else the
    /// first valid DISCONNECT, else nothing. With the ordinary decoder and
    /// the checks that need no owner or store state: a second CONNECT, the
    /// MQTT 5 maximum packet size, and the receive window as reading each
    /// publication would leave it (`ShadowWindow`, the releases those of
    /// `Runtime::packet_at`), once the session is open. The first `judged` of
    /// them were judged before and end nothing: they only take their places in
    /// the window.
    fn judge_prefix<'b>(
        &self,
        generation: ConnectionGeneration,
        judged: usize,
        packets: impl Iterator<Item = &'b behind::Packet>,
    ) -> Option<(usize, PrefixDecision)> {
        let peer = self.peers.get(&generation)?;
        let version = peer.version?;
        let mut window = (version == codec::Version::V5 && peer.connected).then(|| ShadowWindow {
            window: match peer.receiving.as_deref() {
                Some(window) => window.clone(),
                None => crate::receiving::Window::new(peer.window),
            },
            releases: self.window_releases(generation).collect(),
        });
        if let Some(window) = &mut window
            && let Some(InboundPacket::Publish {
                packet_id: Some(id),
                qos,
                ..
            }) = peer
                .cold
                .as_deref()
                .and_then(|cold| cold.deferred_publish.as_ref())
                .map(|deferred| &deferred.packet)
        {
            // Pressure, judged when it was read: it takes the place it
            // waits for.
            let _ = window.admit(id.get(), *qos);
        }
        // The authorization policy, as `Runtime::packet_at` applies it,
        // whether the session is open or its Open pending: a judgement of
        // the packet and the transport's principal, no store state.
        let policy = self
            .security
            .as_ref()
            .map(|security| (&security.policy, peer.io.principal()));
        let bounds = self.bounds();
        let refused = |code| Some(PrefixDecision::Refused(code));
        let judge = |first: u8, body: &[u8]| -> Option<PrefixDecision> {
            if first >> 4 == 1 {
                return refused("second_connect");
            }
            if self
                .limits
                .settings
                .packet_too_large(version == codec::Version::V5, codec::wire_size(body.len()))
            {
                return refused("packet_too_large");
            }
            // A PUBLISH is decoded only when the policy needs its packet:
            // its payload is not copied otherwise.
            let decoded = if first >> 4 == 3 && policy.is_none() {
                if !codec::well_formed(version, first, body, bounds) {
                    return refused("packet_refused");
                }
                None
            } else {
                match codec::decode_for(version, first, body, bounds) {
                    Err(_) => return refused("packet_refused"),
                    Ok(codec::Packet::Disconnect {
                        expiry,
                        publish_will,
                    }) => {
                        return if disconnect_expiry_forbidden(peer.connect_expiry, expiry) {
                            refused("packet_refused")
                        } else {
                            Some(PrefixDecision::Disconnect(expiry, publish_will))
                        };
                    }
                    Ok(packet) => Some(packet),
                }
            };
            if let Some((policy, principal)) = policy
                && let Some(packet) = &decoded
            {
                let Some(principal) = principal else {
                    return refused("tls_principal_missing");
                };
                let allowed = match packet {
                    // A SUBSCRIBE is refused by filter, not whole.
                    codec::Packet::Core(InboundPacket::Subscribe { .. }) => true,
                    codec::Packet::Core(packet) | codec::Packet::TimedPublish { packet, .. } => {
                        policy.allows_packet(principal, packet)
                    }
                    codec::Packet::Requests(requests) => {
                        !requests.unsubscribe
                            || requests
                                .stored(body)
                                .all(|filter| policy.allows_filter(principal, filter))
                    }
                    _ => true,
                };
                if !allowed {
                    return refused("not_authorized");
                }
            }
            None
        };
        // Without a window to fill, those judged before are not read again.
        let from = if window.is_some() { 0 } else { judged };
        for (index, (first, body, _)) in packets.enumerate().skip(from) {
            if index >= judged
                && let Some(decision) = judge(*first, body)
            {
                return Some((index, decision));
            }
            if let Some(window) = &mut window
                && first >> 4 == 3
                && let Some(id) = raw_publish_id(*first, body)
                && let Some(qos) = Qos::from_wire((first >> 1) & 3)
                && !window.admit(id, qos)
            {
                return Some((index, PrefixDecision::Refused("receive_maximum")));
            }
        }
        None
    }

    /// A PUBREL that its identifier lets pass the waiting publication
    /// (`Peer::overtakes_deferred`) cannot pass a packet kept behind it
    /// that ends the connection, received first: what the packets kept
    /// behind decide, if anything (`Runtime::judge_prefix`).
    fn blocking_decision(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<(usize, PrefixDecision)> {
        let behind = &self.peers.get(&generation)?.cold.as_deref()?.behind;
        if behind.is_empty() {
            return None;
        }
        let decided = self.judge_prefix(generation, behind.judged(), behind.iter());
        if decided.is_none() {
            let peer = self.peers.get_mut(&generation)?;
            peer.cold.as_deref_mut()?.behind.note_judged();
        }
        decided
    }

    /// Latches what a prefix decided as the decision to close.
    fn latch_prefix_decision(
        &mut self,
        generation: ConnectionGeneration,
        decision: PrefixDecision,
    ) -> Result<(), Failure> {
        match decision {
            PrefixDecision::Refused(code) => {
                self.latch_close_facts(generation, code, None).map(drop)
            }
            PrefixDecision::Disconnect(expiry, publish_will) => {
                self.latch_client_disconnect(generation, expiry, publish_will)
            }
        }
    }

    /// A PUBREL found a packet kept behind the waiting publication that
    /// ends the connection (`Runtime::blocking_decision`): that packet is
    /// read now, ahead of the publication, by the ordinary path, with the
    /// ordinary refusal and closing flush. Waiting would hold the
    /// connection with nothing able to free its window. A publication over
    /// what the window can become is refused as `Runtime::packet_at`
    /// refuses one (`Runtime::refuse_receive_maximum`).
    fn close_on_blocking_decision(
        &mut self,
        generation: ConnectionGeneration,
        at: usize,
        decision: PrefixDecision,
    ) -> Result<(), Failure> {
        let Some((first, body, observed)) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.behind.remove(at))
        else {
            return Ok(());
        };
        // The ordinary reading of the packet ends the connection; should it
        // not, its decision does.
        if !self.read_deciding_packet(generation, (first, body, observed), decision)? {
            self.latch_prefix_decision(generation, decision)?;
            self.drain_inputs()?;
            return self.close(generation, decision.code());
        }
        Ok(())
    }

    /// The packet that decides a prefix (`Runtime::judge_prefix`), read by
    /// the ordinary path, with its ordinary refusal and closing flush: a
    /// publication over what the window can become is refused as
    /// `Runtime::packet_at` refuses one (`Runtime::refuse_receive_maximum`).
    /// Whether the connection's close is decided after it.
    fn read_deciding_packet(
        &mut self,
        generation: ConnectionGeneration,
        (first, body, observed): (u8, net::FrameBytes, net::FrameObservation),
        decision: PrefixDecision,
    ) -> Result<bool, Failure> {
        if matches!(decision, PrefixDecision::Refused("receive_maximum")) {
            self.refuse_receive_maximum(generation)?;
        } else {
            self.packet_at(generation, first, body, observed)?;
        }
        Ok(self
            .peers
            .get(&generation)
            .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some()))
    }

    /// A publication beyond the MQTT 5 Receive Maximum ends the connection:
    /// DISCONNECT 0x93 when it fits the client's maximum and the output
    /// takes it, then the closing flush; at once otherwise. MQTT 3.1.1
    /// writes no refusal.
    fn refuse_receive_maximum(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let bytes = net::FrameBytes::from_slice(&[0xe0, 2, 0x93, 0]);
        if p.version != Some(codec::Version::V311)
            && bytes.len() <= p.max_packet_bytes()
            && p.io
                .try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes,
                    payload: None,
                    report: net::WriteReport::Complete,
                    live: None,
                })
                .is_ok()
        {
            p.set_closing(("receive_maximum", crate::mono::now()));
            self.pending_peers.insert(generation);
            self.abandon_pending_connect(generation);
            return Ok(());
        }
        self.close(generation, "receive_maximum")
    }

    /// The facts of the client's DISCONNECT, latched as the decision to
    /// close: its Session Expiry Interval and its Will decision, at the
    /// session clock of now, also given to an Open still pending.
    fn latch_client_disconnect(
        &mut self,
        generation: ConnectionGeneration,
        expiry: Option<SessionExpiry>,
        publish_will: bool,
    ) -> Result<(), Failure> {
        // `persistent_client_expiration` bounds the new interval too.
        let expiry = expiry.map(|expiry| self.limits.settings.session_expiry(expiry));
        let observed_at = self.session_now()?;
        let p = self
            .peers
            .get(&generation)
            .ok_or_else(|| Failure::plain("generation_missing"))?;
        let connect_expiry = p.connect_expiry;
        let will_managed = p.will_managed;
        self.latch_close_facts(
            generation,
            "client_disconnect",
            Some((expiry, Some(publish_will), observed_at)),
        )?;
        if let Some(pending) = self.session_requests.of_mut(generation) {
            pending.close_intent = Some(CloseIntent {
                expiry: expiry.unwrap_or(connect_expiry),
                observed_at,
                explicit: expiry.is_some(),
                will: will_managed.then_some(publish_will),
            });
        }
        Ok(())
    }

    /// A close the failure of the transport decided (`code`): what the
    /// transport decoded before may decide it first
    /// (`Runtime::take_up_decoded_prefix`).
    fn close_at_transport_end(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.take_up_before_transport_end(generation)?;
        self.close(generation, code)
    }

    /// What decides the close of `generation`, whose transport failed or
    /// ended, before that failure: a packet it had decoded, else the end of
    /// its input that waits (`end_waits`), read before.
    fn take_up_before_transport_end(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        self.take_up_decoded_prefix(generation)?;
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            && cold.closing.is_none()
            && let Some(mut end) = cold.end_wait.as_mut().and_then(|wait| wait.input.take())
        {
            end.decided = crate::mono::now();
            cold.input_end = Some(end);
        }
        Ok(())
    }

    /// The peer ended its input (`code`) and its transport still writes:
    /// the end is taken once everything received before it is
    /// (`take_input_end`), as a DISCONNECT is.
    fn on_input_ended(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let end = CloseFacts {
            code,
            decided: crate::mono::now(),
            observed_at: Some(self.session_now()?),
            expiry: None,
            will: None,
        };
        self.take_input_end(generation, end)
    }

    /// Takes the end of the peer's input, or keeps it until nothing that
    /// was received before it waits (`end_waits`). It is the decision to
    /// close, unless one came before. Its facts are reserved
    /// (`PeerCold::input_end`) before the inputs already queued are applied,
    /// as the connection's last: their replies are queued, and a closing
    /// reply or a close among them takes the end's facts (the end was
    /// decided before it), even when its flush is done at once. Then
    /// everything queued for the connection is flushed before it retires.
    fn take_input_end(
        &mut self,
        generation: ConnectionGeneration,
        mut end: CloseFacts,
    ) -> Result<(), Failure> {
        let closing = |runtime: &Self| {
            runtime
                .peers
                .get(&generation)
                .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        };
        if !closing(self)
            && let Some(peer) = self.peers.get_mut(&generation)
        {
            // The flush that follows has its whole time.
            end.decided = crate::mono::now();
            peer.cold_mut().input_end = Some(end);
        }
        self.end_begins(generation);
        self.drain_inputs()?;
        if !closing(self) && self.end_waits(generation, Some(end)) {
            return Ok(());
        }
        self.begin_closing_flush(generation, end.code)
    }

    /// Whether an end of `generation` waits: the end `input` of its input
    /// for everything received before it, any other (`None`) for what the
    /// core has put aside. It waits until its turn, or until nothing of the
    /// client was taken for `Bounds::credit` (`EndWait::limit`). One that
    /// waits behind other packets of the line only is not visited meanwhile
    /// (`rests_in_line`).
    #[cold]
    #[inline(never)]
    fn end_waits(&mut self, generation: ConnectionGeneration, input: Option<CloseFacts>) -> bool {
        let in_line = self.deferred_by_conn.contains_key(&generation);
        let in_core = in_line
            || self.inputs.all().any(|input| {
                matches!(input, Input::Packet { connection, .. } if *connection == generation)
            });
        let progress = self.progress_at;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return false;
        };
        let behind = input.is_some() && peer.cold.as_deref().is_some_and(PeerCold::holds_packets);
        if !in_core && !behind {
            // Nothing is before it. The limit, once reached, stays so.
            if let Some(cold) = peer.cold.as_mut()
                && cold
                    .end_wait
                    .as_ref()
                    .is_some_and(|wait| wait.since.is_some())
            {
                cold.end_wait = None;
            }
            return false;
        }
        let now = crate::mono::now();
        let taken = peer.io.output_progress().taken;
        let cold = peer.cold_mut();
        // A connection that waited for a credit already goes on with that
        // wait: closed for it, it waits no more.
        let since = cold
            .capacity_wait
            .map_or(now, |since| since.max(progress.credit));
        let wait = cold.end_wait.get_or_insert(EndWait {
            since: Some(since),
            input: None,
            in_line,
            taken,
        });
        wait.stands(in_line, progress.line);
        let at_limit = self.end_at_limit(generation, now);
        if at_limit {
            self.give_up_before_end(generation);
        }
        let peer = self.peers.get_mut(&generation).expect("live peer");
        let cold = peer.cold_mut();
        // What is left then asks for no new work, and may be a DISCONNECT: it
        // is read first.
        if at_limit && !(input.is_some() && cold.holds_packets()) {
            return false;
        }
        cold.end_wait.as_mut().expect("the wait above").input = input;
        cold.input_end = None;
        self.peer_deadlines
            .arm(generation, peer, self.started, progress);
        if self.rests_in_line(generation) {
            self.pending_peers.remove(&generation);
        } else {
            self.pending_peers.insert(generation);
        }
        true
    }

    /// The turn, in a visit, of the end of an input that waits
    /// (`EndWait`), or that the transport reported and the connection has
    /// not reached: taken if nothing is before it any more. At its limit,
    /// the requests for new work that the connection still holds are given
    /// up; so is, once everything received is read, a publication that waits
    /// for its window when each place of it waits for a PUBREL, which cannot
    /// come.
    #[cold]
    #[inline(never)]
    fn input_end_turn(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        if (self.peers.get(&generation)).is_some_and(|peer| peer.io.input_ended()) {
            self.no_longer_reads(generation);
        }
        let in_line = self.deferred_by_conn.contains_key(&generation);
        let progress = self.progress_at;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        if !peer.connected || peer.closing().is_some() || peer.retire_code().is_some() {
            return Ok(());
        }
        let ended = peer.io.input_ended();
        let blocked = peer.lookahead_blocked();
        let taken = peer.io.output_progress().taken;
        let window_stuck = peer
            .receiving
            .as_ref()
            .is_some_and(|window| window.all_wait_for_remote_pubrel());
        let Some(cold) = peer.cold.as_deref_mut() else {
            return Ok(());
        };
        if cold.end_wait.is_none() && !(ended && cold.holds_packets()) {
            return Ok(());
        }
        let now = crate::mono::now();
        let wait = cold.end_wait.get_or_insert(EndWait {
            since: Some(now),
            input: None,
            in_line,
            taken,
        });
        wait.stands(in_line, progress.line);
        // Nothing of the transport is left to read, or nothing can be.
        let read_on = wait.input.is_none() && !blocked;
        if window_stuck && !read_on && cold.deferred_publish.is_some() {
            cold.give_up_deferred();
            self.visit_again(generation);
        } else if self.end_at_limit(generation, now) {
            self.give_up_before_end(generation);
        }
        let end = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.end_wait.as_mut())
            .and_then(|wait| wait.input.take());
        match end {
            Some(end) => self.take_input_end(generation, end),
            None => Ok(()),
        }
    }

    /// Whether the end of `generation` waits for nothing more at `now`
    /// (`EndWait::limit`). For a publication that waits for its window behind
    /// the answers to others, the bytes that the client took since the limit
    /// was last read are progress: it gets that time again, as long as these
    /// answers are being written. The limit of a write ends a client that
    /// takes nothing. An end for room gives no such time: others wait for it.
    fn end_at_limit(&mut self, generation: ConnectionGeneration, now: Instant) -> bool {
        let (line, credit) = (self.progress_at.line, self.limits.settings.bounds.credit);
        let Some((peer, cold, wait)) = self.peers.get(&generation).and_then(|peer| {
            let cold = peer.cold.as_deref()?;
            Some((peer, cold, cold.end_wait.as_ref()?))
        }) else {
            return true;
        };
        if wait.limit(line, credit).is_some_and(|limit| now < limit) {
            return false;
        }
        let taken = peer.io.output_progress().taken;
        let mut ends = cold.input_end.iter().chain(&wait.input);
        let reads = ends.all(|end| end.code != net::ROOM_NEEDED)
            && wait.since.is_some()
            && cold.deferred_publish.is_some()
            && taken > wait.taken
            && self.window_releases(generation).next().is_some();
        if reads
            && let Some(wait) = self
                .peers
                .get_mut(&generation)
                .and_then(|peer| peer.cold.as_deref_mut())
                .and_then(|cold| cold.end_wait.as_mut())
        {
            wait.since = Some(now);
            wait.taken = taken;
        }
        !reads
    }

    /// Whether a visit of `generation`, whose end waits, does nothing until a
    /// packet of it leaves the line (`note_deferred_pop_of`) or its limit is
    /// reached: nothing else of it is left to read, or what is next waits for
    /// the same (`business_waits`).
    fn rests_in_line(&self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get(&generation) else {
            return false;
        };
        let Some(cold) = peer.cold.as_deref().filter(|cold| cold.waits_in_line()) else {
            return false;
        };
        if cold.retire_code.is_some() {
            return true;
        }
        match cold.behind.front().or(cold.held_packet.as_ref()) {
            Some(&(first, ..)) => {
                business_header(first)
                    && self
                        .deferred_by_conn
                        .get(&generation)
                        .is_some_and(|&packets| packets >= usize::from(peer.window))
            }
            None => !peer.io.has_pending_incoming(),
        }
    }

    /// The end of `generation` reached its limit: it waits for nothing more,
    /// and the requests for new work that the connection holds are given up.
    /// The next visit reads what is left. The first time it asks for that
    /// visit: no deadline and no answer may come any more.
    fn give_up_before_end(&mut self, generation: ConnectionGeneration) {
        let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
        else {
            return;
        };
        cold.give_up_waiting();
        if let Some(wait) = cold.end_wait.as_mut()
            && wait.since.take().is_some()
        {
            self.visit_again(generation);
        }
    }

    /// The connection is visited again without a wait: a visit changed what
    /// it holds, which signals nothing.
    fn visit_again(&mut self, generation: ConnectionGeneration) {
        self.pending_peers.insert(generation);
        self.progress = self.progress.wrapping_add(1);
    }

    /// A packet that came before an end that waits was taken.
    fn note_end_progress(&mut self, generation: ConnectionGeneration) {
        if let Some(since) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.end_wait.as_mut())
            .and_then(|wait| wait.since.as_mut())
        {
            *since = crate::mono::now();
        }
    }

    /// The end of a connection's input, or of its transport, reserved
    /// before the inputs already queued are applied (record 0076): what they
    /// publish is kept for its session (`no_longer_reads`), and for a
    /// CONNECT not yet answered it is the first terminal decision of the
    /// work not yet submitted for it, which lets it go at once
    /// (`abandon_pending_connect`). That final drain still applies what
    /// was admitted before the end; an open submitted already stays for
    /// the reconciliation of its close.
    fn end_begins(&mut self, generation: ConnectionGeneration) {
        self.no_longer_reads(generation);
        if self
            .peers
            .get(&generation)
            .is_some_and(|peer| !peer.connected)
        {
            self.abandon_pending_connect(generation);
        }
    }

    /// Begins the retirement of a connection under the facts of the first
    /// decision to close it (`code` when there was none). Every receipt its
    /// transport published is read first, to the lane's end. While a
    /// tracked frame of the connection remains, of any kind, for a connection
    /// that says its end (`Connection::says_end`), and for one that was given a
    /// live message, the transport must finish before the close: its last receipts then follow, and the
    /// close fails only what none of them answered.
    fn close(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        if peer.retire_code().is_some() {
            return Ok(());
        }
        let code = self
            .latch_close_facts(generation, code, None)?
            .map_or(code, |facts| facts.code);
        // The latch let its CONNECT go (`abandon_pending_connect`).
        let peer = self.peers.get_mut(&generation).expect("live peer");
        let cold = peer.cold_mut();
        cold.retire_code = Some(code);
        cold.flush_target = None;
        peer.io.mark_closing();
        self.pending_peers.insert(generation);
        #[cfg(feature = "model-trace")]
        self.trace_takeover(
            generation,
            "BeginClose",
            serde_json::json!({ "code": code }),
        );
        self.peers[&generation].io.close();
        self.collect_written_to_empty(generation)?;
        let says_end = self.peers[&generation].io.says_end();
        if says_end || self.frames_of(generation) || self.terminal_inputs_of(generation) {
            self.drain_inputs()?;
        }
        if says_end || self.frames_of(generation) || self.terminal_inputs_of(generation) {
            // The transport's last receipts are published before
            // `is_finished` reads true.
            if !self.peers[&generation].io.is_finished() {
                return Ok(());
            }
            // `takeover`: the load above returned true.
            #[cfg(feature = "model-trace")]
            self.trace_seen_finished(generation);
            self.collect_written_to_empty(generation)?;
            self.drain_inputs()?;
            if self.terminal_inputs_of(generation) {
                return Ok(());
            }
        }
        self.finish_close(generation, code)
    }

    /// The connections the sink marked: each is visited, and a closing
    /// reply it queued (`Peer::set_closing`) begins its flush now.
    #[cold]
    fn sink_marked_pending(&mut self) -> Result<(), Failure> {
        let mut marked = std::mem::take(&mut self.sink_mark_pending);
        let mut res = Ok(());
        for generation in marked.drain(..) {
            self.pending_peers.insert(generation);
            if res.is_ok() {
                res = self.settle_closing(generation);
            }
        }
        self.sink_mark_pending = marked;
        res
    }

    /// A closing reply recorded by `Peer::set_closing` (its code and its
    /// instant) begins its flush: the session clock of the decision is
    /// latched and the flush armed (`begin_closing_flush`). Called in the
    /// step that recorded it: the sink's, or the visit of the connection.
    fn settle_closing(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let Some(code) = self.peers.get(&generation).and_then(|peer| {
            let facts = peer.cold.as_ref()?.closing?;
            (facts.observed_at.is_none() && peer.retire_code().is_none()).then_some(facts.code)
        }) else {
            return Ok(());
        };
        self.begin_closing_flush(generation, code)
    }

    /// A take-over's closing reply, recorded on the incumbent
    /// (`Peer::set_closing`) in the step of the CONNECT that took its
    /// session: the session clock of the decision is latched and the
    /// flush armed now, not at the incumbent's next visit, whose clock may
    /// have moved. The visit retires it once the flush is done.
    fn settle_takeover_closing(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        let Some(code) = self.peers.get(&old).and_then(|peer| {
            let facts = peer.cold.as_ref()?.closing?;
            (facts.observed_at.is_none() && peer.retire_code().is_none()).then_some(facts.code)
        }) else {
            return Ok(());
        };
        self.latch_close_facts(old, code, None)?;
        let peer = self.peers.get_mut(&old).expect("live peer");
        let (target, _) = peer.io.arm_flush();
        peer.cold_mut().flush_target = Some(target);
        Ok(())
    }

    /// Whether a tracked frame of `generation`, of any kind, waits for its
    /// receipt: a publication, whose outcome is the message's, a PUBREL, an
    /// acknowledgement, a CONNACK. Its receipt may still be in the
    /// transport's hands when the close begins (written, not yet
    /// published): the close waits for the transport to finish rather than
    /// fail a frame the peer may have received.
    ///
    /// Nobody here knows which live messages are still in the output. Their
    /// transport says which were lost, and how far it has got does not tell
    /// that it has: it publishes the reports after. So a connection that was
    /// ever given one waits for the end of its transport.
    fn frames_of(&self, generation: ConnectionGeneration) -> bool {
        self.peers.get(&generation).is_some_and(|peer| {
            peer.live_given || !self.waiting_frames(generation, peer.last_frame).is_empty()
        })
    }

    /// The frames of `generation`, whose last recorded is `last`, that wait
    /// for the report of their write, the first recorded first.
    #[cfg_attr(not(any(test, feature = "test-hooks")), allow(unused_variables))]
    #[cfg_attr(not(feature = "test-hooks"), allow(unused_mut))]
    fn waiting_frames(&self, generation: ConnectionGeneration, last: FrameLink) -> Vec<EffectId> {
        let mut waiting = waiting_frames(last, self.owner.outbox().id().into(), |id| {
            self.frames.get(id).map(|frame| frame.before)
        });
        // A report a hook holds back leaves its frame waiting behind those
        // reported since.
        #[cfg(feature = "test-hooks")]
        for (id, connection, ..) in [self.deferred_outgoing_written, self.deferred_ack]
            .into_iter()
            .flatten()
        {
            if connection.generation == generation
                && self.frames.contains_key(&id)
                && !waiting.contains(&id)
            {
                waiting.insert(0, id);
            }
        }
        #[cfg(test)]
        assert_eq!(
            waiting.len(),
            self.frames
                .values()
                .filter(|frame| frame.connection.generation == generation)
                .count(),
            "the frames of {generation:?} that wait are the last recorded"
        );
        waiting
    }

    /// Whether a frame result of `generation` waits in the terminal lane.
    fn terminal_inputs_of(&mut self, generation: ConnectionGeneration) -> bool {
        self.terminal_inputs.holds(generation)
    }

    fn finish_close(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        // What the core has put aside of the client is taken before its end.
        if self.end_waits(generation, None) {
            return Ok(());
        }
        if let Some(shards) = self.shards.as_mut()
            && let Some(peer) = self.peers.get_mut(&generation)
            && let Some(session) = peer.session
        {
            // Both TCP and TLS publish their final I/O observations before
            // marking the task finished. A takeover already waits for this
            // peer to leave the table before it submits the next Open.
            if !peer.io.is_finished() {
                return Ok(());
            }
            let cold = peer.cold_mut();
            let detached = cold.shard_detached.get_or_insert_with(|| {
                shards.detach_session(
                    session,
                    generation,
                    self.owner.pending_delegated_inline_count(session),
                )
            });
            if !detached.load(Ordering::Acquire) {
                return Ok(());
            }
        }
        let origin = self.origin();
        if let Some(mut peer) = self.peers.remove(&generation) {
            if let Some(on) = self.listeners.get_mut(peer.listener.index()) {
                on.open = on.open.saturating_sub(1);
                on.arriving -= usize::from(peer.is_arriving());
            }
            self.peer_deadlines.forget(generation, &peer, self.started);
            self.pending_peers.remove(&generation);
            self.auth.forget(generation);
            let (capacity_wait, close_observed_at, disconnect_expiry, will_disconnect) =
                match peer.cold.as_deref() {
                    Some(c) => (
                        c.capacity_wait,
                        c.closing.and_then(|facts| facts.observed_at),
                        c.closing.and_then(|facts| facts.expiry),
                        c.closing.and_then(|facts| facts.will),
                    ),
                    None => (None, None, None, None),
                };
            let opened_by = peer.opened_by(origin);
            if capacity_wait.is_some() {
                self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
            }
            self.bindings_dirty = true;
            let observed_monotonic_ns = peer
                .io
                .terminal_observed_ns()
                .or_else(crate::events::monotonic_ns);
            self.session_cardinality_dirty = true;
            self.will_connects.remove(&generation);
            // Its open, if it waits, goes with it; a member refused may
            // go now.
            self.lifecycle.forget_open_of(generation);
            self.lifecycle.clear_latch();
            // A CONNECT a policy reload holds for it goes with it, its Will
            // included.
            self.reload_forget(generation);
            #[cfg(feature = "test-hooks")]
            if let Some(session) = peer.session
                && self
                    .hooks
                    .directory
                    .as_ref()
                    .is_some_and(|dir| consume_control(&dir.join("capture-next-session-close")))
            {
                let observation = SessionCloseObservation {
                    generation,
                    session,
                    opened_by,
                };
                self.events
                    .emit("session_close_copied", observation.fields())
                    .map_err(event_failure)?;
                self.copied_session_close = Some(observation);
            }
            // Freeze the observation before any delayed Open/COMMIT result.
            let observed_at = match close_observed_at {
                Some(value) => value,
                None => self.session_now()?,
            };
            #[cfg(feature = "mutants")]
            let will_disconnect = if will_disconnect == Some(false)
                && peer.will_managed
                && crate::mutant::active(match peer.version {
                    Some(codec::Version::V311) => {
                        crate::mutant::Mutant::LegacyWillKeptAfterDisconnect
                    }
                    _ => crate::mutant::Mutant::WillKeptAfterNormalDisconnect,
                }) {
                None
            } else {
                will_disconnect
            };
            let intent = CloseIntent {
                expiry: disconnect_expiry.unwrap_or(peer.connect_expiry),
                observed_at,
                explicit: disconnect_expiry.is_some(),
                will: peer.will_managed.then_some(will_disconnect.unwrap_or({
                    #[cfg(feature = "mutants")]
                    let on_loss = !(peer.will_managed
                        && will_disconnect.is_none()
                        && crate::mutant::active(crate::mutant::Mutant::WillNotPublishedOnLoss));
                    #[cfg(not(feature = "mutants"))]
                    let on_loss = true;
                    on_loss
                })),
            };
            let mut opening = None;
            if let Some(pending) = self.session_requests.of_mut(generation) {
                let kept = *pending.close_intent.get_or_insert(intent);
                if pending.operation.is_some() {
                    opening = Some(kept);
                }
            }
            // The seal: the generation's identity is fixed here, its
            // session the one it was opened on, whatever the owner did to
            // its binding since.
            let mut closing = ClosingGeneration {
                session: peer.session,
                close_intent: opening.or(peer.session.map(|_| intent)),
                undisposed_inputs: 0,
                suppressed_pubrels: BTreeMap::new(),
                opening: opening.is_some(),
                intent_queued: false,
                settled: std::cell::Cell::new(false),
            };
            if let Some(session) = peer.session
                && let Some(input) = Self::closure_input(session, generation, opened_by, intent)
                && !self.left_to_the_next_start(&input, peer.connect_expiry)
            {
                closing.intent_queued = Self::intent_gates_successor(&input, peer.connect_expiry);
                self.queue(input)?;
            }
            self.session_requests.remove_unsubmitted_of(generation);
            self.session_requests.connection_left(generation);
            // Accepted writes may have completed or failed before their local
            // receipt was collected. Closure ends each exact attempt, never
            // granting a volatile retry or abandoning its bounded owner row.
            for id in self.waiting_frames(generation, peer.last_frame) {
                let frame = self
                    .frames
                    .remove(&id)
                    .ok_or_else(|| Failure::plain("frame_missing_on_close"))?;
                self.retained_write_failed(id, &frame, code)?;
                if frame.kind == FrameKind::Publish0 {
                    self.queue(Input::Qos0EmitRefused {
                        effect: id,
                        connection: frame.connection,
                        reason: Qos0DropReason::ConnectionClosed,
                    })?;
                } else {
                    self.queue(Input::FrameResult {
                        effect: id,
                        connection: frame.connection,
                        progress: FrameProgress::Failed,
                    })?;
                }
            }
            let mut not_taken = peer.not_taken();
            // Nothing of the sealed generation stays deferred: its
            // deferred PUBRELs of known exchanges are consumed in the
            // ordinary lane, the rest discarded (`seal_inputs`).
            self.seal_inputs(generation, &mut closing, &mut not_taken);
            self.closing_generations.insert(generation, closing);
            peer.io.close();
            self.retiring.retire(generation, peer.io);
            crate::events::lifecycle::connection_closed(
                &self.events,
                generation,
                code,
                observed_monotonic_ns,
                not_taken,
            )
            .map_err(event_failure)?;
            self.queue(Input::ConnectionClosed {
                connection: generation,
            })?;
        }
        Ok(())
    }

    /// Orderly process shutdown closes the transports first, then commits
    /// the ends the next start could not find by itself and the commands
    /// already accepted, for as long as it advances (`StopWait`). An
    /// unresolved command remains uncertain; startup has its durable policy.
    fn shutdown_sessions(&mut self, wait: &mut StopWait) -> Result<(), Failure> {
        let closed = self.close_sessions(wait);
        // Whatever ended the phase, ends may be left uncommitted.
        if closed.is_err() {
            wait.given_up();
        }
        closed
    }

    fn close_sessions(&mut self, wait: &mut StopWait) -> Result<(), Failure> {
        if self.owner.is_recovering() {
            return Ok(());
        }
        wait.enter(StopPhase::Clients);
        let mut fewest = Fewest::new();
        self.stopping = true;
        self.clock_checkpoint_deferred.set(None);
        self.leave_waiting_ends();
        // The next start publishes the Wills, armed and pending: a page
        // already asked for is the last one read.
        self.owner.set_will_gated(true);
        let mut generations: Vec<_> = self.peers.keys().copied().collect();
        generations.sort_unstable();
        // Before the first close, which may drain the inputs: every
        // CONNECT taken and unanswered, past its budget or not, is latched
        // terminal: by a decoded packet of its prefix when one decides the
        // close (record 0076: a DISCONNECT's expiry and Will decision kept),
        // otherwise with the stop's own facts, closed `shutdown`. The stop
        // offers nothing: no busy answer, no CONNACK from a drain nested in
        // a close; the budget's cutoff belongs to serving turns. A
        // committed open is reconciled as at any close (record 0071).
        for &generation in &generations {
            if self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.connect_taken() && (peer.pending || !peer.connected))
                && !self.peer_terminal(generation)
            {
                match self.decoded_prefix_decision(generation) {
                    Some((_, decision)) => self.latch_prefix_decision(generation, decision)?,
                    None => self
                        .latch_close_facts(generation, "shutdown", None)
                        .map(drop)?,
                }
            }
        }
        for generation in generations {
            self.close_decided(generation, "shutdown")?;
        }
        // Completion also needs the answer of a control-lane barrier sent
        // while everything else was complete and that stayed so: the writer
        // answers the lane in order, so every lifecycle answer to a request
        // queued before it (a resolution still executing included) has then
        // reached the owner, which absorbed it or stopped on it. Its target
        // count of barrier answers, and whether it is still valid.
        let mut barrier: Option<(u64, bool)> = None;
        let mut barriers_sent = self.control_barriers_answered;
        let mut peers_reported = false;
        loop {
            self.writer_results()?;
            if self.shards.is_some() {
                self.drain_shard_notices()?;
            }
            self.connections()?;
            self.due_deadlines()?;
            self.drain_inputs()?;
            self.dispatch()?;
            let status = self.owner.session_status();
            // A peer still in the table has not finished its close: its
            // session end (a DISCONNECT's expiry override included) is
            // queued only when it does. In every mode, plain, TLS or
            // sharded, completion waits for it.
            let settled = !status.lifecycle_pending
                && status.retired_flights == 0
                && self.sessions.all_settled()
                && self.inputs.total() == 0
                && self.ack_inputs.is_empty()
                && self.deferred_packets() == 0
                && self.owner.releases_requested() == 0
                && self.control_inputs.is_empty()
                && self.clock_checkpoint.is_none()
                && self.lifecycle.is_empty()
                && self.closing_inputs.is_empty()
                && self.terminal_inputs.is_empty()
                && self.session_requests.is_empty()
                && self.lifecycle_inflight.is_empty()
                && self.inflight.is_empty()
                && self.work_reads.is_empty()
                && self.will_reads.is_none()
                && self.frames.is_empty()
                && self
                    .timers
                    .iter()
                    .all(|(token, _)| self.owner.will_retry() == Some(token))
                && self.owner.outbox().is_empty();
            if settled && !self.peers.is_empty() && !peers_reported {
                peers_reported = true;
                self.events
                    .emit(
                        "shutdown_peers_retiring",
                        json!({"details": {"peers": self.peers.len()}}),
                    )
                    .map_err(event_failure)?;
            }
            let complete = settled && self.peers.is_empty();
            let answered =
                barrier.is_some_and(|(target, _)| self.control_barriers_answered >= target);
            let mut barrier_holds = false;
            if !complete {
                match &mut barrier {
                    Some(_) if answered => barrier = None,
                    Some((_, valid)) => *valid = false,
                    None => {}
                }
            } else {
                match barrier {
                    Some((_, true)) if answered => barrier_holds = true,
                    Some(_) if answered => barrier = None,
                    Some(_) => {}
                    None if self.anchor_the_stop()? => {}
                    None => match self.writer.try_send_control(ControlRequest::Barrier) {
                        Ok(()) => {
                            barriers_sent += 1;
                            barrier = Some((barriers_sent, true));
                            self.events
                                .emit(
                                    "shutdown_control_barrier",
                                    json!({"details": {"barrier": barriers_sent}}),
                                )
                                .map_err(event_failure)?;
                        }
                        Err(TrySendError::Full(_)) => {}
                        Err(TrySendError::Disconnected(_)) => {
                            return Err(Failure::plain("writer_control_disconnected"));
                        }
                    },
                }
            }
            if complete && barrier_holds {
                // Every answer to a request before the barrier was read and
                // its input disposed of: every reply permit is back.
                #[cfg(test)]
                assert!(
                    self.reply_permits_all_free(),
                    "reply permits held at a completed shutdown"
                );
                self.events
                    .emit(
                        "session_shutdown_completed",
                        json!({
                            "details": {
                                "persistent_sessions": self
                                    .sessions
                                    .values()
                                    .filter(|held| held.expiry != SessionExpiry::OnDisconnect)
                                    .count(),
                                "owner_bindings": status.bindings,
                            },
                        }),
                    )
                    .map_err(event_failure)?;
                return Ok(());
            }
            let left = self.left_at_stop();
            if !wait.goes_on(fewest.steps(left), left[1]) {
                // The store of this thread answers when it is asked.
                if !self.writer.is_direct()
                    && (barrier.is_some()
                        || !self.inflight.is_empty()
                        || !self.lifecycle_inflight.is_empty()
                        || !self.work_reads.is_empty()
                        || self.will_reads.is_some()
                        || self.clock_checkpoint.is_some())
                {
                    wait.store_is_silent();
                }
                let mut fields = json!({
                    "details": {
                        "code": "pending_or_unknown",
                        "phase": "Shutdown",
                        "lifecycle_pending": status.lifecycle_pending,
                        "retired_flights": status.retired_flights,
                        "in_flight": self.inflight.len()+self.lifecycle_inflight.len(),
                        "closing_inputs": self.closing_inputs.len() + self.lifecycle.closes_waiting(),
                        "control_barrier_pending": barrier.is_some(),
                        "peers": self.peers.len(),
                    },
                });
                if let Some((pending, _)) = self.owner.lifecycle_dispatch() {
                    fields["operation"] = operation(pending);
                }
                self.events
                    .emit("shutdown_incomplete", fields)
                    .map_err(event_failure)?;
                return Err(Failure::plain("shutdown_incomplete"));
            }
            // The single-owner mode drives partial writes, terminal
            // receipts and closes meanwhile.
            crate::net::pause(Duration::from_millis(1));
        }
    }

    /// The clients' phase of a stop that waits `bound` for a step.
    #[cfg(test)]
    pub(crate) fn shutdown_within(&mut self, bound: Duration) -> Result<(), Failure> {
        self.shutdown_sessions(&mut self.stop_wait(bound))
    }

    /// A stop that waits `bound` for a step, those of the writer included.
    #[cfg(test)]
    pub(crate) fn stop_wait(&self, bound: Duration) -> StopWait {
        let mut stop = StopWait::for_test(&self.events, bound);
        stop.follow(&self.writer);
        stop
    }

    /// What the stop waits for from the clients: the connections still in
    /// the table, then with them everything their closes left to do. One
    /// thing becomes another on its way (a connection an end, an end a
    /// command), so only the sum tells what is done.
    fn left_at_stop(&self) -> [usize; 2] {
        let peers = self.peers.len();
        let work = self.sessions.unsettled()
            + self.inputs.total()
            + self.ack_inputs.len()
            + self.deferred_packets()
            + self.closing_inputs.len()
            + self.terminal_inputs.len()
            + self.control_inputs.len()
            + self.lifecycle.len()
            + self.lifecycle_inflight.len()
            + self.inflight.len()
            + self.work_reads.len()
            + usize::from(self.will_reads.is_some())
            + usize::from(self.clock_checkpoint.is_some())
            + self.frames.len();
        [peers, peers + work]
    }

    /// Apply the adapter responsibility before any following network effect
    /// can leave the outbox. The pure owner has already applied this exact
    /// known result; its non-reused operation also fences copied old effects.
    fn session_changed(&mut self, accepted: AppliedSessionChange) -> Result<(), Failure> {
        let AppliedSessionChange {
            operation: changed_by,
            connection,
            client_id,
            change,
        } = accepted;
        #[cfg(test)]
        if SUPPRESS_CLOSED_SESSION_CHANGE.with(std::cell::Cell::get)
            && connection.is_some_and(|generation| !self.peers.contains_key(&generation))
        {
            return Ok(());
        }
        if let Some(previous) = self.last_session_change {
            if previous.incarnation() != changed_by.incarnation()
                || previous.epoch() != changed_by.epoch()
                || previous.owner() != changed_by.owner()
            {
                return Err(Failure::plain("lifecycle_origin_mismatch"));
            }
            if changed_by.sequence() <= previous.sequence() {
                if let Some(pos) = self
                    .batch_session_changes
                    .iter()
                    .position(|op| *op == changed_by)
                {
                    self.batch_session_changes.swap_remove(pos);
                } else {
                    self.events
                        .emit(
                            "session_change_ignored",
                            json!({
                                "operation": operation(changed_by),
                                "details": {"code": "stale_lifecycle_result"},
                            }),
                        )
                        .map_err(event_failure)?;
                    return Ok(());
                }
            }
        }
        #[cfg(feature = "test-hooks")]
        if self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|dir| consume_control(&dir.join("capture-next-session-change")))
        {
            let copied = AppliedSessionChange {
                operation: changed_by,
                connection,
                client_id: client_id.clone(),
                change,
            };
            self.events
                .emit("session_change_copied", copied.fields())
                .map_err(event_failure)?;
            self.copied_session_change = Some(copied);
        }
        match change {
            SessionChange::Opened {
                session,
                revision,
                session_present,
                expiry,
                retired,
                ..
            } => {
                self.bindings_dirty = true;
                self.reload_session_opened(session);
                if let Some(old) = retired {
                    self.retire_session(old, &client_id)?;
                }
                if self.sessions.len() >= self.limits.capacities().sessions()
                    && !self.sessions.contains_key(client_id.as_slice())
                {
                    return Err(Failure::plain("session_cache_budget"));
                }
                if let Some(replaced) = self.sessions.insert(
                    client_id.clone(),
                    Session {
                        id: session,
                        revision,
                        client: client_id.clone(),
                        present: session_present,
                        expiry,
                        opened_by: Some(changed_by),
                        detached: None,
                    },
                ) {
                    self.session_ids.remove(&replaced.id);
                    self.session_revisions.remove(&replaced.id);
                    self.rebound.push(replaced.id);
                }
                self.session_ids.insert(session);
                self.rebound.push(session);
                self.session_revisions.insert(session, revision);
                let origin = self.origin();
                if let Some(generation) = connection {
                    // The incumbent of the session from this commit on.
                    self.incumbents.insert(session, generation);
                    // Sealed while its open was outstanding: its record
                    // learns its session, and its close the intent fixed
                    // at the seal.
                    let sealed = self
                        .closing_generations
                        .get_mut(&generation)
                        .map(|closing| {
                            closing.session = Some(session);
                            closing.opening = false;
                            closing.close_intent
                        });
                    let close_intent = sealed.flatten().or_else(|| {
                        self.session_requests
                            .of(generation)
                            .and_then(|pending| pending.close_intent)
                    });
                    self.session_requests.remove_of(generation);
                    if let Some(peer) = self.peers.get_mut(&generation) {
                        if peer.session.is_some_and(|original| original != session)
                            || peer
                                .opened_by(origin)
                                .is_some_and(|original| original != changed_by)
                        {
                            return Err(Failure::plain("transport_session_rebound"));
                        }
                        peer.session = Some(session);
                        peer.set_opened_by(changed_by, origin);
                        peer.connected = true;
                        peer.io.open_input(peer.arrived.open());
                        // The ordered CONNACK, not cache installation, releases
                        // the bounded pre-CONNACK ingress gate.
                        peer.pending = true;
                        // The client's DISCONNECT, read while the session
                        // opened, latched the facts of the close already.
                        if let Some(intent) = close_intent {
                            self.latch_close_facts(
                                generation,
                                "client_disconnect",
                                Some((
                                    intent.explicit.then_some(intent.expiry),
                                    intent.will,
                                    intent.observed_at,
                                )),
                            )?;
                        }
                    } else {
                        if let Some(intent) = close_intent.or_else(|| {
                            (expiry == SessionExpiry::OnDisconnect).then_some(CloseIntent {
                                expiry,
                                observed_at: 0,
                                explicit: false,
                                will: None,
                            })
                        }) && let Some(input) =
                            Self::closure_input(session, generation, Some(changed_by), intent)
                            && !self.left_to_the_next_start(&input, expiry)
                        {
                            if let Some(closing) = self.closing_generations.get_mut(&generation) {
                                closing.intent_queued =
                                    Self::intent_gates_successor(&input, expiry);
                            }
                            self.queue(input)?;
                        }
                        self.queue(Input::ConnectionClosed {
                            connection: generation,
                        })?;
                    }
                }
                self.forget_expiry(session);

                crate::events::lifecycle::session_established(
                    &self.events,
                    connection,
                    changed_by,
                    session,
                    session_present,
                    expiry,
                )
                .map_err(event_failure)?;
                self.rearm_ready_work(session, true);
            }
            SessionChange::Closed { session, .. } => {
                let timer = self.expiry_timers.get(&session);
                if let Some(deadline) = timer.and_then(|timer| timer.detached.deadline)
                    && self.session_now()? >= deadline
                {
                    self.sys.counts.expired += 1;
                }
                self.retire_session(session, &client_id)?;
            }
            SessionChange::Detached {
                session,
                expiry,
                detached,
            } => {
                let opened_by = self
                    .sessions
                    .detach(client_id.as_slice(), session, expiry, detached)
                    .ok_or_else(|| Failure::plain("detached_session_missing"))?
                    .opened_by;
                if detached.deadline.is_some() {
                    self.arm_expiry(
                        session,
                        ExpiryTimer {
                            guard: SessionGuard { session, opened_by },
                            detached,
                            queued: false,
                        },
                    );
                } else {
                    self.forget_expiry(session);
                }
            }
        }
        let high_water = match self.last_session_change {
            Some(prev) if prev.sequence() > changed_by.sequence() => prev,
            _ => changed_by,
        };
        self.last_session_change = Some(high_water);
        self.batch_session_changes.clear();
        if self.owner.lifecycle_count() != 0 {
            self.owner
                .copy_lifecycle_ops(&mut self.scratch_lifecycle_ops);
            for &op in &self.scratch_lifecycle_ops {
                if op.sequence() < high_water.sequence() {
                    self.batch_session_changes.push(op);
                }
            }
        }
        if self.owner.outbox().has_session_control() {
            for eff in self.owner.outbox().pending() {
                if let Effect::SessionChanged { operation, .. } = eff.effect()
                    && operation.sequence() < high_water.sequence()
                    && !self.batch_session_changes.contains(operation)
                {
                    self.batch_session_changes.push(*operation);
                }
            }
        }
        // No ClientID or payload bytes enter bounded lifecycle diagnostics.
        crate::events::lifecycle::session_changed(&self.events, connection, changed_by, &change)
            .map_err(event_failure)?;
        self.session_cardinality_dirty = true;
        self.emit_session_cardinality()
    }

    fn emit_session_cardinality(&mut self) -> Result<(), Failure> {
        if !self.session_cardinality_dirty {
            return Ok(());
        }
        if !self.events.records("session_cardinality") {
            // Computed for the audit record only.
            self.session_cardinality_dirty = false;
            return Ok(());
        }
        let owner = self.owner.session_status();
        // One flag per work turn, those refused and set aside included:
        // the record counts the turns of the lane.
        let turn = |input: &Input| matches!(input, Input::WorkAvailable { .. });
        let aside = self.inputs.aside().iter().filter(|(i, _)| turn(i)).count();
        let ready = self.queued_work_sessions.len().saturating_sub(aside);
        #[cfg(test)]
        assert!(
            KEEP_WORK_FLAG_AFTER_POP.with(std::cell::Cell::get)
                || ready == self.inputs.iter().filter(|input| turn(input)).count(),
            "a work turn and its flag disagree"
        );
        let values = [
            self.sessions.len(),
            owner.sessions,
            owner.bindings,
            self.work_reads.len(),
            ready,
            self.owner.emitted_deliveries(),
            self.session_requests.len()
                + self.lifecycle_inflight.len()
                + self.closing_inputs.len()
                + self.lifecycle.closes_waiting()
                + usize::from(owner.lifecycle_pending),
            owner.closed_generations,
            owner.retired_flights,
            owner.inbound,
            owner.outgoing,
            self.frames.len(),
            self.timers.len(),
        ];
        self.session_cardinality_dirty = false;
        if self.last_session_cardinality == Some(values) {
            return Ok(());
        }
        self.last_session_cardinality = Some(values);
        self.events
            .emit(
                "session_cardinality",
                json!({
                    "details": {
                        "session_cache": values[0],
                        "owner_sessions": values[1],
                        "owner_bindings": values[2],
                        "work_requests": values[3],
                        "work_ready": values[4],
                        "emit_registrations": values[5],
                        "lifecycle_requests": values[6],
                        "closed_generations": values[7],
                        "retired_flights": values[8],
                        "owner_inbound": values[9],
                        "owner_outgoing": values[10],
                        "frames": values[11],
                        "timers": values[12],
                    },
                }),
            )
            .map_err(event_failure)
    }

    fn pop_closing_input(&mut self) -> Option<Input> {
        let input = self.closing_inputs.pop_front()?;
        let generation = closing_generation(&input).expect("closing lane classification");
        if self
            .closing_generations
            .get(&generation)
            .is_none_or(|closing| closing.is_settled(&self.owner))
        {
            Some(input)
        } else {
            // Refused by the older input or the release: a release of that
            // input, its removal or the release's answer lets the close be
            // tried again.
            self.closing_inputs.refuse_back(input);
            None
        }
    }

    /// Holds the expiry timer of a detached session and its deadline.
    fn arm_expiry(&mut self, session: SessionId, timer: ExpiryTimer) {
        let due = timer.detached.deadline;
        if let Some(replaced) = self.expiry_timers.insert(session, timer) {
            self.session_deadlines.forget(session, &replaced);
        }
        if let Some(due) = due {
            self.session_deadlines.arm(session, due);
        }
    }

    /// Drops the expiry timer of `session`, if any, and its deadline.
    /// Its expiry waiting in the lifecycle queue, if any, goes with it:
    /// one left would be stale, and expiries of one session would
    /// accumulate.
    fn forget_expiry(&mut self, session: SessionId) {
        if let Some(timer) = self.expiry_timers.remove(&session) {
            self.session_deadlines.forget(session, &timer);
        }
        self.lifecycle.cancel_expiries(session);
    }

    /// The session `retired` of `client_id` has ended: what the caches and
    /// the queues hold of it goes, at the cost of what it holds.
    fn retire_session(
        &mut self,
        retired: SessionId,
        client_id: &SharedBytes,
    ) -> Result<(), Failure> {
        self.bindings_dirty = true;
        self.forget_expiry(retired);
        self.session_cardinality_dirty = true;
        if self
            .sessions
            .get(client_id.as_slice())
            .is_some_and(|cached| cached.id == retired)
        {
            self.sessions.remove(client_id.as_slice());
        }
        #[cfg(test)]
        assert!(
            self.sessions.values().all(|cached| cached.id != retired),
            "the session ended is cached under another ClientID than its change's"
        );
        self.session_ids.remove(&retired);
        self.rebound.push(retired);
        self.session_revisions.remove(&retired);
        self.pending_suback_notify.remove(&retired);
        if let Some(shards) = self.shards.as_mut() {
            shards.retire_session(retired);
        }
        self.pending_work.remove(&retired);
        self.read_line.leave(retired);
        self.owner
            .set_page_reads_wait(self.read_line.waits_for_room());
        // A turn waits in the lane only while its flag is set.
        if self.queued_work_sessions.remove(&retired) {
            note_end_visited(self.inputs.total());
            self.inputs.retain(
                |input| !matches!(input, Input::WorkAvailable { session } if *session == retired),
            );
        }
        #[cfg(test)]
        assert!(
            !self.inputs.all().chain(self.deferred_inputs.iter()).any(
                |input| matches!(input, Input::WorkAvailable { session } if *session == retired)
            ),
            "a work turn outlived its session"
        );
        #[cfg(feature = "test-hooks")]
        self.work_cache.retain(|_, item| item.target != retired);
        // Accepted reads retain their bounded effect correlation until their
        // reply arrives. SessionId is never reused, so that reply can then be
        // disposed without resurrecting work or retaining a tombstone.
        Ok(())
    }
    /// Reads the message clock into the owner before the first selection
    /// of a drain that has work, when anything can depend on it.
    fn refresh_message_clock(&mut self) -> Result<(), Failure> {
        let needs_clock = cfg!(any(test, feature = "test-hooks"))
            || self.message_clock_needed
            || self.message_last_time.is_none()
            || self.owner.has_expiring_messages();
        if needs_clock {
            let now = self.message_now()?;
            self.message_clock_needed = false;
            self.last_message_clock_sync = self.clock_now();
            let releases = self.owner.page_room_releases();
            // The message clock's step emits no effect (`Owner::plan`):
            // no reply room is set for it.
            if !matches!(
                self.owner.step(
                    Input::MessageClock { now },
                    TurnGrant {
                        work_limit: self.limits.turn_work,
                    }
                ),
                StepOutcome::Applied { .. }
            ) {
                return Err(Failure::plain("message_clock_not_applied"));
            }
            // An eviction frees rows or bytes of the payload cache,
            // whether or not it names a session it left work to: what
            // an input parked for them waits for.
            if self.owner.page_room_releases() != releases
                || (self.owner.last_step_may_unblock_work()
                    && self.owner.last_inline_ready_target().is_some())
            {
                self.releases.resource("clock eviction")?;
                self.offer_first_reader();
            }
            // An eviction names the sessions it left work to, read
            // before the next step replaces them.
            if self.owner.last_step_may_unblock_work()
                && let Some(first) = self.owner.last_inline_ready_target()
            {
                let extra = self.owner.last_inline_ready_extra().to_vec();
                if self.shards.is_some() {
                    self.queue_shard_ready_work(Some(first), &extra);
                } else {
                    self.rearm_ready_work(first, false);
                    for target in extra {
                        self.rearm_ready_work(target, false);
                    }
                }
            }
        }
        Ok(())
    }
    fn drain_inputs(&mut self) -> Result<(), Failure> {
        self.owner.live_freed(self.ready_peers.live.freed());
        self.step_inputs()?;
        self.settle_admitted();
        Ok(())
    }

    fn step_inputs(&mut self) -> Result<(), Failure> {
        // Without a queue bound nothing is skipped, so nothing is
        // journalled (the bound is set once, at start).
        if self.owner.queue_bounded() || !self.queue_dropped.pending.is_empty() {
            self.journal_queue_dropped()?;
        }
        // Clock observations support actual work; an empty or blocked ready
        // set must not manufacture owner transitions on every reactor poll.
        // Work that appears later in the drain (a retry its own dispatch
        // grants) reads it before the round that selects it.
        let mut clock_read = false;
        // A permit free while a session waits for one (returned outside a
        // disposition, or a limit raised): the session is offered its work.
        self.offer_first_reader();
        self.look_at_wide_line();
        // An input released from aside is taken back by the first round:
        // work of this drain like the queued ones.
        if !(self.inputs.is_empty()
            && self.inputs_released_aside() == 0
            && self.ack_inputs.is_empty()
            && self.control_inputs.is_empty()
            && self.closing_inputs.is_empty()
            && self.terminal_inputs.is_empty()
            && self.lifecycle.is_empty()
            && self.message_expiry_input.is_none()
            && !self.reload_expired_ready()
            && self.deferred_retries.min(self.deferred_inputs.len()) == 0)
        {
            clock_read = true;
            self.refresh_message_clock()?;
        }
        // Each control input queued when a round starts is selected at most
        // once in it: one handed back for want of capacity waits for the
        // next round, and the lanes behind it, which may hold the fact that
        // releases it, have their turn.
        let mut control_budget = self.control_inputs.len();
        #[cfg(test)]
        if !self.answer_permits.is_empty() {
            // Every answer queued is tried again in this drain.
            self.check_reply_permits("retry");
        }
        // The writer's mode is fixed for the run: read once per pass.
        let direct_writer = self.writer.is_direct();
        // So is the event level: without the record, a step only marks the
        // cardinality, and the end of the pass clears the mark.
        let cardinality_records = self.events.records("session_cardinality");
        // Work per pass, not a capacity: each of these inputs can leave an
        // effect in the core's box, which the dispatch after the step empties.
        let mut closing_budget = self.closing_inputs.len().min(self.limits.pass_facts);
        let mut terminal_budget = self.terminal_inputs.len().min(self.limits.pass_facts);
        // The message expiry, as a control input, has one turn per round.
        let mut expiry_turn = self.message_expiry_input.is_some();
        // The lifecycle queue is offered once per round at least: a set it
        // admits is stepped whole, beyond the budget (`planned_len`).
        let mut step_budget = (self.inputs.len()
            + self.ack_inputs.len()
            + self.control_inputs.len()
            + closing_budget
            + terminal_budget
            + usize::from(!self.lifecycle.is_empty())
            + usize::from(self.message_expiry_input.is_some())
            + usize::from(self.reload_expired_ready())
            + self.deferred_retries)
            .min(self.limits.drain_steps);
        #[cfg(test)]
        let first_budget = step_budget;
        let mut steps_taken = 0usize;
        let mut outbox_len_at_dispatch = self.owner.outbox().len();
        let mut dispatch_blocked = false;
        loop {
            let progress_before_pass = self.progress;
            if !self.inputs.aside().is_empty() {
                let free = self.owner.outbox().free_slots();
                let releases = &self.releases;
                let back = self
                    .inputs
                    .release_aside(|park| park_released(releases, free, park));
                // The inputs back from aside are this round's work too.
                step_budget = step_budget
                    .saturating_add(back)
                    .min(self.limits.drain_steps);
            }
            // A set the lifecycle queue admitted is stepped whole, member
            // by member, before any dispatch (ADR 0069): the budget does
            // not cut it.
            while steps_taken < step_budget || self.lifecycle.planned_len() != 0 {
                steps_taken += 1;
                // The input is popped once, straight into the slot the core
                // steps in place: every check below borrows it there.
                let mut from_retry = false;
                let mut input_slot = if self.deferred_retries == 0
                    && self.control_inputs.is_empty()
                    && self.closing_inputs.is_empty()
                    && self.terminal_inputs.is_empty()
                    && self.lifecycle.is_empty()
                    && self.message_expiry_input.is_none()
                    && !self.reload_expired_ready()
                {
                    self.pop_ordinary_input()
                } else {
                    let selected = self.pop_selected_input(
                        &mut from_retry,
                        &mut control_budget,
                        &mut closing_budget,
                        &mut terminal_budget,
                        &mut expiry_turn,
                    )?;
                    // A set admitted: its other members take steps of the
                    // budget, which grows by them, never past the drain's
                    // bound and the rest of one set.
                    if self.lifecycle_extra_steps != 0 {
                        step_budget = step_budget
                            .saturating_add(std::mem::take(&mut self.lifecycle_extra_steps))
                            .min(self.limits.drain_steps);
                    }
                    selected
                };
                let Some(input) = input_slot.as_mut() else {
                    break;
                };
                #[cfg(test)]
                if self.hold_delivery_claimed
                    && matches!(
                        input,
                        Input::StoreResult {
                            reply: StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryClaimed { .. }
                            )),
                            ..
                        }
                    )
                {
                    self.hold_delivery_claimed = false;
                    self.held_results.push(input_slot.take().expect("selected"));
                    continue;
                }
                #[cfg(test)]
                if self.hold_inbound_released
                    && matches!(
                        input,
                        Input::StoreResult {
                            reply: StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::InboundReleased { .. }
                            )),
                            ..
                        }
                    )
                {
                    self.hold_inbound_released = false;
                    self.held_results.push(input_slot.take().expect("selected"));
                    continue;
                }
                #[cfg(test)]
                if self.hold_receipts_collected && matches!(input, Input::ReceiptsCollected { .. })
                {
                    self.held_results.push(input_slot.take().expect("selected"));
                    continue;
                }
                #[cfg(test)]
                if self.hold_will_page
                    && matches!(input, Input::WillPage { items, .. } if !items.is_empty())
                {
                    self.hold_will_page = false;
                    self.held_results.push(input_slot.take().expect("selected"));
                    continue;
                }
                // While a generation is closing, an input of it taken is
                // disposed of, and the last closing fact of one retires
                // its record once applied.
                // Already collected TCP facts of a sealed generation precede
                // its logical close: they are current until it retires. Its
                // transport is already shut down, and no later bytes are
                // admitted this way.
                let (sealed, retires, intent_of) = if self.closing_generations.is_empty() {
                    (false, None, None)
                } else if let Some(taken) = self.closing_input_taken(input) {
                    taken
                } else {
                    continue;
                };
                if !from_retry
                    && !self.deferred_by_conn.is_empty()
                    && let Some(connection) = deferral_connection(input)
                    && self.deferred_by_conn.contains_key(&connection)
                    && self.waits_behind_deferred(connection, input)
                {
                    let input = input_slot.take().expect("taken above");
                    self.push_deferred_back(input);
                    continue;
                }
                // One classification of the input: the data plane in line,
                // every other input out of line. Its admission first (an
                // input of a closed connection is disposed of here), then
                // the rooms its step needs, then what the loop reads of it.
                let mut facts = StepFacts::default();
                if !self.classify_input(&mut input_slot, sealed, &mut facts)? {
                    // A member of a planned set disposed of before its step
                    // (its connection closed, or its takeover blocked
                    // again): it leaves the queue; the last of a set ends
                    // the set, dispatched before anything else steps.
                    if self.lifecycle.member_disposed() {
                        let accepted = self.dispatch_returning_accepted()?;
                        outbox_len_at_dispatch = self.owner.outbox().len();
                        dispatch_blocked = accepted == 0 && outbox_len_at_dispatch > 0;
                    }
                    continue;
                }
                #[cfg(any(test, feature = "model-trace"))]
                let input = input_slot
                    .as_mut()
                    .expect("an input classified for its step");
                #[cfg(test)]
                let traced_input = self.selection_trace.is_some().then(|| format!("{input:?}"));
                #[cfg(feature = "model-trace")]
                let traced_result = trace_open_result(&self.owner, input);
                #[cfg(feature = "model-trace")]
                if let Some(shards) = self.shards.as_mut() {
                    shards.lease_reply = trace_lease_reply(input);
                }
                #[cfg(feature = "model-trace")]
                let takeover_input = self.takeover_input(input);
                let mut applied = false;
                // What the owner says of this step, read as soon as it is
                // applied: the dispatch below can close a connection and
                // drain the inputs again, and each nested step replaces
                // these hints.
                let mut absorbed = false;
                let mut may_unblock_work = false;
                let mut inline_ready: Option<SessionId> = None;
                let mut inline_ready_extra: Vec<SessionId> = Vec::new();
                let work_limit = if facts.unbounded_work {
                    WorkUnits::new(u64::MAX)
                } else {
                    self.limits.turn_work
                };
                let inputs_before_dispatch = self.inputs.len();
                let mut dispatched_inline = false;
                let mut inline_accepted = 0usize;
                let mut inline_changed: Option<AppliedSessionChange> = None;
                let mut inline_error: Option<Failure> = None;
                #[cfg(test)]
                let forced = if self
                    .force_result_capacity
                    .take_if(|forced| {
                        matches!(input_slot.as_ref(), Some(Input::StoreResult { operation, .. }) if operation == forced)
                    })
                    .is_some()
                {
                    self.forced_release_owed = true;
                    Some((Resource::EffectSlots, WakeCondition::EffectAccepted))
                } else if let Some((forced, resource)) = self.force_packet_capacity
                    && matches!(input_slot.as_ref(), Some(Input::Packet { connection, .. }) if *connection == forced)
                {
                    Some((resource, WakeCondition::ResultDelivered))
                } else if let Some(forced) = self.force_result_slots
                    && input_slot.as_ref().is_some_and(forced)
                {
                    Some((Resource::ResultSlots, WakeCondition::ResultDelivered))
                } else if let Some(forced) = self.force_work_capacity
                    && matches!(input_slot.as_ref(), Some(Input::WorkAvailable { session }) if *session == forced)
                {
                    Some((Resource::EffectSlots, WakeCondition::EffectAccepted))
                } else if let Some(forced) = self.force_ack_capacity
                    && matches!(input_slot.as_ref(), Some(Input::ObservedPuback { connection, .. }) if connection.generation == forced)
                {
                    Some((Resource::ReceiptSlots, WakeCondition::ResultDelivered))
                } else if let Some((forced, forced_id, resource)) = self.force_pubrec_capacity
                    && matches!(input_slot.as_ref(), Some(Input::ObservedQos2Ack { connection, packet_id, .. }) if connection.generation == forced && forced_id.is_none_or(|id| id == *packet_id))
                {
                    let wake = match resource {
                        Resource::EffectSlots => WakeCondition::EffectAccepted,
                        Resource::Work => WakeCondition::TurnGranted,
                        Resource::ExchangeSlots
                        | Resource::PayloadBytes
                        | Resource::Reservations => WakeCondition::ResourceReleased,
                        _ => WakeCondition::ResultDelivered,
                    };
                    Some((resource, wake))
                } else {
                    None
                };
                #[cfg(not(test))]
                let forced: Option<(Resource, WakeCondition)> = None;
                // Without delivery shards a read of stored work is admitted
                // before the core may emit it: the step takes the page
                // permit first, or the core hands the notification back
                // before any effect (`Owner::set_page_reads_admitted`).
                let reader = facts.reader.filter(|_| forced.is_none());
                let page_grant = reader.and_then(|session| {
                    let grant = if self
                        .read_line
                        .may_read(session, || self.owner.connection_of(session))
                    {
                        self.take_page_permit()
                    } else {
                        None
                    };
                    self.owner.set_page_reads_admitted(grant.is_some());
                    grant
                });
                // The live lifecycle before a step outside the data plane:
                // its transitions write the kept bits of the lifecycle
                // choice (`lifecycle_stepped`). A step of the data plane
                // changes no lifecycle flight (checked in test builds).
                // Watched only outside the data plane, and only while the
                // queue or a live flight is not quiet, or for a step that
                // may admit one without a plan: one test otherwise.
                let live_before = if facts.other {
                    self.owner.lifecycle_count()
                } else {
                    0
                };
                let lifecycle_watch = facts.other
                    && (facts.may_raise_lifecycle || !self.lifecycle.quiet(live_before));
                #[cfg(test)]
                let live_checked = self.owner.lifecycle_count();
                // Only a planned member, or a fenced end issued again at
                // its deadline, may raise the live lifecycle (checked in
                // test builds, for every step).
                #[cfg(test)]
                let may_raise = self.lifecycle.current_class().is_some()
                    || matches!(input_slot.as_ref(), Some(Input::Deadline { .. }));
                let step_outcome = if let Some((resource, wake)) = forced {
                    mqttiumd_core::owner::StepResult::NeedCapacity {
                        need: mqttiumd_contract::capacity::CapacityNeed {
                            resource,
                            amount: 1,
                            wake,
                        },
                        work_used: WorkUnits::new(0),
                    }
                } else if !cfg!(feature = "test-hooks")
                    && !self.effects_held()
                    && !facts.zero_effect_step
                    && (!facts.fast_batch_step || direct_writer)
                    && self.owner.outbox_is_empty()
                    && !self.bindings_dirty
                    && !self.timers_dirty
                    && facts.opening.is_none()
                    && facts.lifecycle_result.is_none()
                    && !facts.will_progress
                    && !facts.may_change_bindings
                    && self.owner.lifecycle_count() == 0
                {
                    dispatched_inline = true;
                    let shards_active = self.shards.is_some();
                    // Each consumer drains its vector after the step that filled
                    // it, also when it stops on an error, and a dispatch takes
                    // its vectors before anything can drain the inputs again:
                    // a step nested there finds them empty. Checked in every
                    // build: a nested step that met another dispatch's closes
                    // or notifications would apply them out of their order.
                    if !(self.sink_close.is_empty()
                        && self.sink_mark_pending.is_empty()
                        && self.sink_work_targets.is_empty()
                        && self.sink_attach_ready.is_empty()
                        && self.sink_suback_ready.is_empty())
                    {
                        return Err(Failure::plain("inline_dispatch_reentered"));
                    }
                    // The sink is dropped where it is built, at the end of
                    // this block: moved into a drop, its whole value would
                    // be copied at every step.
                    let (outcome, wake_control) = {
                        let mut sink = Sink {
                            writer: &mut self.writer,
                            limits: &self.limits,
                            peers: &mut self.peers,
                            events: self.events.counted(&self.local_tallies),
                            inflight: &mut self.inflight,
                            lifecycle_inflight: &mut self.lifecycle_inflight,
                            reply_pools: &self.reply_pools,
                            lifecycle_ops: &[],
                            outbox_lifecycle_resolves: &mut self.outbox_lifecycle_resolves,
                            will_reads: &mut self.will_reads,
                            work_reads: &mut self.work_reads,
                            writer_pending: &mut self.writer_pending,
                            #[cfg(feature = "model-trace")]
                            sessions: &self.sessions,
                            bindings: &self.cached_bindings,
                            #[cfg(feature = "test-hooks")]
                            work_cache: &self.work_cache,
                            #[cfg(feature = "test-hooks")]
                            hooks: &self.hooks,
                            #[cfg(feature = "test-hooks")]
                            emission_barriers: &mut self.emission_barriers,
                            #[cfg(feature = "test-hooks")]
                            releasing_qos0: false,
                            timers: &mut self.timers,
                            inputs: &mut self.inputs,
                            queued_work_sessions: &mut self.queued_work_sessions,
                            pending_work: &mut self.pending_work,
                            terminal_inputs: &mut self.terminal_inputs,
                            terminal_effects: &mut self.terminal_effects,
                            ordinary_reserved: self.deferred_inputs.len()
                                + self.wide.len()
                                + self.will_connects.len()
                                + self.ack_inputs.len(),
                            frames: &mut self.frames,
                            live: &self.ready_peers.live,
                            shards_active,
                            shard_attach_ready: &mut self.sink_attach_ready,
                            shard_suback_ready: &mut self.sink_suback_ready,
                            close: &mut self.sink_close,
                            output_ended: &mut self.sink_output_ended,
                            mark_pending_peers: &mut self.sink_mark_pending,
                            pending_work_targets: &mut self.sink_work_targets,
                            wake_control: false,
                            session_change: None,
                            error: None,
                            #[cfg(debug_assertions)]
                            budget: self.pass_now.map(|now| {
                                (now, self.started, self.limits.settings.bounds.connect)
                            }),
                        };
                        let mut replay_sink = self.retained_output.sink(&mut sink);
                        let (outcome, accepted) = if let Some(shards) = self.shards.as_mut() {
                            self.owner.step_and_dispatch_in_place_with_oracle(
                                &mut input_slot,
                                TurnGrant { work_limit },
                                &mut replay_sink,
                                shards,
                            )
                        } else {
                            self.owner.step_and_dispatch_in_place(
                                &mut input_slot,
                                TurnGrant { work_limit },
                                &mut replay_sink,
                            )
                        };
                        inline_accepted = accepted;
                        // A session change is rare: its large value is moved
                        // out only when there is one.
                        if sink.session_change.is_some() {
                            inline_changed = sink.session_change.take();
                        }
                        inline_error = sink.error.take();
                        (outcome, sink.wake_control)
                    };
                    if wake_control {
                        self.writer.wake_control();
                    }
                    // The effects the step submitted inline took their
                    // charges without passing through the box: the check
                    // of the dispatch runs at their submission too. A step
                    // refused submitted none, and its input is in no lane.
                    #[cfg(test)]
                    if matches!(outcome, mqttiumd_core::owner::StepResult::Applied { .. }) {
                        self.check_reservations("inline dispatch");
                    }
                    outcome
                } else if let Some(shards) = self.shards.as_mut() {
                    self.owner.step_in_place_with_oracle(
                        &mut input_slot,
                        TurnGrant { work_limit },
                        shards,
                    )
                } else {
                    self.owner
                        .step_in_place(&mut input_slot, TurnGrant { work_limit })
                };
                #[cfg(test)]
                if let Some(input) = traced_input {
                    self.trace_selection(input, format!("{step_outcome:?}"));
                }
                if lifecycle_watch {
                    self.lifecycle_stepped(
                        live_before,
                        matches!(
                            step_outcome,
                            mqttiumd_core::owner::StepResult::Applied { .. }
                        ),
                    );
                }
                #[cfg(test)]
                assert!(
                    may_raise || self.owner.lifecycle_count() <= live_checked,
                    "lifecycle_admitted_outside_the_plan: {} -> {} by a step that is no planned member",
                    live_checked,
                    self.owner.lifecycle_count()
                );
                #[cfg(test)]
                if facts.other {
                    self.check_lifecycle_held();
                }
                #[cfg(test)]
                if !facts.other {
                    assert_eq!(
                        self.owner.lifecycle_count(),
                        live_checked,
                        "lifecycle_changed_by_a_data_plane_step"
                    );
                }
                // Read at once: a nested step replaces the owner's hints.
                let page_refused = reader.is_some() && self.owner.last_step_page_refused();
                if let Some(session) = reader {
                    if let Some(grant) = page_grant
                        && let Some(read) = self.owner.last_page_read()
                    {
                        self.page_permits.insert(read, grant);
                        self.read_line
                            .begin(session, self.owner.connection_of(session), read);
                        self.owner.set_page_reads_wait(false);
                    }
                    #[cfg(test)]
                    self.check_page_permits("page planning");
                }
                match step_outcome {
                    mqttiumd_core::owner::StepResult::Applied { .. } => {
                        applied = true;
                        if from_retry {
                            self.progress_at.line = crate::mono::now();
                            self.line_packet_went();
                        }
                        if facts.other {
                            self.applied_other_first(&facts)?;
                            // An answer, a deadline or a lifecycle step may
                            // resolve a session's release: a close waiting
                            // unsettled may now hold its condition.
                            if self.lifecycle.has_unsettled() {
                                self.lifecycle_settle_due = true;
                            }
                        }
                        if let Some((connection, order)) = facts.packet {
                            self.packet_admitted(connection, order);
                        }
                        if facts.stepped_release && self.owner.release_wake_owed() {
                            self.release_requested();
                        }
                        #[cfg(feature = "model-trace")]
                        crate::model_trace::emit(|| trace_owner_result(&self.owner, traced_result));
                        #[cfg(feature = "model-trace")]
                        self.trace_owner_takeover(takeover_input);
                        absorbed = self.owner.last_step_absorbed();
                        // An answer of the store (a lifecycle, business,
                        // Will or receipt answer) may admit the lifecycle
                        // member refused before it.
                        if facts.reply_input
                            || facts.answer_effect.is_some()
                            || facts.is_receipt_collected
                            || facts.lifecycle_answered
                        {
                            self.lifecycle.clear_latch();
                        }
                        // What parked inputs wait for (`lane::Releases`):
                        // nothing an absorbed input returned.
                        if !absorbed {
                            self.releases.result("applied step")?;
                            if facts.is_receipt_collected || facts.is_recovery {
                                self.releases.receipt("receipt collection")?;
                            }
                            if facts.wakes_business || facts.returns_credit {
                                self.releases.resource("credit returned")?;
                            }
                        }
                        debug_assert!(
                            !self.owner.outbox().has_live_reservations(),
                            "a reservation outlived the step that took it"
                        );
                        may_unblock_work = self.owner.last_step_may_unblock_work();
                        if may_unblock_work {
                            inline_ready = self.owner.last_inline_ready_target();
                            if inline_ready.is_some()
                                && !self.owner.last_inline_ready_extra().is_empty()
                            {
                                inline_ready_extra = self.owner.last_inline_ready_extra().to_vec();
                            }
                        }
                        self.progress = self.progress.wrapping_add(1);
                        if facts.is_receipt_collected {
                            self.receipt_pressure_blocked = false;
                        }
                        if self.capacity_waiters != 0
                            && let Some(peer) =
                                facts.business.and_then(|key| self.peers.get_mut(&key))
                            && let Some(cold) = peer.cold.as_mut()
                            && cold.capacity_wait.take().is_some()
                        {
                            self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
                            peer.gc_cold();
                        }
                        if facts.other {
                            self.applied_other_then(&mut facts)?;
                        }
                        // An absorbed input (a stale, repeated or unretained
                        // result) returned nothing anyone waits for.
                        if (facts.wakes_business || facts.returns_credit) && !absorbed {
                            // Read from the clock, not the pass's reading:
                            // a process stopped since that reading would
                            // charge the stop to the waiting connections.
                            if self.capacity_waiters != 0 {
                                self.progress_at.credit = crate::mono::now();
                            }
                            // What the deferred packets wait for may be there
                            // now, whatever receipt pressure another input
                            // left: a head waiting for a result slot is
                            // released by this step, not by the collection.
                            // They are tried again from the oldest, each ahead
                            // of later bytes of its connection, until one still
                            // cannot be served; that one stops the walk (`defer`),
                            // so each such step grants one bounded walk, and
                            // only a step that returned something grants one.
                            // Control packets can still pass while a durable
                            // routing mutation remains unresolved.
                            self.retry_deferred();
                        }
                        // Applied in part: a page of Wills.
                        if facts.other
                            && let Some(page) = input_slot.take()
                        {
                            self.will_page_goes_on(page)?;
                            // The rest of the page has its step in this pass:
                            // its Wills reach the writer together.
                            step_budget =
                                step_budget.saturating_add(1).min(self.limits.drain_steps);
                        }
                    }
                    mqttiumd_core::owner::StepResult::NeedCapacity { need, .. } => {
                        let input = input_slot.take().expect("input retained on NeedCapacity");
                        if !self.step_needs_capacity(
                            input,
                            need,
                            work_limit,
                            page_refused,
                            &facts,
                            from_retry,
                        )? {
                            continue;
                        }
                    }
                    mqttiumd_core::owner::StepResult::Exhausted { .. } => {
                        return Err(core_exhausted());
                    }
                    mqttiumd_core::owner::StepResult::Fatal(fault) => {
                        return Err(self.core_fault(fault));
                    }
                }
                // The close intent applied has entered the lifecycle order
                // (or found nothing left to end): a successor may follow.
                if let Some(generation) = intent_of
                    && applied
                    && let Some(closing) = self.closing_generations.get_mut(&generation)
                {
                    closing.intent_queued = false;
                }
                if let Some(generation) = retires
                    && applied
                {
                    self.retire_closing(generation);
                }
                if applied {
                    if self.shards.is_some() {
                        self.shard_post_step(facts.was_rejected_certain);
                    }
                    if let Some((connection, packet_id, reason, target)) = facts.observed_puback
                        && self.owner.last_observed_puback_ignored()
                    {
                        self.journal_puback_ignored(
                            connection,
                            packet_id,
                            reason,
                            Some(target),
                            "no_current_matching_occurrence",
                        )?;
                    }
                    self.session_cardinality_dirty = true;
                    if facts.may_change_bindings {
                        self.bindings_dirty = true;
                    }
                    // A terminal result is consumed only after the exact input was
                    // applied. The timers whose deadline ended are dropped at the
                    // end of the pass, or before a dispatch that nears their bound.
                    if facts.may_change_timers {
                        self.timers_dirty = true;
                    }
                }
                if applied && (facts.returns_credit || facts.wakes_business) {
                    dispatch_blocked = false;
                }
                if dispatched_inline {
                    // As in `dispatch_returning_accepted`: the closes are
                    // taken out of the sink's vector and the session change
                    // applied before anything below can drain the inputs
                    // again.
                    let inline_close = std::mem::take(&mut self.sink_close);
                    // The ended outputs go with their close list.
                    let inline_ended = std::mem::take(&mut self.sink_output_ended);
                    // Published before any callback below can re-enter
                    // the drain: an input refused there sees it.
                    if inline_accepted != 0 {
                        self.releases.effect("inline dispatch")?;
                        self.lifecycle.clear_latch();
                    }
                    let had_close_or_change = inline_changed.is_some() || !inline_close.is_empty();
                    if inline_error.is_none()
                        && let Some(changed) = inline_changed
                    {
                        self.session_changed(changed)?;
                    }
                    if !self.sink_mark_pending.is_empty() {
                        // A closing flush done at once may drain the inputs
                        // again: the step's notifications wait outside the
                        // sink's vectors meanwhile.
                        let attach = std::mem::take(&mut self.sink_attach_ready);
                        let suback = std::mem::take(&mut self.sink_suback_ready);
                        let targets = std::mem::take(&mut self.sink_work_targets);
                        self.sink_marked_pending()?;
                        self.sink_attach_ready.extend(attach);
                        self.sink_suback_ready.extend(suback);
                        self.sink_work_targets.extend(targets);
                    }
                    if !self.sink_attach_ready.is_empty()
                        || !self.sink_suback_ready.is_empty()
                        || !self.sink_work_targets.is_empty()
                    {
                        self.inline_shard_ready()?;
                    }
                    if inline_accepted != 0 {
                        self.progress = self.progress.wrapping_add(1);
                        if std::mem::take(&mut self.effects_awaited) {
                            self.retry_deferred();
                        }
                    }
                    if let Some(error) = inline_error {
                        return Err(error);
                    }
                    if !inline_close.is_empty() {
                        self.inline_closes(inline_close, inline_ended)?;
                    }
                    if inline_accepted != 0 || had_close_or_change {
                        self.session_cardinality_dirty = true;
                        if cardinality_records {
                            self.emit_session_cardinality()?;
                        }
                    }
                    outbox_len_at_dispatch = self.owner.outbox().len();
                    dispatch_blocked = inline_accepted == 0 && outbox_len_at_dispatch > 0;
                } else {
                    // While members of a planned set remain, nothing is
                    // dispatched: the set goes to the writer whole.
                    // A set ended is dispatched at once, whatever its
                    // members: no other input steps between them and the
                    // dispatch.
                    let set_ends = self.lifecycle.take_set_end();
                    let must_dispatch = (!applied || self.lifecycle.planned_len() == 0)
                        && (set_ends
                            || !applied
                            || !facts.fast_batch_step
                            || self.owner.queued_qos0_ready()
                            || self.single_step_hooks()
                            || self.owner.outbox().free_slots() < 16
                            || (!dispatch_blocked
                                && self
                                    .owner
                                    .outbox()
                                    .len()
                                    .saturating_sub(outbox_len_at_dispatch)
                                    >= 32));
                    if must_dispatch {
                        let accepted = self.dispatch_returning_accepted()?;
                        outbox_len_at_dispatch = self.owner.outbox().len();
                        dispatch_blocked = accepted == 0 && outbox_len_at_dispatch > 0;
                    }
                }
                if applied && facts.other {
                    self.other_input_settled(&facts, absorbed)?;
                }
                if applied && may_unblock_work {
                    if self.shards.is_some() {
                        self.queue_shard_ready_work(inline_ready, &inline_ready_extra);
                    } else {
                        // The session the input names, then every session
                        // the step reported: a step whose input names none,
                        // or another, can free a window (an expired copy
                        // removed, a claim refused).
                        if let Some((session, initial)) = facts.ready_work {
                            self.rearm_ready_work(session, initial);
                        }
                        if let Some(first) = inline_ready {
                            if facts.ready_work.is_none_or(|(session, _)| session != first) {
                                self.rearm_ready_work(first, false);
                            }
                            for target in inline_ready_extra {
                                self.rearm_ready_work(target, false);
                            }
                        }
                    }
                }
                if applied && !self.read_line.is_empty() {
                    if let Some(session) = reader {
                        self.reader_stepped(session);
                    }
                    self.offer_first_reader();
                }
                if applied && self.inputs.len() > inputs_before_dispatch {
                    step_budget = step_budget
                        .saturating_add(self.inputs.len() - inputs_before_dispatch)
                        .min(self.limits.drain_steps);
                }
            }
            if self.timers_dirty {
                self.drop_ended_timers();
            }
            self.dispatch()?;
            self.look_for_room();
            self.drain_pending_work();
            if !direct_writer || self.progress == progress_before_pass {
                break;
            }
            self.writer_results()?;
            let extra = self.inputs.len()
                + self.ack_inputs.len()
                + self.control_inputs.len()
                + self.closing_inputs.len().min(self.limits.pass_facts)
                + self.terminal_inputs.len().min(self.limits.pass_facts)
                + self.lifecycle_untried()
                + self.deferred_retries;
            if extra == 0 || steps_taken >= self.limits.drain_steps {
                break;
            }
            if !clock_read {
                clock_read = true;
                self.refresh_message_clock()?;
            }
            control_budget = self.control_inputs.len();
            expiry_turn = self.message_expiry_input.is_some();
            closing_budget = self.closing_inputs.len().min(self.limits.pass_facts);
            terminal_budget = self.terminal_inputs.len().min(self.limits.pass_facts);
            step_budget = steps_taken
                .saturating_add(extra)
                .min(self.limits.drain_steps);
            outbox_len_at_dispatch = self.owner.outbox().len();
            dispatch_blocked = false;
        }
        #[cfg(test)]
        DRAIN_BUDGET.with(|budget| budget.set((first_budget, step_budget)));
        #[cfg(test)]
        self.check_lifecycle_idle();
        if self.inputs.total() == 0 {
            self.inputs.clear();
        }
        if self.terminal_inputs.is_empty() {
            self.terminal_inputs.clear();
        }
        if self.closing_inputs.is_empty() {
            self.closing_inputs.clear();
        }
        if self.deferred_inputs.is_empty() {
            self.deferred_inputs.clear();
        }
        self.schedule_maintenance();
        self.tell_will_deferred()?;
        self.emit_session_cardinality()?;
        Ok(())
    }
    /// An input taken while a generation is closing, before its step
    /// (cold): whether it is of a sealed generation, the generation whose
    /// record retires once it is applied and the close intent it carries;
    /// `None` when it is disposed of here. Already collected TCP facts of
    /// a sealed generation precede its logical close: they are current
    /// until it retires. Its transport is already shut down, and no later
    /// bytes are admitted this way.
    #[cold]
    #[inline(never)]
    fn closing_input_taken(
        &mut self,
        input: &Input,
    ) -> Option<(
        bool,
        Option<ConnectionGeneration>,
        Option<ConnectionGeneration>,
    )> {
        let sealed = match self.sealed_input_taken(input) {
            Some(true) => return None,
            Some(false) => true,
            None => false,
        };
        let mut retires = None;
        let mut intent_of = None;
        if Self::closing_input(input) {
            retires = self.terminal_closing_fact(input);
            if !matches!(input, Input::ConnectionClosed { .. }) {
                intent_of = closing_generation(input);
            }
        }
        Some((sealed, retires, intent_of))
    }

    /// A step the owner refused for want of capacity (cold): the input is
    /// handed back where what it waits for releases it. `Ok(false)` when
    /// nothing else of the step remains (a read of stored work that waits).
    #[cold]
    #[inline(never)]
    fn step_needs_capacity(
        &mut self,
        input: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
        work_limit: WorkUnits,
        page_refused: bool,
        facts: &StepFacts,
        from_retry: bool,
    ) -> Result<bool, Failure> {
        if need.resource == Resource::Work {
            return Err(self.work_grant_exceeded(&input, work_limit, need.amount));
        }
        // A read of stored work that must wait: its session waits in the
        // line, the notification handed back whole (nothing was published).
        if page_refused && let Input::WorkAvailable { session } = input {
            let connection = self.owner.connection_of(session);
            self.read_line.wait(session, connection);
            if need.resource == Resource::PayloadBytes {
                // The bytes of messages that cannot be sent now, durable in
                // the store, give way, for this read and for every input
                // that waits for them.
                if self.owner.evict_unsendable_payloads(need.amount) > 0 {
                    self.releases.resource("payload eviction")?;
                    self.queue_work_front(session);
                } else {
                    self.read_line.refused(connection, need.amount);
                    self.room.read_refused();
                }
                self.owner
                    .set_page_reads_wait(self.read_line.waits_for_room());
            }
            return Ok(false);
        }
        self.last_refusal = Some(need.resource);
        // No room for the answer of a lifecycle request: the disposition
        // of one takes it back.
        if need.resource == Resource::ResultSlots && need.wake == WakeCondition::ResourceReleased {
            self.lifecycle_room_waits = true;
            self.reply_room_waits = true;
        }
        // A full receipt window asks for the collection that
        // frees it (a store that keeps no receipts has none);
        // a packet asks for it where it is deferred. So does
        // a transition refused for result slots while the
        // control receipts are full (a rejected takeover's
        // follow-up close needs one).
        if ((need.resource == Resource::ReceiptSlots && !matches!(input, Input::Packet { .. }))
            || (need.resource == Resource::ResultSlots
                && need.wake == WakeCondition::ResultDelivered
                && self.owner.control_receipts_full()))
            && self.owner.receipt_status().is_some()
        {
            self.receipt_pressure_blocked = true;
            // Once per change of what a collection can do:
            // while the one outstanding is unanswered, the
            // maintenance is applied as nothing, and asked
            // again by each retry it allows, it would turn
            // the coordinator pass after pass.
            let eligibility = self.collection_eligibility();
            if self.maintenance_asked != Some(eligibility) {
                self.maintenance_asked = Some(eligibility);
                self.maintenance_needed = true;
            }
        }
        self.requeue_needing_capacity(input, need, facts.business, from_retry)?;
        #[cfg(test)]
        if facts.answer_effect.is_some() {
            self.check_reply_permits("refusal");
        }
        Ok(true)
    }

    /// Sets the owner's reply room before a step that may emit an effect
    /// awaiting an answer (`Owner::set_reply_room`).
    #[inline]
    fn set_owner_reply_room(&mut self) {
        let free = self.reply_room();
        #[cfg(test)]
        let free = FORCE_REPLY_ROOM.with(std::cell::Cell::get).unwrap_or(free);
        self.owner
            .set_reply_room(mqttiumd_core::owner::ReplyRoom { free });
    }

    /// The one classification of the input in `slot` before its step: its
    /// admission (`Ok(false)`: disposed of here), the rooms its step needs
    /// and what the step loop reads of it (`facts`). The data plane (a
    /// packet, a frame result, an observed acknowledgement) is classified
    /// here, in line; every other input by `classify_other_input`.
    #[inline(always)]
    fn classify_input(
        &mut self,
        slot: &mut Option<Input>,
        sealed: bool,
        facts: &mut StepFacts,
    ) -> Result<bool, Failure> {
        #[cfg(test)]
        self.check_writer_pending();
        let Some(input) = slot.as_mut() else {
            return Ok(false);
        };
        // A PINGREQ and a plain QoS 0 publication emit no effect awaiting
        // an answer (`plan_packet`, `plan_qos0_packet`; the core's test
        // `a_plain_qos0_publication_needs_no_reply_room`): the room the
        // core holds is left as it is. Any other step may emit a business
        // `Persist`, a resolution or a Will read: the core emits one only
        // with room for its answer.
        let mut reply_room = true;
        match input {
            Input::ObservedPuback {
                connection,
                packet_id,
                reason,
                target,
            } => {
                let (conn, pi, rsn) = (*connection, *packet_id, *reason);
                if !(sealed || self.admit_generation(conn.generation)?) {
                    self.journal_puback_ignored(conn, pi, rsn, *target, "connection_closed")?;
                    self.closes_may_settle();
                    return Ok(false);
                }
                #[cfg(feature = "test-hooks")]
                if MUTANT_REBIND_OBSERVED_PUBACK {
                    *target = self.owner.puback_target(conn, pi);
                }
                if target.is_none() {
                    self.journal_puback_ignored(
                        conn,
                        pi,
                        rsn,
                        None,
                        "no_current_matching_occurrence",
                    )?;
                }
                facts.observed_puback = target.map(|target| (conn, pi, rsn, target));
                facts.fast_batch_step = true;
                facts.ready_work = Some((conn.session, false));
            }
            Input::ObservedQos2Ack { connection, .. } => {
                facts.fast_batch_step = true;
                facts.ready_work = Some((connection.session, false));
            }
            Input::Packet {
                connection,
                ingress_order,
                packet,
            } => {
                facts.packet = Some((*connection, *ingress_order));
                if matches!(
                    packet,
                    InboundPacket::Puback { .. } | InboundPacket::Qos2Ack { .. }
                ) {
                    return Err(Failure::plain("uncorrelated_puback_input"));
                }
                if !(sealed || self.admit_generation(*connection)?) {
                    // A close behind it may go now.
                    self.closes_may_settle();
                    return Ok(false);
                }
                match packet {
                    InboundPacket::Publish { qos, retain, .. } => {
                        facts.business = Some(*connection);
                        facts.fast_batch_step = !matches!(qos, Qos::AtMostOnce);
                        reply_room = !matches!(qos, Qos::AtMostOnce) || *retain;
                    }
                    InboundPacket::Pubrel { .. } => {
                        facts.fast_batch_step = true;
                        facts.may_change_timers = !self.timers.is_empty();
                        facts.stepped_release = true;
                    }
                    InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. } => {
                        facts.business = Some(*connection);
                    }
                    InboundPacket::Pingreq => reply_room = false,
                    InboundPacket::ConnectResume { client_id } => {
                        facts.may_change_bindings = true;
                        facts.may_change_timers = !self.timers.is_empty();
                        facts.ready_work = self
                            .sessions
                            .get(client_id.as_slice())
                            .map(|s| (s.id, true));
                    }
                    // Refused above: an acknowledgement reaches the core
                    // as an observed one.
                    InboundPacket::Puback { .. } | InboundPacket::Qos2Ack { .. } => {}
                }
            }
            Input::FrameResult {
                connection,
                progress,
                ..
            } => {
                facts.ready_work = Some((connection.session, false));
                facts.returns_credit = true;
                if matches!(progress, FrameProgress::Written { .. }) {
                    facts.fast_batch_step = true;
                    facts.zero_effect_step = !self.owner.has_held_answers();
                }
            }
            _ => return self.classify_other_input(slot, facts),
        }
        if reply_room {
            self.set_owner_reply_room();
        }
        Ok(true)
    }

    /// The classification of an input outside the data plane before its
    /// step (`classify_input`), out of line: its admission, the rooms of
    /// the resolutions, lifecycle `Persist`s and answers its step may emit,
    /// the permits it returns, and what the step loop reads of it.
    #[inline(never)]
    fn classify_other_input(
        &mut self,
        slot: &mut Option<Input>,
        facts: &mut StepFacts,
    ) -> Result<bool, Failure> {
        let Some(input) = slot.as_mut() else {
            return Ok(false);
        };
        facts.other = true;
        match input {
            // The open of a connection gone or closing is dropped with its
            // session request: nothing of it reached the owner, and a
            // nested drain must not open a connection whose close is
            // decided.
            Input::OpenSession { connection, .. } => {
                if self.connect_ended(*connection) {
                    let conn = *connection;
                    self.session_requests.remove_unsubmitted_of(conn);
                    self.closes_may_settle();
                    return Ok(false);
                }
            }
            Input::OpenSessionWillAt {
                connection,
                client_id,
                ..
            }
            | Input::OpenSessionAt {
                connection,
                client_id,
                ..
            } => {
                if self.connect_ended(*connection) {
                    let conn = *connection;
                    self.session_requests.remove_unsubmitted_of(conn);
                    self.closes_may_settle();
                    return Ok(false);
                }
                // The takeover is checked again each time the open
                // is taken, a retry after a refusal included: one
                // that is blocked now waits as a pending CONNECT,
                // its barrier sent again once nothing blocks it. One
                // whose principal a reload under way touches, queued
                // before it began, waits with the CONNECTs it holds.
                if self
                    .takeover_blocked_by(client_id.as_slice(), *connection)
                    .is_some()
                    || self.reload_touches(*connection)
                {
                    let open = slot.take().expect("taken above");
                    // It leaves the planned set first: closing its
                    // incumbent may drain the inputs again. The set's end,
                    // if it was its last, is kept for the step loop, which
                    // dispatches it.
                    let ended = self.lifecycle.member_disposed();
                    self.lifecycle.set_ended_again(ended);
                    self.open_blocked_again(open)?;
                    return Ok(false);
                }
                // Its clock was read by the plan that admitted it
                // (`lifecycle_plan`): the owner judges it as the choice did.
            }
            // The core knows a connection from its settings on. Those of a
            // connection gone or closing are nothing, as its open is: applied
            // after its close, they would leave a connection that nothing
            // ends.
            Input::ConnectionSettings { connection, .. } => {
                if self.connect_ended(*connection) {
                    return Ok(false);
                }
            }
            Input::SessionEstablished { connection, .. } => {
                *connection = connection.filter(|g| self.peers.contains_key(g));
            }
            _ => {}
        }
        // An answer of the store holding a reply permit, returned at
        // the input's disposition.
        let answer_effect = if self.answer_permits.is_empty() {
            None
        } else {
            match &*input {
                Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. }
                    if self.answer_permits.iter().any(|(id, _)| id == effect) =>
                {
                    Some(*effect)
                }
                _ => None,
            }
        };
        facts.answer_effect = answer_effect;
        // A deadline or a lifecycle answer may ask for a resolution:
        // the core emits one only with room for its answer.
        if answer_effect.is_some() || matches!(&*input, Input::Deadline { .. }) {
            #[cfg(test)]
            let unbounded = RESOLUTIONS_UNBOUNDED.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let unbounded = false;
            self.owner.set_resolution_room(if unbounded {
                mqttiumd_core::owner::ResolutionRoom::UNBOUNDED
            } else {
                self.reply_pools.resolution_room()
            });
        }
        // And so may it a lifecycle `Persist`, as may the
        // other lifecycle inputs.
        if answer_effect.is_some() || Self::may_persist_lifecycle(input) {
            self.owner
                .set_persist_room(self.persist_room(answer_effect));
            // A deadline may issue a fenced end again, which joins the
            // live lifecycle without a plan: not while the cohort is
            // closed, an eligible operation of the class that does not
            // lead it waiting (ADR 0069).
            let closed = matches!(&*input, Input::Deadline { .. })
                && !self.lifecycle.is_empty()
                && self.lifecycle.cohort_closed(
                    &self.owner,
                    &self.lifecycle_external(),
                    self.session_now().ok(),
                    LIFECYCLE_LIMITS,
                );
            // The members of a planned set go in together: the choice was
            // made with the barrier, before the first of them.
            self.owner
                .set_lifecycle_barrier(if Self::lifecycle_input(input) {
                    LifecycleBarrier::Down
                } else if closed {
                    LifecycleBarrier::Raised
                } else if self.route_packet_holds_lifecycle() {
                    LifecycleBarrier::RouteChanges
                } else {
                    LifecycleBarrier::Down
                });
        }
        // Any of these steps may emit a business `Persist`, a resolution
        // or a Will read. The answer this step disposes of is out of its
        // lane: its room is among the free.
        self.set_owner_reply_room();
        // An answer of the business lane, whose room returns at its
        // disposition (an answer of the control lane in that lane
        // is counted there too).
        facts.reply_input = matches!(&*input, Input::StoreResult { .. } | Input::WillPage { .. });
        // A page of stored work, whose permit returns at its
        // disposition (K = 0), and whether it is empty for want of bytes.
        (facts.page, facts.reader) = match &*input {
            Input::WorkPage {
                effect,
                session,
                items,
                left_out,
                ..
            } if self.shards.is_none() => {
                let again = items.is_empty() && *left_out > 0;
                (Some((*effect, *session, again)), None)
            }
            Input::WorkAvailable { session } if self.shards.is_none() => (None, Some(*session)),
            _ => (None, None),
        };
        let has_timers = !self.timers.is_empty();
        match &*input {
            Input::StoreResult {
                operation, reply, ..
            } => {
                facts.wakes_business = true;
                facts.may_change_timers = has_timers;
                match reply {
                    StoreReply::Outcome(StoreOutcome::Committed(commit)) => match commit {
                        CommitFacts::PublicationAdmitted { .. } => {
                            facts.fast_batch_step = true;
                        }
                        CommitFacts::DeliveryFinished {
                            delivery, target, ..
                        } => {
                            facts.finish = Some((*operation, *delivery));
                            facts.fast_batch_step = true;
                            facts.zero_effect_step = true;
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::DeliveryClaimed { target, .. }
                        | CommitFacts::DeliveryConsumed { target, .. } => {
                            facts.fast_batch_step =
                                matches!(commit, CommitFacts::DeliveryClaimed { .. });
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::DeliveryPubrelReady { target, .. }
                        | CommitFacts::DeliveryExpired { target, .. } => {
                            facts.fast_batch_step =
                                matches!(commit, CommitFacts::DeliveryPubrelReady { .. });
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::InboundReleased { .. } => {
                            facts.fast_batch_step = true;
                        }
                        CommitFacts::RetainedQos0Stored { .. }
                        | CommitFacts::RetainedQos0Short { .. }
                        | CommitFacts::ReplayPageServed { .. } => {}
                        CommitFacts::SubscriptionsChanged { session, .. } => {
                            facts.ready_work = Some((*session, false));
                            if let Some(shards) = self.shards.as_mut()
                                && self.session_ids.contains(session)
                                && let Some(asked) = self.owner.subscribe_in_flight(*operation)
                            {
                                // The committed session, answered or
                                // resolved: its shard is notified once
                                // its SUBACK enters the connection's
                                // output, so retained replays never
                                // overtake it (MQTT-3.8.4-1). An
                                // UNSUBACK consumes no notification.
                                // Without the connection that asked, no
                                // SUBACK goes: the next one, if it is
                                // there, is notified after this step, or
                                // else its attachment reads the store.
                                let connection = self.owner.connection_of(*session);
                                if connection == Some(asked) {
                                    self.pending_suback_notify.insert(*session);
                                } else {
                                    self.pending_suback_notify.remove(session);
                                    facts.resumed = connection.and(Some(*session));
                                }
                                // Its lease is taken back now: the SUBACK
                                // may wait for a place, and a publication
                                // claimed meanwhile would pass the
                                // retained messages the shard has not
                                // read.
                                shards.mark_ineligible(*session);
                            }
                        }
                        CommitFacts::WillPublished { .. } => {
                            facts.will_progress = true;
                        }
                        CommitFacts::SessionLifecycle(_) => {
                            facts.lifecycle_answered = true;
                            facts.may_change_bindings = true;
                            let action = self.owner.lifecycle_action_of(*operation);
                            facts.will_progress =
                                matches!(action, Some(SessionAction::EndWill { .. }));
                            // The Will of its client may have gone with it,
                            // published by nobody; with a revoked user, the
                            // pending Wills of other clients too.
                            let revoked = matches!(
                                action,
                                Some(SessionAction::Close {
                                    reason: SessionEndReason::PolicyRevoked,
                                    ..
                                })
                            );
                            let client = self.owner.lifecycle_client_of(*operation).cloned();
                            self.will_went(client.as_ref().filter(|_| !revoked));
                        }
                    },
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)) => {
                        facts.was_rejected_certain = true;
                        if self.owner.lifecycle_operation_is_live(*operation) {
                            facts.lifecycle_result = Some(*operation);
                            facts.lifecycle_answered = true;
                            // A fenced end is kept by the owner and issued
                            // again: no refusal of the store's own.
                            if !matches!(reason, mqttiumd_contract::outcome::RejectReason::Fenced) {
                                facts.control_refusal = self.control_refusal(*operation);
                            }
                        }
                    }
                    _ => {}
                }
            }
            Input::WorkAvailable { session } | Input::WorkPage { session, .. } => {
                facts.fast_batch_step = true;
                facts.ready_work = Some((*session, false));
            }
            Input::Continue { .. } => {
                facts.returns_credit = self.owner.queued_qos0_leaves();
            }
            Input::MessageClock { .. } | Input::DiscoverWills => {}
            Input::Qos0EmitRefused { connection, .. } => {
                facts.ready_work = Some((connection.session, false));
            }
            Input::LiveRefused { .. } | Input::OutputGone { .. } => {}
            Input::WillPage { items, next, .. } => {
                facts.will_progress = next.is_some();
                // The Wills of a page go to the writer together: one commit
                // may take them.
                facts.fast_batch_step = items.len() > 1;
            }
            Input::MaintainReceipts => {
                facts.may_change_timers = has_timers;
            }
            Input::ReceiptsCollected {
                effect,
                collection,
                reply,
            } => {
                facts.wakes_business = true;
                facts.is_receipt_collected = true;
                facts.may_change_timers = has_timers;
                if let ReceiptCollectionReply::Applied {
                    closure,
                    removed,
                    retained,
                    more,
                } = reply
                    && self.owner.collection_reply_is_live(*effect, *collection)
                {
                    facts.collected = Some((*collection, *closure, *removed, *retained, *more));
                }
            }
            Input::ConnectionClosed { .. }
            | Input::EndSession { .. }
            | Input::EndSessionWill { .. }
            | Input::DetachSession { .. } => {
                facts.returns_credit = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::OpenSessionWillAt { connection, .. }
            | Input::OpenSession { connection, .. }
            | Input::OpenSessionAt { connection, .. } => {
                facts.opening = Some(*connection);
                facts.fast_batch_step = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
                facts.previous_lifecycle = self.owner.lifecycle_op_for_connection(*connection);
            }
            Input::SessionEstablished {
                session,
                connection,
                ..
            } => {
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
                if connection.is_some() {
                    facts.ready_work = Some((*session, true));
                }
            }
            Input::ExpireSession { .. } | Input::RevokeSession { .. } => {
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::Recovery { .. } => {
                facts.may_raise_lifecycle = true;
                facts.is_recovery = true;
                facts.unbounded_work = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::MessagesExpired { .. } => {
                // Bounded by its own batch (the core refuses a larger
                // one), not by a turn: refused for want of work, it would
                // be handed back for ever. So is a recovery.
                facts.unbounded_work = true;
                facts.may_change_timers = has_timers;
            }
            // As a PUBREL (`classify_input`).
            Input::ReplaceExchange { .. } => {
                facts.fast_batch_step = true;
                facts.may_change_timers = has_timers;
                facts.stepped_release = true;
            }
            Input::ConnectionSettings { connection, .. } => {
                facts.settings = Some(*connection);
                facts.may_change_timers = has_timers;
            }
            Input::Deadline { token, .. } => {
                facts.may_raise_lifecycle = true;
                // The packets that wait for a place among the retained
                // commands, or among the exchanges, may go.
                facts.returns_credit = self.owner.retained_kept_until(*token)
                    || self.owner.ended_release_kept_until(*token);
                facts.may_change_timers = has_timers;
            }
            // Classified on the data plane (`classify_input`): never
            // handed here. A kind moved out of the in-line classification
            // must be classified here: reaching this arm is a defect.
            Input::Packet { .. }
            | Input::FrameResult { .. }
            | Input::ObservedPuback { .. }
            | Input::ObservedQos2Ack { .. } => {
                unreachable!("classified in line by classify_input")
            }
        }
        Ok(true)
    }

    /// The code that stops the broker when the definitive refusal of the
    /// lifecycle operation `operation` settles it (`applied_other_first`).
    fn control_refusal(&self, operation: OperationId) -> Option<&'static str> {
        match self.owner.lifecycle_action_of(operation) {
            Some(SessionAction::Detach { .. }) => Some("session_detach_rejected"),
            Some(SessionAction::Expire { .. }) => Some("session_expire_rejected"),
            // The end of a session that is still the one it
            // names: refused, it is neither done nor owed
            // again, and a successor would resume the
            // session its client ended.
            Some(SessionAction::Close { guard, .. }) if self.session_is_current(*guard) => {
                Some("session_close_rejected")
            }
            Some(SessionAction::EndWill { guard, .. }) if self.session_is_current(*guard) => {
                Some("session_will_end_rejected")
            }
            _ => None,
        }
    }

    /// What an applied step of an input outside the data plane does first
    /// (out of line): a definitive refusal that settled the current end,
    /// detach or expiry stops the broker here, before anything below can
    /// dispatch or close a connection and so drain the inputs again (a
    /// successor's open would meet the session the refusal left in place);
    /// then the page, reply and answer permits the input held return.
    #[inline(never)]
    fn applied_other_first(&mut self, facts: &StepFacts) -> Result<(), Failure> {
        if let Some(code) = facts.control_refusal
            && let Some(operation) = facts.lifecycle_result
            && !self.owner.lifecycle_operation_is_live(operation)
        {
            return Err(Failure::plain(code));
        }
        if let Some((effect, session, again)) = facts.page {
            self.read_line.end(session, effect, again);
            self.dispose_page(effect);
        }
        if facts.reply_input && self.reply_room_waits {
            self.reply_room_returned()?;
        }
        if let Some(effect) = facts.answer_effect {
            self.dispose_answer(effect)?;
            #[cfg(test)]
            self.check_reply_permits("disposition");
        }
        Ok(())
    }

    /// The rest of an applied step of an input outside the data plane
    /// before its dispatch (out of line): whether its lifecycle answer
    /// settled the operation, read before a nested step replaces it; the
    /// CONNECTs of the client whose Will it answered; the session request an
    /// open binds; the open that awaited the settings of
    /// its connection; the maintenance, collection and finish its answer
    /// reports.
    #[inline(never)]
    fn applied_other_then(&mut self, facts: &mut StepFacts) -> Result<(), Failure> {
        if let Some(operation) = facts.lifecycle_result {
            facts.lifecycle_settled = !self.owner.lifecycle_operation_is_live(operation);
        }
        if let Some(client) = self.owner.take_freed_client() {
            self.will_went(Some(&client));
        }
        if let Some(connection) = facts.opening {
            self.bind_session_request(connection, facts.previous_lifecycle);
        }
        if let Some(connection) = facts.settings
            && (self.peers.get(&connection)).is_some_and(|peer| peer.io.is_leaving())
        {
            self.owner.connection_leaves(connection);
        }
        // If the core had no place for the connection, it is closed instead.
        if let Some(connection) = facts.settings
            && (self.will_connects.get(&connection)).is_some_and(|waiting| waiting.answered)
            && self.owner.knows_connection(connection)
            && let Some(waiting) = self.will_connects.remove(&connection)
        {
            self.begin_session_open(connection, waiting.connect)?;
        }
        if facts.wakes_business && self.owner.collection_ready() {
            self.maintenance_needed = true;
        }
        if let Some(collected) = facts.collected.take() {
            self.receipt_collection_applied(collected)?;
        }
        if let Some((id, delivery)) = facts.finish {
            self.counted()
                .emit_with("core_finish_observed", || {
                    json!({
                        "operation": operation(id),
                        "details": {"delivery": delivery_text(delivery)},
                    })
                })
                .map_err(event_failure)?;
        }
        Ok(())
    }

    /// What an applied step of an input outside the data plane does after
    /// its dispatch (out of line): its lifecycle answer applied, the opens
    /// parked aside for the lifecycle taken back, the Wills moved on.
    #[inline(never)]
    fn other_input_settled(&mut self, facts: &StepFacts, absorbed: bool) -> Result<(), Failure> {
        if let Some(operation) = facts.lifecycle_result {
            self.lifecycle_result_applied(operation, facts.lifecycle_settled);
        }
        // Only a transition the owner applied moves the Wills on.
        if facts.will_progress && !absorbed {
            // A committed Will's step names the sessions it stored a
            // delivery for (`last_inline_ready_target`), woken below.
            self.continue_will_discovery()?;
        }
        if let Some(session) = facts.resumed {
            self.notify_work(session)?;
        }
        Ok(())
    }
    /// The notifications an inline dispatch left: attached connections,
    /// SUBACKs and targets that notify their work (cold: no shards for the
    /// first two).
    #[cold]
    #[inline(never)]
    fn inline_shard_ready(&mut self) -> Result<(), Failure> {
        // All three are taken out of the sink's vectors first: a close in
        // `attach_ready_shards` may drain the inputs again, and an inline
        // step nested there must find the vectors empty.
        let mut ready = std::mem::take(&mut self.sink_attach_ready);
        let mut suback = std::mem::take(&mut self.sink_suback_ready);
        let mut targets = std::mem::take(&mut self.sink_work_targets);
        if !ready.is_empty() {
            let res = self.attach_ready_shards(&ready);
            ready.clear();
            if self.sink_attach_ready.is_empty() {
                self.sink_attach_ready = ready;
            }
            res?;
        }
        if !suback.is_empty() {
            let mut res = Ok(());
            for session in suback.drain(..) {
                if self.pending_suback_notify.remove(&session)
                    && let Err(e) = self.notify_work(session)
                {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_suback_ready.is_empty() {
                self.sink_suback_ready = suback;
            }
            res?;
        }
        if !targets.is_empty() {
            let mut res = Ok(());
            for target in targets.drain(..) {
                if let Err(e) = self.notify_work(target) {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_work_targets.is_empty() {
                self.sink_work_targets = targets;
            }
            res?;
        }
        Ok(())
    }

    /// The closes an inline dispatch left, taken out of the sink's vector
    /// and applied after its session change, then the timers they may end
    /// (cold).
    #[cold]
    #[inline(never)]
    fn inline_closes(
        &mut self,
        mut close: Vec<(ConnectionGeneration, &'static str)>,
        mut ended: Vec<ConnectionGeneration>,
    ) -> Result<(), Failure> {
        {
            let mut res = Ok(());
            for (generation, code) in close.drain(..) {
                if code == "outgoing_queue_full"
                    && self.peers.get(&generation).is_some_and(|peer| {
                        peer.io.is_tls()
                            && peer.io.terminal_reason().is_some()
                            && peer.closing().is_none()
                    })
                {
                    continue;
                }
                let closed = if code == "outgoing_queue_full" && ended.contains(&generation) {
                    self.close_at_transport_end(generation, code)
                } else if code == "session_taken_over" {
                    self.takeover_close(generation)
                } else if broker_own_close(code) {
                    self.close_decided(generation, code)
                } else {
                    self.close(generation, code)
                };
                if let Err(e) = closed {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_close.is_empty() {
                self.sink_close = close;
            }
            if self.sink_output_ended.is_empty() {
                ended.clear();
                self.sink_output_ended = ended;
            }
            res?;
        }
        if !self.timers.is_empty() {
            self.drop_ended_timers();
        }
        Ok(())
    }

    /// A PUBACK the owner ignored, journalled (cold).
    #[cold]
    #[inline(never)]
    fn journal_puback_ignored(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        reason: u8,
        target: Option<PubackTarget>,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.counted()
            .emit(
                "puback_ignored",
                puback_fields(connection, packet_id, reason, target, None, code),
            )
            .map_err(event_failure)
    }

    /// An applied receipt collection: more maintenance when it asks for
    /// it, then its journal line (cold).
    #[cold]
    #[inline(never)]
    fn receipt_collection_applied(
        &mut self,
        (collection, closure, removed, retained, more): (
            ReceiptCollection,
            ReceiptClosure,
            u16,
            u64,
            bool,
        ),
    ) -> Result<(), Failure> {
        if more || self.owner.collection_due() {
            self.maintenance_needed = true;
        }
        self.events
            .emit_with("receipt_collection_applied", || {
                let mut details = crate::writer::collection_details(collection);
                crate::writer::returned_closure_details(&mut details, closure);
                details["removed"] = json!(removed);
                details["retained"] = json!(retained.to_string());
                details["more"] = json!(more);
                json!({"command_kind":"ReceiptCollection","details":details})
            })
            .map_err(event_failure)
    }

    /// A fault of the core, journalled; the run stops (cold).
    #[cold]
    #[inline(never)]
    fn core_fault(&self, fault: mqttiumd_contract::step::CoreFault) -> Failure {
        if let Err(error) = self.events.emit(
            "core_fault",
            json!({"details":{"code":format!("{fault:?}")}}),
        ) {
            return event_failure(error);
        }
        Failure::plain("core_fault")
    }

    /// The will the owner defers changed (cold).
    #[cold]
    #[inline(never)]
    fn will_deferred_changed(
        &mut self,
        deferred: Option<(OperationId, mqttiumd_core::owner::WillDeferredReason)>,
    ) -> Result<(), Failure> {
        if let Some((id, reason)) = deferred {
            let code = match reason {
                mqttiumd_core::owner::WillDeferredReason::Fanout => "fanout_capacity",
                mqttiumd_core::owner::WillDeferredReason::ReceiptCapacity => "receipt_capacity",
                mqttiumd_core::owner::WillDeferredReason::StoreRefusal => "store_refusal",
            };
            self.events
                .emit(
                    "will_deferred",
                    json!({
                        "operation": operation(id),
                        "details": {"code": code, "durable_intention_preserved": true},
                    }),
                )
                .map_err(event_failure)?;
        }
        self.last_will_deferred = deferred;
        Ok(())
    }

    /// The delegated batches a step of a sharded owner left: sent to the
    /// shards, then their held claims and barriers (cold: no shards).
    #[cold]
    #[inline(never)]
    fn shard_post_step(&mut self, was_rejected_certain: bool) {
        let committed = self.owner.take_last_delegated_committed();
        #[cfg(feature = "model-trace")]
        if let Some(shards) = self.shards.as_mut() {
            shards.trace_lease_reply(committed.as_ref());
        }
        if let Some(batch) = committed {
            let mut targets_to_check: Vec<SessionId> =
                batch.claims.iter().map(|c| c.target).collect();
            targets_to_check.sort_unstable();
            targets_to_check.dedup();
            if let Some(shards) = self.shards.as_mut() {
                let owner = &self.owner;
                shards.send_inline_committed(batch, |session| {
                    owner.delegated_inline_unknown(session)
                });
                // The held claims, then the barrier: the shard
                // reads the session after every claim owed.
                for session in targets_to_check {
                    shards.release_held_claims(session, owner.delegated_inline_unknown(session));
                    if owner.pending_delegated_inline_count(session) == 0 {
                        shards.flush_dirty_barrier_if_pending(session);
                    }
                }
            }
        }
        if let Some(batch) = self.owner.take_last_delegated_rejected() {
            let mut targets_to_check: Vec<SessionId> =
                batch.claims.iter().map(|c| c.target).collect();
            targets_to_check.sort_unstable();
            targets_to_check.dedup();
            if let Some(shards) = self.shards.as_mut() {
                let owner = &self.owner;
                for session in targets_to_check {
                    shards.release_held_claims(session, owner.delegated_inline_unknown(session));
                    if owner.pending_delegated_inline_count(session) == 0 {
                        shards.flush_dirty_barrier_if_pending(session);
                    }
                }
            }
        }
        if was_rejected_certain && let Some(shards) = self.shards.as_mut() {
            let owner = &self.owner;
            shards.flush_idle_dirty_barriers(|s| owner.pending_delegated_inline_count(s));
        }
        if let Some(batch) = self.owner.take_last_delegated_qos0()
            && let Some(shards) = self.shards.as_mut()
        {
            shards.send_qos0(batch);
        }
    }

    /// The stored targets of a commit: their shards read them after the
    /// lease's last mark (cold: no shards).
    #[cold]
    #[inline(never)]
    fn queue_shard_ready_work(&mut self, first: Option<SessionId>, extra: &[SessionId]) {
        let Some(first) = first else { return };
        if extra.is_empty() {
            self.queue_work(first);
            return;
        }
        let targets = || std::iter::once(first).chain(extra.iter().copied());
        if let Some(shards) = self.shards.as_mut() {
            let owner = &self.owner;
            shards.notify_stored(
                targets().map(|target| (target, owner.pending_delegated_inline_count(target))),
            );
        }
        for target in targets() {
            self.ask_replay(target);
        }
    }

    /// The pending request of an opening connection learns the lifecycle
    /// operation its input started (cold).
    #[cold]
    #[inline(never)]
    fn bind_session_request(
        &mut self,
        connection: ConnectionGeneration,
        previous_lifecycle: Option<OperationId>,
    ) {
        if let Some(operation) = self.owner.lifecycle_op_for_connection(connection)
            && previous_lifecycle != Some(operation)
        {
            self.session_requests.submitted(connection, operation);
        }
    }

    /// The result of a lifecycle operation was applied (cold). `settled`:
    /// the step that applied it left the operation no longer live, as read
    /// right after that step.
    #[cold]
    #[inline(never)]
    fn lifecycle_result_applied(&mut self, operation: OperationId, settled: bool) {
        if settled {
            if let Some(generation) = self.session_requests.remove_submitted(operation) {
                self.resolve_sealed_open(generation);
            }
            #[cfg(test)]
            {
                self.session_requests.check_consistent();
                for (generation, closing) in &self.closing_generations {
                    assert!(
                        !closing.opening || self.session_requests.of(*generation).is_some(),
                        "the sealed {generation:?} waits for an open already resolved"
                    );
                }
            }
        }
    }

    /// A step that moved the wills on asks for the next page (cold). With
    /// no room in the control lane the read stays owed, and
    /// `discover_work_at` asks for it.
    #[cold]
    #[inline(never)]
    fn continue_will_discovery(&mut self) -> Result<(), Failure> {
        if self.will_discovery_startable() && self.control_room() != 0 && !self.will_read_asked() {
            self.queue(Input::DiscoverWills)?;
        }
        Ok(())
    }

    /// An input the core handed back for want of capacity waits where it
    /// can be taken up again (cold: the pairs and bursts loads never wait).
    #[cold]
    #[inline(never)]
    fn requeue_needing_capacity(
        &mut self,
        input: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
        business: Option<ConnectionGeneration>,
        from_retry: bool,
    ) -> Result<(), Failure> {
        // A packet of a sealed generation is discarded, never deferred: no
        // peer and no timer would wake it (I1). A fresh publication
        // suppresses a later PUBREL of its identifier. A refused
        // acknowledgement goes back to its lane, still undisposed.
        if !self.closing_generations.is_empty()
            && let Some(generation) = input_connection(&input)
            && let Some(closing) = self.closing_generations.get(&generation)
        {
            if let Input::Packet {
                packet,
                ingress_order,
                ..
            } = &input
            {
                if let InboundPacket::Publish {
                    packet_id: Some(id),
                    ..
                } = packet
                    && self.fresh_publication(closing.session, *id)
                {
                    self.closing_generations
                        .get_mut(&generation)
                        .expect("sealed")
                        .suppress(*id, *ingress_order);
                }
                if from_retry {
                    self.deferred_retries = self.deferred_inputs.len();
                }
                self.closes_may_settle();
                return Ok(());
            }
            let closing = self
                .closing_generations
                .get_mut(&generation)
                .expect("sealed");
            // Taken and refused in one step: no settlement was read between.
            debug_assert!(!closing.settled.get(), "settled with an input refused");
            closing.undisposed_inputs += 1;
        }
        match input {
            Input::MessagesExpired { deliveries }
                if std::mem::take(&mut self.reload.expired_taken) =>
            {
                self.reload_expired_refused(deliveries);
            }
            expiry @ Input::MessagesExpired { .. } => {
                self.message_expiry_input = Some(expiry);
                self.message_expiry_refused = true;
                self.scalars_moved();
            }
            packet @ Input::Packet { .. }
                if matches!(
                    need.resource,
                    Resource::ResultSlots | Resource::ReceiptSlots
                ) && need.wake == WakeCondition::ResultDelivered =>
            {
                if need.resource == Resource::ReceiptSlots {
                    let was_blocked = self.receipt_pressure_blocked;
                    self.receipt_pressure_blocked = true;
                    self.maintenance_needed = true;
                    if !was_blocked && !from_retry {
                        let (span, holes) = self
                            .owner
                            .receipt_status()
                            .map(|(_, s, h)| (s, h))
                            .unwrap_or((0, 0));
                        self.events
                            .emit(
                                "receipt_window_pressure",
                                json!({
                                    "details": {
                                        "resource": "ReceiptSlots",
                                        "code": "receipt_window_business_full",
                                        "span": span,
                                        "unconsumed_holes": holes,
                                    },
                                }),
                            )
                            .map_err(event_failure)?;
                    }
                }
                self.defer(packet, need, from_retry)
            }
            // The effect box is emptied by the dispatch that
            // follows this pass. The packet waits for it in
            // order, behind nothing of its own connection.
            //
            // A deferred packet keeps its place in the lane, and
            // the lane admits a business packet only above its
            // control reserve: the packets that wait can never
            // take the places of those that release what the
            // box waits for. No count of them closes a
            // connection (record 0046).
            packet @ Input::Packet { .. }
                if need.resource == Resource::EffectSlots
                    && need.wake == WakeCondition::EffectAccepted =>
            {
                self.effects_awaited = true;
                self.defer(packet, need, from_retry)
            }
            // A credit that an admission or an exchange in
            // flight holds: the result of the store that ends
            // it returns the credit and takes the deferred
            // packets up again. The wait is bounded per
            // connection (`CAPACITY_WAIT`). Only a business
            // packet waits: nothing of its connection passes
            // it, so no order changes.
            packet @ Input::Packet { .. }
                if matches!(
                    need.wake,
                    WakeCondition::ResourceReleased | WakeCondition::WidePlaceFree
                ) && business.is_some() =>
            {
                if let Some(key) = business
                    && let Some(peer) = self.peers.get_mut(&key)
                {
                    let cold = peer.cold_mut();
                    if cold.capacity_wait.is_none() {
                        cold.capacity_wait = Some(crate::mono::now());
                        self.capacity_waiters += 1;
                    }
                    self.peer_deadlines
                        .arm(key, peer, self.started, self.progress_at);
                    self.pending_peers.insert(key);
                }
                // An exchange that its client has forgotten has the identifier
                // of the packet: no PUBREL ends it. It ends at the next step,
                // and the packet waits for that like for any other.
                if need.resource == Resource::ExchangeSlots
                    && let Some(end) = self.owner.replaced_by(&packet)
                {
                    self.inputs.push_front(end);
                }
                if need.wake == WakeCondition::WidePlaceFree
                    && let Some(key) = business
                {
                    self.step_aside(key, Some(packet));
                    if from_retry {
                        self.wide_turn_ends(key);
                    }
                } else {
                    self.defer(packet, need, from_retry)
                }
            }
            Input::Packet { connection, .. } => {
                // No transition applied and no effect was submitted for this packet.
                // Close its transport rather than reorder its positive acknowledgements.
                self.events
                    .emit(
                        "input_capacity_refused",
                        json!({
                            "connection": connection.get().to_string(),
                            "details": {
                                "accepted_command_rejected": false,
                                "resource": format!("{:?}",need.resource),
                                "wake": format!("{:?}",need.wake),
                            },
                        }),
                    )
                    .map_err(event_failure)?;
                self.close(connection, "input_capacity")?;
            }
            other if Self::terminal_input(&other) => {
                if let Some(id) = Self::terminal_effect(&other) {
                    *self.terminal_effects.get_or_insert_default(id) += 1;
                }
                self.terminal_inputs.refuse_back(other);
            }
            // A member of a planned lifecycle set: it goes back to its key
            // with the members behind it, and no plan is made until an
            // answer of the store or a dispatch (ADR 0069).
            other if Self::lifecycle_input(&other) => self.lifecycle_member_refused(other, need)?,
            other if Self::closing_input(&other) => self.closing_inputs.refuse_back(other),
            // It keeps its place in the line.
            read @ Input::DiscoverWills if from_retry => {
                self.effects_awaited |= need.resource == Resource::EffectSlots;
                self.defer(read, need, true);
            }
            // A session end that was fenced goes again at this deadline. It waits
            // at the head: it has its turn before any further change of the
            // routes, and before more operations that change them.
            again @ Input::Deadline { token, .. }
                if need.wake == WakeCondition::ResultDelivered
                    && self.owner.end_kept_until(token) =>
            {
                self.defer(again, need, true);
            }
            other if self.maintenance_input(&other) => {
                self.control_inputs.refuse_back(other);
            }
            // Whatever it waits for: the lifecycle operations that keep
            // coming would take it first.
            page @ Input::WillPage { .. } => {
                self.effects_awaited |= need.resource == Resource::EffectSlots;
                self.defer_will_page(page);
            }
            // The acknowledgement waits at the head of its lane, and those
            // behind it wait for it: PUBRECs keep their reception order.
            other @ (Input::ObservedPuback { .. } | Input::ObservedQos2Ack { .. }) => {
                let park = self.park(need);
                self.ack_inputs.park_front(other, park);
            }
            // A result of the store keeps its place: the results queued
            // behind it are applied after it, as their commands were
            // submitted. Applied later, a publication's claim and its
            // acknowledgement would overtake those of an earlier one.
            result @ Input::StoreResult { .. } => {
                // Its own release takes it up (`park_released`): it grants
                // no retry to the deferred packets.
                let park = self.park(need);
                self.inputs.park_front(result, park);
            }
            // A fenced retained PUBLISH goes again at this deadline, and
            // waits where a PUBLISH waits for the same thing. At the head: it
            // has its turn before any further change of the routes.
            reissue @ Input::Deadline { token, .. }
                if need.wake == WakeCondition::ResultDelivered
                    && self.owner.retained_kept_until(token) =>
            {
                self.defer(reissue, need, true);
            }
            // No order among these: the input waits aside for its release.
            other => {
                if let Input::WorkAvailable { session } = &other {
                    self.queued_work_sessions.insert(*session);
                }
                let park = self.park(need);
                self.inputs.park_aside(other, park);
            }
        }
        Ok(())
    }
    /// Queues the receipt maintenance owed once it is due
    /// (`maintenance_due`): at once if it is urgent, as when it would start
    /// a collection, else one tick after the last one.
    fn schedule_maintenance(&mut self) {
        let now = self.clock_now();
        if self.maintenance_due(now).is_some_and(|due| due <= now) {
            self.control_inputs.push_back(Input::MaintainReceipts);
            self.maintenance_needed = false;
            self.last_maintenance_flush = now;
        }
    }
    fn due_deadlines(&mut self) -> Result<(), Failure> {
        self.due_deadlines_at(crate::mono::now())
    }
    fn due_deadlines_at(&mut self, now: Instant) -> Result<(), Failure> {
        if self.timers.is_empty() {
            return Ok(());
        }
        let due: Vec<_> = self
            .timers
            .iter()
            .take_while(|(_, due)| *due <= now)
            .collect();
        for (token, at) in due {
            let input = Input::Deadline {
                token,
                now: LogicalTime::new(
                    crate::mono::since(self.started)
                        .as_millis()
                        .try_into()
                        .map_err(|_| Failure::plain("clock_exhausted"))?,
                ),
            };
            let room = if self.maintenance_input(&input) {
                self.control_room() != 0
            } else {
                self.ordinary_deadline_count() < DEADLINE_INPUTS
            };
            if !room {
                continue;
            } // The exact token remains among the bounded timers.
            self.queue(input)?;
            self.timers.remove(token, at);
        }
        Ok(())
    }
    /// The timers whose deadline ended go (`Timers::drop_ended`).
    fn drop_ended_timers(&mut self) {
        self.timers_dirty = false;
        let owner = &self.owner;
        self.timers
            .drop_ended(self.limits.timers, |token| owner.deadline_is_live(token));
    }
    /// Brings the cached bindings, the connection of every cached session
    /// the owner has attached, up to now: only those of the sessions bound,
    /// unbound, opened or ended since the last call are read again.
    fn refresh_bindings(&mut self) {
        self.owner.take_rebound(&mut self.scratch_rebound);
        self.rebound.extend(
            self.scratch_rebound
                .drain(..)
                .map(|connection| connection.session),
        );
        for session in self.rebound.drain(..) {
            note_end_visited(1);
            match self.owner.connection_of(session) {
                Some(generation) if self.session_ids.contains(&session) => {
                    self.cached_bindings.insert(session, generation);
                }
                _ => {
                    self.cached_bindings.remove(&session);
                }
            }
        }
        #[cfg(test)]
        self.check_bindings();
    }

    /// The cached bindings are those read from the owner for every session
    /// (tests, at each refresh).
    #[cfg(test)]
    fn check_bindings(&self) {
        let mut attached = 0;
        for (session, generation) in self.owner.connections() {
            let cached = self.session_ids.contains(&session);
            attached += usize::from(cached);
            assert_eq!(
                self.cached_bindings.get(&session),
                cached.then_some(&generation),
                "the binding cached for session {}",
                session.get()
            );
        }
        assert_eq!(
            self.cached_bindings.len(),
            attached,
            "a binding is cached for a session the owner has not attached"
        );
    }

    fn dispatch(&mut self) -> Result<(), Failure> {
        let _ = self.dispatch_returning_accepted()?;
        Ok(())
    }

    /// A run that drives one-shot controls or barriers addresses one command
    /// at a time, as the writer forms no group then (record 0069): it
    /// dispatches after every step. A `test-hooks` build without such hooks
    /// batches like the product; the product never single-steps.
    fn single_step_hooks(&self) -> bool {
        #[cfg(feature = "test-hooks")]
        {
            self.hooks.directory.is_some() || !self.hooks.pause.is_empty()
        }
        #[cfg(not(feature = "test-hooks"))]
        {
            false
        }
    }

    fn dispatch_returning_accepted(&mut self) -> Result<usize, Failure> {
        #[cfg(test)]
        self.check_reservations("dispatch");
        #[cfg(test)]
        if self.hold_effects {
            return Ok(0);
        }
        #[cfg(test)]
        if !self.owner.outbox_is_empty()
            && let Some(trace) = self.selection_trace.as_mut()
        {
            trace.push(format!("dispatch {} effects", self.owner.outbox().len()));
        }
        #[cfg(not(feature = "test-hooks"))]
        if self.owner.outbox_is_empty() && self.retained_output.is_empty() {
            return Ok(0);
        }
        if self.timers.crowded(self.limits.timers, self.timers_dirty) {
            self.drop_ended_timers();
        }
        if self.bindings_dirty {
            self.refresh_bindings();
            self.bindings_dirty = false;
        }
        self.owner
            .copy_lifecycle_ops(&mut self.scratch_lifecycle_ops);
        for pending in self.owner.outbox().pending() {
            if let Effect::ResolveAndFence { operation } = pending.effect()
                && (self.scratch_lifecycle_ops.contains(operation)
                    || self.owner.is_finished_operation(*operation))
            {
                self.outbox_lifecycle_resolves.insert(pending.id());
            }
        }
        let shards_active = self.shards.is_some();
        let mut sink = Sink {
            writer: &mut self.writer,
            limits: &self.limits,
            peers: &mut self.peers,
            events: self.events.counted(&self.local_tallies),
            inflight: &mut self.inflight,
            lifecycle_inflight: &mut self.lifecycle_inflight,
            reply_pools: &self.reply_pools,
            lifecycle_ops: &self.scratch_lifecycle_ops,
            outbox_lifecycle_resolves: &mut self.outbox_lifecycle_resolves,
            will_reads: &mut self.will_reads,
            work_reads: &mut self.work_reads,
            writer_pending: &mut self.writer_pending,
            #[cfg(feature = "model-trace")]
            sessions: &self.sessions,
            bindings: &self.cached_bindings,
            #[cfg(feature = "test-hooks")]
            work_cache: &self.work_cache,
            #[cfg(feature = "test-hooks")]
            hooks: &self.hooks,
            #[cfg(feature = "test-hooks")]
            emission_barriers: &mut self.emission_barriers,
            #[cfg(feature = "test-hooks")]
            releasing_qos0: false,
            timers: &mut self.timers,
            inputs: &mut self.inputs,
            queued_work_sessions: &mut self.queued_work_sessions,
            pending_work: &mut self.pending_work,
            terminal_inputs: &mut self.terminal_inputs,
            terminal_effects: &mut self.terminal_effects,
            ordinary_reserved: self.deferred_inputs.len()
                + self.wide.len()
                + self.will_connects.len()
                + self.ack_inputs.len(),
            frames: &mut self.frames,
            live: &self.ready_peers.live,
            shards_active,
            shard_attach_ready: &mut self.sink_attach_ready,
            shard_suback_ready: &mut self.sink_suback_ready,
            close: &mut self.sink_close,
            output_ended: &mut self.sink_output_ended,
            mark_pending_peers: &mut self.sink_mark_pending,
            pending_work_targets: &mut self.sink_work_targets,
            wake_control: false,
            session_change: None,
            error: None,
            #[cfg(debug_assertions)]
            budget: self
                .pass_now
                .map(|now| (now, self.started, self.limits.settings.bounds.connect)),
        };
        #[cfg(feature = "test-hooks")]
        sink.release_qos0();
        let retried = self.retained_output.retry(&mut sink);
        let report = self
            .owner
            .dispatch(&mut self.retained_output.sink(&mut sink));
        let changed = sink.session_change.take();
        let error = sink.error.take();
        let wake_control = sink.wake_control;
        drop(sink);
        // What this dispatch left for the steps below is taken out of the
        // sink's vectors first: a close or a closing flush below may drain
        // the inputs again, and a dispatch nested there starts from empty
        // vectors and handles its own.
        let mut close = std::mem::take(&mut self.sink_close);
        // The ended outputs go with their close list.
        let mut ended = std::mem::take(&mut self.sink_output_ended);
        // Published before anything below can close a connection and
        // drain the inputs again: an input refused there sees it.
        if report.accepted + retried != 0 {
            self.releases.effect("dispatch")?;
            // A lifecycle member refused for room in the box may go now.
            self.lifecycle.clear_latch();
        }
        if wake_control {
            self.writer.wake_control();
        }
        // The session change this dispatch took out of the box is applied
        // before anything below can close a connection and drain the inputs
        // again: a later operation's change applied there would make it
        // stale, and the CONNACK it precedes (still in the box, which the
        // sink stops at a change) would be sent before its session is
        // installed.
        let had_close_or_change = changed.is_some() || !close.is_empty();
        if error.is_none()
            && let Some(changed) = changed
        {
            self.session_changed(changed)?;
        }
        let mut attach = std::mem::take(&mut self.sink_attach_ready);
        let mut suback = std::mem::take(&mut self.sink_suback_ready);
        let mut targets = std::mem::take(&mut self.sink_work_targets);
        if !self.sink_mark_pending.is_empty() {
            self.sink_marked_pending()?;
        }
        if !attach.is_empty() {
            let res = self.attach_ready_shards(&attach);
            attach.clear();
            if self.sink_attach_ready.is_empty() {
                self.sink_attach_ready = attach;
            }
            res?;
        }
        if !suback.is_empty() {
            let mut res = Ok(());
            for session in suback.drain(..) {
                if self.pending_suback_notify.remove(&session)
                    && let Err(e) = self.notify_work(session)
                {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_suback_ready.is_empty() {
                self.sink_suback_ready = suback;
            }
            res?;
        }
        if !targets.is_empty() {
            let mut res = Ok(());
            for target in targets.drain(..) {
                if let Err(e) = self.notify_work(target) {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_work_targets.is_empty() {
                self.sink_work_targets = targets;
            }
            res?;
        }
        if report.accepted + retried != 0 {
            self.progress = self.progress.wrapping_add(1);
            if std::mem::take(&mut self.effects_awaited) {
                // The packets that found the box full are tried again, the
                // oldest first.
                self.retry_deferred();
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        if !close.is_empty() {
            let mut res = Ok(());
            for (generation, code) in close.drain(..) {
                // A terminated TLS sender can reject a queued PINGRESP before
                // the reactor reaches the normal DISCONNECT already in its reader
                // lane. The ordered input terminal decides that transport loss.
                if code == "outgoing_queue_full"
                    && self.peers.get(&generation).is_some_and(|peer| {
                        peer.io.is_tls()
                            && peer.io.terminal_reason().is_some()
                            && peer.closing().is_none()
                    })
                {
                    continue;
                }
                let closed = if code == "outgoing_queue_full" && ended.contains(&generation) {
                    self.close_at_transport_end(generation, code)
                } else if code == "session_taken_over" {
                    self.takeover_close(generation)
                } else if broker_own_close(code) {
                    self.close_decided(generation, code)
                } else {
                    self.close(generation, code)
                };
                if let Err(e) = closed {
                    res = Err(e);
                    break;
                }
            }
            if self.sink_close.is_empty() {
                self.sink_close = close;
            }
            if self.sink_output_ended.is_empty() {
                ended.clear();
                self.sink_output_ended = ended;
            }
            res?;
        }
        if had_close_or_change && !self.timers.is_empty() {
            self.drop_ended_timers();
        }
        self.session_cardinality_dirty = true;
        self.emit_session_cardinality()?;
        #[cfg(test)]
        self.check_page_permits("dispatch");
        Ok(report.accepted + retried)
    }
    fn apply_control_response(&mut self, response: ControlResponse) -> Result<(), Failure> {
        match response {
            ControlResponse::WillBarrier { connection, result } => {
                let pending = result?;
                // A closing connection's waiter went at its first terminal
                // decision (`abandon_pending_connect`): its answer finds
                // nothing to advance.
                #[cfg(feature = "mutants")]
                let deviated = crate::mutant::refused_input_read_selected();
                #[cfg(not(feature = "mutants"))]
                let deviated = false;
                debug_assert!(
                    deviated
                        || !self.peer_closing(connection)
                        || !self.will_connects.contains_key(&connection),
                    "a closing connection's Will waiter is still indexed"
                );
                // The incumbent is resolved again, by Client Identifier: the
                // answer may come after the barrier was sent while none
                // was there.
                let blocked = self.will_connects.get(&connection).is_some_and(|waiting| {
                    self.takeover_blocked_by(waiting.connect.client_id.as_slice(), connection)
                        .is_some()
                });
                // The store has the Will no more, and the owner may not know
                // it yet: what the client says next would pass its Will.
                let pending = pending
                    || (self.will_connects.get(&connection)).is_some_and(|waiting| {
                        self.owner.holds_will_of(&waiting.connect.client_id)
                    });
                // The open goes ahead of the settings if these still wait in
                // the ordinary lane: it comes behind them instead
                // (`applied_other_then`).
                let known = self.owner.knows_connection(connection);
                if let Some(waiting) = self.will_connects.get_mut(&connection) {
                    if !waiting.awaiting || waiting.answered {
                        return Err(Failure::plain("will_barrier_correlation"));
                    }
                    if !(pending || blocked || known) {
                        waiting.answered = true;
                        return Ok(());
                    }
                    waiting.awaiting = false;
                    if pending || blocked {
                        if !waiting.reported_pending {
                            self.events
                                .emit_with("will_connect_deferred", || {
                                    json!({
                                        "connection":connection.get().to_string(),
                                        "details":{"authority":"durable_will_barrier"}
                                    })
                                })
                                .map_err(event_failure)?;
                            waiting.reported_pending = true;
                        }
                        // Behind its Will, it asks again when that goes, at
                        // once if it went while the store answered
                        // (`will_went`); behind a connection, when that
                        // blocks it no longer.
                        if !pending {
                            waiting.retry_at = Some(self.pass_now.unwrap_or_else(crate::mono::now));
                        }
                    } else {
                        let waiting = self
                            .will_connects
                            .remove(&connection)
                            .expect("checked pending connect");
                        self.begin_session_open(connection, waiting.connect)?;
                    }
                }
            }
            ControlResponse::Collected {
                effect,
                collection,
                result,
                permit,
            } => {
                let reply = result?;
                if self.owner.collection_reply_is_live(effect, collection) {
                    // Its room is its permit: queued whatever the lane
                    // holds, and selected in the round.
                    self.retain_answer(
                        Input::ReceiptsCollected {
                            effect,
                            collection,
                            reply,
                        },
                        permit,
                    )?;
                } else {
                    // Discarded: its permit returns here.
                    drop(permit);
                    self.events
                        .emit(
                            "receipt_collection_result_ignored",
                            json!({
                                "command_kind": "ReceiptCollection",
                                "details": crate::writer::collection_details(collection),
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
            ControlResponse::Lifecycle {
                effect,
                operation,
                reply,
                permit,
            } => {
                #[cfg(test)]
                let reply = undecided_lifecycle_as_refused(reply);
                // Admission credit only: the owner, not the runtime, decides
                // whether an answer is current, late, a repetition or a
                // contradiction, so every answer reaches it. Each response
                // adds at most one input, in the room its permit holds.
                if let Some(credited) = self.lifecycle_inflight.get(&effect).copied() {
                    if credited != operation {
                        return Err(Failure::plain("lifecycle_result_correlation"));
                    }
                    self.lifecycle_inflight.remove(&effect);
                }
                if !matches!(reply, StoreReply::Outcome(StoreOutcome::PendingOrUnknown)) {
                    // A terminal outcome settles the operation: the credit of
                    // its `Persist` returns even if that answer is lost. The
                    // writer serves the lane in order, so the `Persist` ran
                    // before the resolution that answers here.
                    self.lifecycle_inflight
                        .retain(|_, credited| *credited != operation);
                }
                self.retain_answer(
                    Input::StoreResult {
                        effect,
                        operation,
                        reply,
                    },
                    permit,
                )?;
            }
            ControlResponse::MessageExpiryUnknown { now, after } => {
                if self.message_expiry_request != Some((now, after)) {
                    return self.ignore_message_expiry_result(now, after, "stale_unknown");
                }
                // The page may have committed: sent again, it finds
                // nothing, and under a queue bound the copies it removed
                // would stay counted. The run stops; the next start's
                // recovery counts what is queued.
                if self.owner.queue_bounded() {
                    return Err(Failure::plain("message_expiry_result_unknown"));
                }
                self.message_expiry_retry = true;
                self.message_scan_left = true;
                self.scalars_moved();
            }
            ControlResponse::MessageExpiryDeferred { now, after } => {
                if self.message_expiry_request != Some((now, after)) {
                    return self.ignore_message_expiry_result(now, after, "stale_deferred");
                }
                // Nothing was written: the same page is sent again after a
                // pause, as often as the store defers it.
                self.message_expiry_retry = true;
                let judged = self.clock_now();
                self.message_expiry_deferred
                    .defer(judged, judged + MAINTENANCE_DEFERRED);
                self.scalars_moved();
            }
            ControlResponse::ClockCheckpointDeferred { expected, reading } => {
                if self.clock_checkpoint.map(|(r, _)| r) != Some(reading)
                    || expected != self.clock_anchor
                {
                    return Err(Failure::plain("clock_checkpoint_correlation"));
                }
                // Nothing was written: submitted again after a pause.
                self.clock_checkpoint = None;
                let judged = self.clock_now();
                self.clock_checkpoint_deferred
                    .defer(judged, judged + MAINTENANCE_DEFERRED);
                self.scalars_moved();
            }
            ControlResponse::MessageExpiry { now, after, result } => {
                if self.message_expiry_request != Some((now, after))
                    || self.message_expiry_input.is_some()
                {
                    return self.ignore_message_expiry_result(now, after, "stale_known");
                }
                let sweep = result?;
                // The worker's cloneable reply may share its immutable result with
                // a duplicate. Copy only its bounded absolute removal knowledge.
                if sweep.removed.len() > mqttiumd_store_api::MESSAGE_EXPIRY_SWEEP_DELIVERIES {
                    return Err(Failure::plain("message_expiry_reply_budget"));
                }
                let removed = BoundedVec::from_slice(sweep.removed.as_slice(), sweep.removed.len())
                    .ok_or_else(|| Failure::plain("message_expiry_reply_budget"))?;
                if self.message_expiry_retry_attempts != 0 {
                    let mut details = crate::writer::message_expiry_details(now, after);
                    details["attempt"] = json!(self.message_expiry_retry_attempts);
                    details["removed"] = json!(removed.len());
                    self.events
                        .emit("message_expiry_retry_applied", json!({"details":details}))
                        .map_err(event_failure)?;
                }
                self.message_expiry_after = sweep.next;
                self.message_scan_left = sweep.next.is_some();
                self.message_expiry_scan = self.clock_now();
                self.message_expiry_request = None;
                self.message_expiry_retry = false;
                self.message_expiry_retry_attempts = 0;
                self.scalars_moved();
                if !removed.is_empty() {
                    if let Some(shards) = self.shards.as_mut() {
                        shards.send_messages_expired(removed.as_slice());
                    }
                    self.message_expiry_input = Some(Input::MessagesExpired {
                        deliveries: removed,
                    });
                    self.message_expiry_refused = false;
                }
            }
            ControlResponse::ClockCheckpoint {
                expected,
                reading,
                result,
            } => {
                if self.clock_checkpoint.map(|(r, _)| r) != Some(reading)
                    || expected != self.clock_anchor
                {
                    return Err(Failure::plain("clock_checkpoint_correlation"));
                }
                self.clock_anchor = result?;
                self.clock_checkpoint = None;
                self.clock_checkpoint_deferred.set(None);
                // A command may have moved the anchor past this reading, with
                // the civil time of the anchor before: asked again then.
                let written = self.clock_anchor.reading;
                if written.ticks_since(reading).is_some() && same_civil(written, reading) {
                    self.last_clock_checkpoint = self.clock_now();
                    self.checkpoint_degraded = false;
                }
                self.events
                    .emit(
                        "session_clock_checkpoint",
                        json!({
                            "details": {
                                "logical": self.clock_anchor.logical.to_string(),
                                "tick": self.clock_anchor.reading.tick.to_string(),
                            },
                        }),
                    )
                    .map_err(event_failure)?;
            }
            ControlResponse::Barrier => {
                self.control_barriers_answered = self.control_barriers_answered.saturating_add(1);
            }
            ControlResponse::Failed(failure) => return Err(failure),
            ControlResponse::Closed { .. } => {
                return Err(Failure::plain("unexpected_closed_collection"));
            }
        }
        Ok(())
    }

    fn ignore_message_expiry_result(
        &self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        code: &'static str,
    ) -> Result<(), Failure> {
        let mut details = crate::writer::message_expiry_details(now, after);
        details["code"] = json!(code);
        self.events
            .emit("message_expiry_result_ignored", json!({"details":details}))
            .map_err(event_failure)
    }

    fn writer_results(&mut self) -> Result<(), Failure> {
        // Every answer that becomes a control input carries the permit its
        // request reserved before it was accepted (`crate::writer::permits`):
        // its room is reserved, and the answers are read as they come,
        // whatever the lane holds. The answer that releases refused inputs
        // (a receipt collection, a resolution) is never left unread behind
        // them. The administrative answers add no control input. The owner
        // retains bounded attempt correlation; no adapter history or second
        // retry loop exists. A budget per call only: another pass reads on.
        for _ in 0..crate::writer::CONTROL_QUEUE {
            let response = match self.writer.try_recv_control() {
                Ok(reply) => {
                    self.progress = self.progress.wrapping_add(1);
                    reply
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(Failure::plain("writer_control_disconnected"));
                }
            };
            #[cfg(test)]
            if let ControlResponse::WillBarrier { connection, .. } = &response
                && self.hold_barrier_of == Some(*connection)
            {
                self.hold_barrier_of = None;
                self.held_barrier = Some(response);
                continue;
            }
            self.apply_control_response(response)?;
        }
        #[cfg(test)]
        self.check_reply_permits("read");
        let writer_budget = if self.inputs.total() == 0 {
            WRITER_INPUTS
        } else {
            WRITER_INPUTS.saturating_sub(self.writer_input_count())
        };
        let mut responses = std::mem::take(&mut self.scratch_responses);
        responses.clear();
        let drain_res = self.writer.drain_responses(&mut responses, writer_budget);
        if matches!(drain_res, Err(TryRecvError::Disconnected)) {
            self.scratch_responses = responses;
            return Err(Failure::plain("writer_disconnected"));
        }
        let apply_res = (|| -> Result<(), Failure> {
            for response in responses.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                match response {
                    Response::Wills { effect, result } => {
                        let taken = self.will_reads.take();
                        self.writer_pending -= usize::from(taken.is_some());
                        if taken != Some(effect) {
                            return Err(Failure::plain("will_read_correlation"));
                        }
                        let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                        self.queue(Input::WillPage {
                            effect,
                            items: page.items,
                            next: page.next,
                        })?;
                    }
                    Response::Store {
                        effect,
                        operation,
                        reply,
                        targets,
                    } => {
                        let removed = self.inflight.remove(&effect);
                        self.writer_pending -= usize::from(removed.is_some());
                        if removed != Some(operation) {
                            return Err(Failure::plain("uncorrelated_store_result"));
                        }
                        #[cfg(feature = "model-trace")]
                        if let Some(shards) = self.shards.as_ref() {
                            shards.trace_durable(operation);
                        }
                        #[cfg(feature = "test-hooks")]
                        if matches!(
                            reply,
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryConsumed { .. }
                            ))
                        ) {
                            self.last_consume_result = Some((effect, operation, reply));
                        }
                        #[cfg(feature = "test-hooks")]
                        if let StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished { delivery, .. }
                            | CommitFacts::DeliveryConsumed { delivery, .. },
                        )) = reply
                        {
                            self.work_cache.remove(&delivery);
                        }
                        #[cfg(feature = "test-hooks")]
                        if matches!(
                            reply,
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryFinished { .. }
                            ))
                        ) {
                            self.last_finish_result = Some((effect, operation, reply));
                        }
                        // With shards, the step of an admission's commit names its
                        // stored targets, and they are notified after it: the step
                        // marks their leases dirty, and the shard must see that
                        // mark. A resolution names no target here either.
                        let named_by_step = self.shards.is_some()
                            && self.owner.names_stored_targets_at_commit(operation);
                        self.queue(Input::StoreResult {
                            effect,
                            operation,
                            reply,
                        })?;
                        if !named_by_step
                            && matches!(
                                reply,
                                StoreReply::Outcome(StoreOutcome::Committed(
                                    CommitFacts::PublicationAdmitted { .. }
                                        | CommitFacts::RetainedQos0Stored { .. }
                                ))
                            )
                        {
                            for target in targets {
                                self.notify_work(target)?;
                            }
                        } else if self.shards.is_none()
                            && matches!(
                                reply,
                                StoreReply::Outcome(StoreOutcome::Committed(
                                    CommitFacts::SubscriptionsChanged { .. }
                                ))
                            )
                        {
                            // With shards, the step of the commit arms the
                            // notification that follows its SUBACK.
                            for target in targets {
                                self.notify_work(target)?;
                            }
                        }
                    }
                    Response::Work {
                        effect,
                        session,
                        result,
                    } => {
                        #[cfg(feature = "test-hooks")]
                        if result.is_ok()
                            && self
                                .hooks
                                .directory
                                .as_ref()
                                .is_some_and(|d| d.join("hold-work-pages").exists())
                        {
                            if self.deferred_work.len() >= IN_FLIGHT {
                                return Err(Failure::plain("held_work_budget"));
                            }
                            self.deferred_work.push_back(Response::Work {
                                effect,
                                session,
                                result,
                            });
                            self.events
                                .emit(
                                    "work_page_held",
                                    json!({
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": effect_text(effect),
                                        },
                                    }),
                                )
                                .map_err(event_failure)?;
                            continue;
                        }
                        let removed = self.work_reads.remove(&effect);
                        self.writer_pending -=
                            usize::from(removed.is_some() && self.shards.is_some());
                        if removed != Some(session) {
                            return Err(Failure::plain("uncorrelated_work_page"));
                        }
                        // The page holds the permit its read took.
                        if let Some(permit) = self.page_permits.get_mut(&effect) {
                            permit.advance(crate::writer::permits::Stage::Input);
                        }
                        let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                        self.session_cardinality_dirty = true;
                        if !self.session_ids.contains(&session) {
                            self.dispose_page(effect);
                            self.counted()
                                .emit(
                                    "work_page_ignored",
                                    json!({
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": effect_text(effect),
                                            "code": "retired_session",
                                        },
                                    }),
                                )
                                .map_err(event_failure)?;
                            continue;
                        }
                        #[cfg(feature = "test-hooks")]
                        for item in page.items.as_slice() {
                            if self.work_cache.len() >= self.limits.capacities().delivery_rows()
                                && !self.work_cache.contains_key(&item.delivery)
                            {
                                return Err(Failure::plain("work_cache_budget"));
                            }
                            self.work_cache.insert(item.delivery, item.clone());
                        }
                        self.queue(Input::WorkPage {
                            effect,
                            session,
                            items: page.items,
                            next: page.next,
                            left_out: page.left_out,
                            frontier: page.frontier,
                            read_rev: page.read_rev,
                        })?;
                    }
                    Response::Session { .. } => {
                        // Product CONNECTs exclusively use the receipted owner path.
                        return Err(Failure::plain("unexpected_admin_session_result"));
                    }
                    Response::PolicyReconcileDone {
                        generation, result, ..
                    } => {
                        self.reconcile_page_done(generation, result)?;
                    }
                    Response::Recovery(_) | Response::QueuedCounts(_) | Response::Stopped => {
                        return Err(Failure::plain("unexpected_writer_result"));
                    }
                }
            }
            Ok(())
        })();
        self.scratch_responses = responses;
        #[cfg(test)]
        if apply_res.is_ok() {
            self.check_page_permits("receipt");
        }
        apply_res
    }
    fn notify_work(&mut self, session: SessionId) -> Result<(), Failure> {
        #[cfg(feature = "test-hooks")]
        if self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|d| d.join("drop-work-notifications").exists())
        {
            self.events
                .emit(
                    "work_notification_dropped",
                    json!({"details":{"session":session.get().to_string()}}),
                )
                .map_err(event_failure)?;
            return Ok(());
        }
        self.queue_work(session);
        Ok(())
    }
    /// In front, so before the next packet is taken: a new message for a client
    /// that has just been read to its end goes the direct way only if the
    /// messages kept before it have their claims with the store
    /// (`plan_inline_claim_target`).
    #[inline]
    fn rearm_ready_work(&mut self, session: SessionId, initial: bool) {
        if self.shards.is_some() {
            return;
        }
        if self.queued_work_sessions.contains(&session) {
            return;
        }
        let generation = if initial {
            self.owner.connection_of(session)
        } else {
            self.owner.ready_work_generation(session)
        };
        if let Some(generation) = generation
            && self
                .peers
                .get(&generation)
                .is_some_and(|p| p.connected && !p.pending && p.closing().is_none())
        {
            self.queue_work_front(session);
        }
    }
    /// The invariant of liveness beside "no invisible obligation": a
    /// connected session whose work is ready has a work turn queued or a
    /// wake pending (a turn deferred for room, a read of its work in
    /// flight, a page waiting). The first session that breaks it, with its
    /// connection and its first queued row. With delivery shards, the only
    /// ready work is a page of a retained replay to ask for: the shards have
    /// the rest (`DeliveryShard::stranded_work`). Tests.
    ///
    /// A turn is read where it waits (a lane, `pending_work`), never from
    /// the once-only flag `queued_work_sessions`: a flag left set with no
    /// turn behind it is the stranding itself (model `MReadyWork`,
    /// `TurnForReadyWork`).
    #[cfg(test)]
    pub(crate) fn stranded_work(&self) -> Option<String> {
        for session in self.sessions.values().map(|s| s.id) {
            let Some(generation) = self.owner.connection_of(session) else {
                continue;
            };
            if !self
                .peers
                .get(&generation)
                .is_some_and(|p| p.connected && !p.pending && p.closing().is_none())
                || !self.owner.has_ready_work(session)
            {
                continue;
            }
            #[cfg(feature = "test-hooks")]
            let held_page = self.deferred_work.iter().any(
                |r| matches!(r, Response::Work { session: s, .. } if s.get() == session.get()),
            );
            #[cfg(not(feature = "test-hooks"))]
            let held_page = false;
            let woken = held_page
                || self.pending_work.contains(&session)
                || self.read_line.contains(&session)
                || self.work_reads.values().any(|s| *s == session)
                || self
                    .inputs
                    .all()
                    .chain(self.deferred_inputs.iter())
                    .any(|input| {
                        matches!(input, Input::WorkPage { session: s, .. } | Input::WorkAvailable { session: s } if *s == session)
                    });
            if !woken {
                return Some(format!(
                    "session {} on connection {} has ready work (first queued row {:?}) and no work turn or wake",
                    session.get(),
                    generation.get(),
                    self.owner.first_queued_row(session),
                ));
            }
        }
        None
    }

    fn queue_work_front(&mut self, session: SessionId) {
        if self.ordinary_room() != 0 {
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_front(Input::WorkAvailable { session });
            }
        } else if self.pending_work.len() < self.limits.capacities().sessions() {
            self.pending_work.push_back(session);
        }
    }
    fn queue_work(&mut self, session: SessionId) {
        if let Some(shards) = self.shards.as_mut() {
            let pending = self.owner.pending_delegated_inline_count(session);
            shards.notify_dirty(session, true, pending);
            self.ask_replay(session);
        } else {
            self.queue_work_turn(session);
        }
    }

    /// Its shard was told to read `session` again: the room for the next page
    /// of its retained replay is asked after that, and the page if it is time.
    fn ask_replay(&mut self, session: SessionId) {
        if let Some(most_left) = self.owner.take_replay_room_request(session)
            && let Some(shards) = self.shards.as_mut()
        {
            shards.request_replay_room(session, most_left);
        }
        self.ask_replay_page(session);
    }

    /// With delivery shards, all that the coordinator does itself of the work
    /// of `session`: it asks for the next page of its retained replay, if it
    /// is time.
    fn ask_replay_page(&mut self, session: SessionId) {
        if self.owner.has_ready_work(session) {
            self.queue_work_turn(session);
        }
    }

    /// Without a connection a session has nothing to do in a turn. The step
    /// that stores a message for it names it, if it has come back by then.
    fn queue_work_turn(&mut self, session: SessionId) {
        if self.owner.connection_of(session).is_none() {
            return;
        }
        if self.ordinary_room() != 0 {
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_back(Input::WorkAvailable { session });
            }
        } else if self.pending_work.len() < self.limits.capacities().sessions() {
            self.pending_work.push_back(session);
        }
    }
    /// The page permit of the read of stored work that the next step of
    /// `Input::WorkAvailable` may emit (K = 0): taken before the step, so
    /// that the read is charged from its planning on; none while
    /// `page_quota` permits are held.
    fn take_page_permit(&self) -> Option<crate::writer::ReplyPermit> {
        use crate::writer::permits::Pool;
        let held = Pool::Page.total() - self.reply_pools.free(Pool::Page);
        if held >= page_quota(self.limits.in_flight) {
            return None;
        }
        self.reply_pools.take(Pool::Page, None)
    }

    /// The page of `effect` is disposed of (applied, discarded as stale or
    /// ignored for a retired session): its permit returns, and the session
    /// that waits first is offered its work again.
    fn dispose_page(&mut self, effect: EffectId) {
        self.owner.page_gone(effect);
        if self.page_permits.remove(&effect).is_some() {
            self.offer_first_reader();
        }
        #[cfg(test)]
        self.check_page_permits("page disposition");
    }

    /// Closes the connections that keep the room that a read of stored work or
    /// a QoS 0 message lacks, and hardly advance.
    #[inline]
    fn look_for_room(&mut self) {
        (self.room).look(&mut self.owner, &self.read_line, &self.peers);
    }

    /// Offers its work again to the session that waits first to read, if a
    /// permit is free and room came back since it found none.
    fn offer_first_reader(&mut self) {
        use crate::writer::permits::Pool;
        if self.read_line.is_empty() {
            return;
        }
        let held = Pool::Page.total() - self.reply_pools.free(Pool::Page);
        if held < page_quota(self.limits.in_flight)
            && let Some(session) = self.read_line.to_offer(
                |first| self.owner.connection_of(first),
                |bytes| self.owner.has_page_room(bytes),
            )
        {
            self.queue_work(session);
        }
    }

    /// `session` was offered its work, and the step did other work or none.
    /// It stays in the line of the reads while it has work: that may be the
    /// read it waits for.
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

    #[inline]
    fn drain_pending_work(&mut self) {
        if !self.pending_work.is_empty() {
            self.drain_pending_work_listed();
        }
    }

    fn drain_pending_work_listed(&mut self) {
        while self.ordinary_room() != 0 {
            let Some(session) = self.pending_work.pop_front() else {
                break;
            };
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_back(Input::WorkAvailable { session });
            }
        }
    }
    #[cfg(test)]
    fn discover_work(&mut self) {
        self.discover_work_at(crate::mono::now());
    }
    /// Whether a read of the Will inventory is owed and the owner would
    /// start it (`Owner::will_discovery_startable`): not while a read or an
    /// admission of a Will is in flight. Asking
    /// meanwhile is discarded, and its throttle would make the coordinator
    /// pass every 100 ms for nothing until that ends; the pass that takes
    /// its answer finds the throttle's instant due again.
    fn will_discovery_startable(&self) -> bool {
        self.owner.will_discovery_startable()
    }
    /// Asks for the read of the Wills: it stands in the line behind what
    /// waits already, but behind one subscription change at most: a client that
    /// returns would wait for as many commits as the changes before its Will
    /// have groups. It closes no group itself, only its page does. With nobody
    /// there, or if the first one waits for a client, it is the next control
    /// input.
    fn ask_for_wills(&mut self) {
        let read = Input::DiscoverWills;
        if self.deferred_inputs.is_empty() || self.head_waits_for_a_client() {
            self.control_inputs.push_back(read);
            return;
        }
        let second = (self.deferred_inputs.iter().enumerate())
            .filter(|(_, input)| Self::is_subscription_change(input))
            .nth(1);
        let place = second.map_or(self.deferred_inputs.len(), |(place, _)| place);
        self.note_deferred_push(&read);
        self.deferred_inputs.insert(place, read);
    }
    /// Whether the read of the Wills is asked for and has not gone.
    fn will_read_asked(&self) -> bool {
        self.will_read_waits
            || (self.control_inputs.iter())
                .chain(self.inputs.all())
                .any(|input| matches!(input, Input::DiscoverWills))
    }
    fn discover_work_at(&mut self, now: Instant) {
        // A read of the Will inventory is asked for only while one is owed
        // (`will_discovery_owed`): an idle broker reads none. The throttle
        // separates two passes over the Wills (`will_read_at_once`).
        if (now.saturating_duration_since(self.last_will_scan) >= WILL_DISCOVERY_THROTTLE
            || self.owner.will_read_at_once())
            && self.will_discovery_startable()
            && self.control_room() != 0
            && !self.will_read_asked()
        {
            self.last_will_scan = now;
            self.ask_for_wills();
        }
        #[cfg(feature = "test-hooks")]
        if MUTANT_NOTIFICATIONS_ONLY {
            return;
        }
        // Work notifications are lossless: `queue_work` retains sessions in
        // `pending_work` whenever the ordinary input lane is full and
        // `drain_pending_work` re-enqueues them as soon as space opens. Only
        // keep the 100 ms full-session rescan when the test hook deliberately
        // drops work notifications.
        #[cfg(not(feature = "test-hooks"))]
        let rescan_all = false;
        #[cfg(feature = "test-hooks")]
        let rescan_all = self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|d| d.join("drop-work-notifications").exists());
        if !self.pending_work.is_empty() {
            self.drain_pending_work();
        }
        if !rescan_all {
            return;
        }
        if now.saturating_duration_since(self.last_work_scan) < Duration::from_millis(100) {
            return;
        }
        self.last_work_scan = now;
        let sessions: Vec<_> = self
            .sessions
            .values()
            .filter(|s| self.owner.connection_of(s.id).is_some())
            .map(|s| s.id)
            .collect();
        for session in sessions {
            self.queue_work(session);
        }
    }
    /// Whether a CONNECT can be served now, before `connect`: `Pending`
    /// when its password must be checked off the coordinator (the verdict
    /// comes back through `drain_auth_results`). A second CONNECT is served
    /// at once: `connect` refuses it. The ClientID's own rules are judged
    /// here, once for every first CONNECT and before its password check is
    /// queued: a CONNECT they refuse is answered (`Answered`) and causes no
    /// check.
    fn admit_connect(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<ConnectAdmission, Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(ConnectAdmission::Ready);
        };
        if peer.version.is_some() || self.auth.is_waiting(generation) {
            return Ok(ConnectAdmission::Ready);
        }
        let decision = self
            .auth
            .decide(peer.listener.index(), &connect.credentials);
        // The mutant queues the password check first: the ClientID's own
        // rules are judged in `connect`, once the check is decided.
        #[cfg(feature = "mutants")]
        if matches!(decision, crate::auth::gate::Decision::Check)
            && crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCheckQueued)
        {
            return Ok(ConnectAdmission::Pending);
        }
        if !self.connect_client_id_rules(generation, connect)? {
            return Ok(ConnectAdmission::Answered);
        }
        Ok(match decision {
            crate::auth::gate::Decision::Check => ConnectAdmission::Pending,
            _ => ConnectAdmission::Ready,
        })
    }

    /// Queues the password check of `connect`, or has it wait for a place in
    /// the pool behind those that wait already, holding the packets behind
    /// it; it is answered busy at once when as many wait as may.
    fn wait_for_credentials(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.take_connect(generation);
        if self.auth.promote_first() {
            self.promote_checks()?;
            if self.peer_terminal(generation) {
                return Ok(());
            }
        }
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        let (listener, source) = (peer.listener.index(), peer.source);
        let deadline = peer.connect_since(self.started) + self.limits.settings.bounds.connect;
        match self
            .auth
            .submit(generation, listener, connect, source, deadline, &self.wake)
        {
            Ok(()) => {
                if let Some(peer) = self.peers.get_mut(&generation) {
                    peer.cold_mut().authenticating = true;
                }
                Ok(())
            }
            Err(busy) => self.connect_busy(generation, &busy),
        }
    }

    /// `promote_checks` when it is owed: a place in the pool was given back,
    /// or the listeners' settings changed, while CONNECTs wait for one.
    #[inline]
    fn promote_checks_owed(&mut self) -> Result<(), Failure> {
        if self.auth.promote_needed() {
            self.promote_checks()?;
        }
        Ok(())
    }

    /// Gives the free places of the pool to the CONNECTs that wait for one
    /// (`AuthState::promote`), and answers those whose turn came and that
    /// need no check any more, or can have none. A stop never comes here:
    /// it answers nothing.
    #[cold]
    fn promote_checks(&mut self) -> Result<(), Failure> {
        while let Some(promoted) = self.auth.promote(&self.wake) {
            self.progress = self.progress.wrapping_add(1);
            match promoted {
                crate::auth::gate::Promoted::Decided(generation, connect, decision) => {
                    self.connect_decided(generation, *connect, decision)?;
                }
                crate::auth::gate::Promoted::Busy(generation, busy) => {
                    if self.end_authenticating(generation) {
                        self.connect_busy(generation, &busy)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Answers a CONNECT whose password check cannot start in time: MQTT 5
    /// Server busy, MQTT 3.1.1 return code 3; then the connection closes.
    fn connect_busy(
        &mut self,
        generation: ConnectionGeneration,
        busy: &crate::auth::gate::Busy,
    ) -> Result<(), Failure> {
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.version = Some(busy.connect.version);
        }
        self.connect_refusal(
            generation,
            busy.stage,
            crate::auth::gate::BUSY,
            busy.connect.max_packet_size as usize,
        )
    }

    /// Serves a CONNECT that waited for its password check under the
    /// `decision` that ended the wait.
    fn connect_decided(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
        decision: crate::auth::gate::Decision,
    ) -> Result<(), Failure> {
        if self.end_authenticating(generation) {
            self.auth.decided(generation, decision);
            self.connect(generation, connect)?;
            self.auth.take_decided(generation);
        }
        Ok(())
    }

    /// Reads the verdicts of the credential workers; every turn
    /// (`turn_from`) drains it. A verdict serves its CONNECT under the
    /// decision it gives; one judged under a table a reload has replaced is
    /// checked once more, and one not checked for want of time is answered
    /// busy. The places they leave in the pool go to the CONNECTs that wait
    /// for one.
    fn drain_auth_results(&mut self) -> Result<(), Failure> {
        let settled = self
            .auth
            .settle()
            .map_err(|_| Failure::plain("auth_workers_gone"))?;
        for verdict in settled {
            self.progress = self.progress.wrapping_add(1);
            match verdict {
                crate::auth::gate::Settled::Retry(generation) => {
                    match self.auth.retry(generation, &self.wake) {
                        crate::auth::gate::Retried::Queued => {}
                        crate::auth::gate::Retried::Busy(busy) => {
                            if self.end_authenticating(generation) {
                                self.connect_busy(generation, &busy)?;
                            }
                        }
                        // The reload removed the listener's file: decided
                        // as any CONNECT under the new settings.
                        crate::auth::gate::Retried::Decided(connect, decision) => {
                            self.connect_decided(generation, *connect, decision)?;
                        }
                    }
                }
                crate::auth::gate::Settled::Decided(generation, connect, decision) => {
                    self.connect_decided(generation, *connect, decision)?;
                }
                crate::auth::gate::Settled::Busy(generation, busy) => {
                    if self.end_authenticating(generation) {
                        self.connect_busy(generation, &busy)?;
                    }
                }
            }
        }
        self.promote_checks_owed()
    }

    /// What a packet may carry when it is received: the settings, within what
    /// a store keeps.
    fn bounds(&self) -> Bounds {
        let settings = &self.limits.settings;
        Bounds {
            max_client_id: settings.max_client_id_bytes.into(),
            max_topic: settings.max_topic_bytes.into(),
            max_filters: self.limits.capacities().subscriptions_per_client as usize,
            ..BOUNDS
        }
    }

    /// The protocol versions that the listener of `generation` serves.
    fn versions(&self, generation: ConnectionGeneration) -> codec::Versions {
        self.peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .map(|listener| listener.versions)
            .unwrap_or_default()
    }

    /// Whether the listener of `generation` offers credentials
    /// (`ListenerAuth::offered`).
    fn credentials_offered(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .is_some_and(|peer| self.auth.scope(peer.listener.index()).offered)
    }

    /// The connection no longer waits for a password check: the packets
    /// held behind its CONNECT are read on its next visit. False when it
    /// has gone or is closing.
    fn end_authenticating(&mut self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get_mut(&generation) else {
            return false;
        };
        if let Some(cold) = peer.cold.as_deref_mut() {
            cold.authenticating = false;
        }
        if peer.closing().is_some() || peer.retire_code().is_some() {
            return false;
        }
        self.pending_peers.insert(generation);
        true
    }

    /// Judges an empty ClientID by the rules that read only the CONNECT
    /// and its listener's settings, before the credentials and before a
    /// password check is queued (`admit_connect`): MQTT 3.1.1 MQTT-3.1.3-8
    /// answers return code 2 to a zero-byte ClientId with CleanSession 0
    /// whoever sends it, as Mosquitto judges the ClientID first, and a
    /// check that cannot be queued never answers in its place. Nothing
    /// stored and no other client is read here: the identifier assigned,
    /// and whether a session exists, are decided after the credentials
    /// (`connect_identify`).
    fn connect_client_id_rules(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        if !connect.client_id.is_empty() {
            return Ok(true);
        }
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCredentials) {
            return Ok(true);
        }
        self.empty_client_id_allowed(generation, connect)
    }

    /// Whether the listener of `generation` serves this empty ClientID
    /// (`codec::check_client_id`); otherwise refuses it. The listener's
    /// setting decides; the pinned-certificate mode binds ClientIDs to
    /// certificates and assigns none.
    fn empty_client_id_allowed(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let allowed = self
            .peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .is_some_and(|listener| {
                !listener.mode.is_pinned()
                    && listener.scope.allow_zero_length_clientid != Some(false)
            });
        if let Err(error) = codec::check_client_id(
            connect.version,
            connect.clean_start,
            allowed,
            connect.max_packet_size,
        ) {
            // Judged before `connect` (`admit_connect`): the CONNECT is
            // taken here, and answered in its own version.
            self.take_connect(generation);
            if let Some(peer) = self.peers.get_mut(&generation) {
                peer.version = Some(connect.version);
            }
            self.connect_refused(generation, error)?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Settles the Client Identifier of a CONNECT: an empty one is
    /// assigned an identifier held by no session nor pending CONNECT.
    fn connect_identify(
        &mut self,
        generation: ConnectionGeneration,
        connect: &mut codec::Connect,
    ) -> Result<bool, Failure> {
        if !connect.client_id.is_empty() {
            return Ok(true);
        }
        // The mutant judges the ClientID's own rules here, once the
        // credentials admitted the client.
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCredentials)
            && !self.empty_client_id_allowed(generation, connect)?
        {
            return Ok(false);
        }
        let prefix = self
            .peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .and_then(|listener| listener.scope.auto_id_prefix.clone())
            .unwrap_or_else(|| crate::config::DEFAULT_AUTO_ID_PREFIX.to_owned());
        // 128 random bits; an identifier held by a live or detached
        // session, or by a pending session request, is drawn again, at most
        // four times: an assigned identifier never takes over a session.
        for _ in 0..5 {
            let id = assigned_client_id(&prefix)?;
            let taken = self.owner.holds_client(id.as_bytes())
                || self.session_requests.earliest_of(id.as_bytes()).is_some()
                || self
                    .will_connects
                    .values()
                    .any(|pending| pending.connect.client_id.as_slice() == id.as_bytes())
                || self.reload_holds_client(id.as_bytes());
            if taken {
                continue;
            }
            connect.client_id = mqttiumd_contract::packet::SharedBytes::copy_from(
                id.as_bytes(),
                crate::writer::MAX_CLIENT,
            )
            .map_err(|_| Failure::plain("assigned_client_id_bound"))?;
            if connect.version == codec::Version::V5
                && let Some(peer) = self.peers.get_mut(&generation)
            {
                peer.cold_mut().assigned_client_id = Some(connect.client_id.clone());
            }
            return Ok(true);
        }
        self.connect_refused(
            generation,
            codec::client_id_unassigned(connect.max_packet_size),
        )?;
        Ok(false)
    }

    /// Refuses a CONNECT the codec read whole: the CONNACK refusal of
    /// `error` when it fits the client's Maximum Packet Size, then the
    /// close, as a refusal the codec decides.
    fn connect_refused(
        &mut self,
        generation: ConnectionGeneration,
        error: codec::Error,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "packet_refused",
                json!({
                    "connection": generation.get().to_string(),
                    "details": {"code": error.code(), "reason": error.reason_code()},
                }),
            )
            .map_err(event_failure)?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            if let Some(bytes) = codec::refusal_for(version, error, true)
                && error
                    .peer_maximum()
                    .is_some_and(|cap| bytes.len() <= cap as usize)
                && peer
                    .io
                    .try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                #[cfg(feature = "mutants")]
                let kept_open = crate::mutant::checked_refusal_kept_open(version, error.code());
                #[cfg(not(feature = "mutants"))]
                let kept_open = false;
                if !kept_open {
                    peer.set_closing(("packet_refused", crate::mono::now()));
                }
                self.pending_peers.insert(generation);
                if !kept_open {
                    self.abandon_pending_connect(generation);
                }
                return Ok(());
            }
        }
        self.close(generation, "packet_refused")
    }

    /// Decides the CONNECT's credentials and sets the connection's
    /// principal: before anything about the Client Identifier that reads
    /// stored state or another client (its assignment, whether its session
    /// exists or whose it is) is computed or told; only the ClientID's own
    /// rules precede it (`connect_client_id_rules`).
    fn connect_credentials(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let listener = self
            .peers
            .get(&generation)
            .map_or(0, |peer| peer.listener.index());
        let decision = match self.auth.take_decided(generation) {
            Some(decision) => decision,
            None => self.auth.decide(listener, &connect.credentials),
        };
        match decision {
            crate::auth::gate::Decision::Admit(principal) => {
                if let Some(peer) = self.peers.get_mut(&generation) {
                    peer.auth = principal;
                }
            }
            // Outside the profile, as before credentials were offered: MQTT 5
            // 0x83, MQTT 3.1.1 return code 4.
            crate::auth::gate::Decision::OutsideProfile => {
                let reason = if connect.version == Version::V5 {
                    0x83
                } else {
                    0x86
                };
                self.connect_refusal(
                    generation,
                    "credentials",
                    reason,
                    connect.max_packet_size as usize,
                )?;
                return Ok(false);
            }
            // A password not checked here (no verdict) is refused too.
            crate::auth::gate::Decision::Refuse | crate::auth::gate::Decision::Check => {
                self.connect_refusal(
                    generation,
                    "credentials",
                    crate::auth::gate::REFUSAL,
                    connect.max_packet_size as usize,
                )?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Decides whether the connection's principal may connect with this
    /// CONNECT: the pinned-certificate policy's ClientID and Will checks.
    fn connect_authorize(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        if let Some(security) = &self.security {
            let principal = self
                .peers
                .get(&generation)
                .and_then(|peer| peer.io.principal());
            if principal.is_none_or(|principal| {
                !security
                    .policy
                    .allows_client(principal, connect.client_id.as_slice())
            }) {
                self.authorization_refusal(
                    generation,
                    "client_id",
                    Some(connect.max_packet_size as usize),
                )?;
                return Ok(false);
            }
            if let Some(will) = &connect.will
                && principal.is_none_or(|principal| {
                    !security
                        .policy
                        .allows_publish(principal, will.topic.as_slice())
                })
            {
                self.authorization_refusal(
                    generation,
                    "will",
                    Some(connect.max_packet_size as usize),
                )?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Applies the broker's settings to a CONNECT (limits it lowers or
    /// clamps): the outgoing window is an MQTT 5 client's own Receive
    /// Maximum, an MQTT 3.1.1 client's `max_inflight_messages` (as
    /// Mosquitto), at most the broker's maximum.
    #[allow(clippy::unnecessary_wraps)]
    fn connect_settings(
        &mut self,
        generation: ConnectionGeneration,
        connect: &mut codec::Connect,
    ) -> Result<bool, Failure> {
        let settings = self.limits.settings;
        let v5 = connect.version == codec::Version::V5;
        connect.receive_maximum = settings.outgoing_window(v5.then_some(connect.receive_maximum));
        let server_keep_alive = match settings.keep_alive(v5, connect.keep_alive) {
            crate::settings::KeepAlive::Asked(_) => None,
            crate::settings::KeepAlive::Server(keep_alive) => {
                #[cfg(feature = "mutants")]
                let asked_keep_alive = connect.keep_alive;
                connect.keep_alive = keep_alive;
                #[cfg(feature = "mutants")]
                if crate::mutant::active(crate::mutant::Mutant::ServerKeepAliveNotEnforced) {
                    connect.keep_alive = asked_keep_alive;
                }
                Some(keep_alive)
            }
            crate::settings::KeepAlive::Refused => {
                self.connect_refused(
                    generation,
                    codec::keep_alive_rejected(connect.max_packet_size),
                )?;
                return Ok(false);
            }
        };
        #[cfg(feature = "mutants")]
        let server_keep_alive = server_keep_alive
            .filter(|_| !crate::mutant::active(crate::mutant::Mutant::ServerKeepAliveUnannounced));
        let asked = connect.expiry;
        connect.expiry = settings.session_expiry(asked);
        let values = ConnackValues {
            session_expiry: (v5 && connect.expiry != asked).then_some(connect.expiry.to_wire()),
            server_keep_alive,
        };
        if values != ConnackValues::default()
            && let Some(peer) = self.peers.get_mut(&generation)
        {
            peer.cold_mut().connack_values = Some(values);
        }
        Ok(true)
    }

    /// Checks that the success CONNACK fits the client's Maximum Packet
    /// Size. Today's CONNACK always fits.
    #[allow(clippy::unnecessary_wraps)]
    fn connack_size(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let Some(cold) = self
            .peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_ref())
        else {
            return Ok(true);
        };
        let assigned = cold.assigned_client_id.clone();
        let values = cold.connack_values.unwrap_or_default();
        if assigned.is_none() && values == ConnackValues::default() {
            return Ok(true);
        }
        // The largest success CONNACK this CONNECT can receive: Session
        // Present takes no byte of its own.
        let size = codec::connack_wire_size(
            connect.version,
            &codec::ConnackInfo {
                session_present: false,
                assigned_client_id: assigned.as_ref().map(SharedBytes::as_slice),
                session_expiry: values.session_expiry,
                server_keep_alive: values.server_keep_alive,
            },
        )
        .map_err(|_| Failure::plain("connack_encoding"))?;
        if size <= connect.max_packet_size as usize {
            return Ok(true);
        }
        self.connect_refused(
            generation,
            codec::connack_too_large(connect.max_packet_size),
        )?;
        Ok(false)
    }

    /// Replaces the coordinator's access policy: its one swap entry point.
    /// The core owner's receiver selection reads the same snapshot, and
    /// every route's coverage is computed again under it before the next
    /// selection. The delivery shards are given it at once, before any
    /// message selected under it.
    fn swap_access(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.owner.set_access(policy.clone());
        if let Some(shards) = &self.shards {
            shards.set_access(policy.clone(), self.owner.access_revision());
        }
        self.access = policy;
    }

    /// The coordinator takes the CONNECT of `generation`: from now on its
    /// CONNECT deadline runs from this instant (`Peer::connect_since`). A
    /// CONNECT served after its password check keeps its first take.
    fn take_connect(&mut self, generation: ConnectionGeneration) {
        let now_ns = self.elapsed_ns(crate::mono::now());
        if let Some(peer) = self.peers.get_mut(&generation)
            && !peer.connect_taken()
        {
            peer.connect_taken_ns = now_ns.max(peer.created_ns);
            // The peer's part is met: a deferral of it ends here.
            peer.read_deferred = ReadDeferral::NONE;
            // The deadline moved later without a visit when the password
            // check is queued: the next wait settles it again.
            self.peer_deadlines.touch(generation);
        }
    }

    fn connect(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.take_connect(generation);
        if let Some(peer) = self.peers.get_mut(&generation) {
            if peer.version.is_some() {
                return self.close(generation, "second_connect");
            }
            peer.version = Some(connect.version);
        }
        // The hooks run in this order; each returns false once it has
        // refused or closed the connection. The ClientID's own rules were
        // judged once before, at the CONNECT's admission (`admit_connect`).
        let mut connect = connect;
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCheckQueued)
            && !self.connect_client_id_rules(generation, &connect)?
        {
            return Ok(());
        }
        if !self.connect_credentials(generation, &connect)?
            || !self.connect_identify(generation, &mut connect)?
            || !self.connect_authorize(generation, &connect)?
            || !self.connect_settings(generation, &mut connect)?
            || !self.connack_size(generation, &connect)?
        {
            return Ok(());
        }
        // A CONNECT of a principal a policy reload under way touches waits
        // for its end (`reload::Reload`).
        match self.reload_hold(generation, connect) {
            Some(connect) => self.connect_admitted(generation, connect),
            None => Ok(()),
        }
    }

    /// The rest of a CONNECT once its hooks admitted it: its session is
    /// opened.
    fn connect_admitted(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.assert_within_budget(generation);
        // Another user's session, stored or connected now, is refused
        // before anything happens to it (its credentials were checked
        // first: nothing is told of a ClientID to an unauthenticated
        // client).
        if self.foreign_session(generation, connect.client_id.as_slice()) {
            return self.connect_refusal(
                generation,
                "session_owner",
                crate::auth::gate::REFUSAL,
                connect.max_packet_size as usize,
            );
        }
        crate::events::lifecycle::connect_validated(&self.events, generation, &connect)
            .map_err(event_failure)?;
        let now_ns = self.elapsed_ns(crate::mono::now());
        if let Some(p) = self.peers.get_mut(&generation) {
            if p.connected || p.pending {
                return self.close(generation, "second_connect");
            }
            p.keep_alive = connect.keep_alive;
            p.max_packet = connect.max_packet_size;
            p.receive_maximum = connect.receive_maximum;
            p.last_packet_ns = now_ns;
            self.peer_deadlines.touch(generation);
            self.peer_deadlines
                .arm(generation, p, self.started, self.progress_at);
        }
        #[cfg(feature = "test-hooks")]
        if self.captured.is_none() {
            self.events
                .emit(
                    "input_captured",
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {"packet_kind": "CONNECT"},
                    }),
                )
                .map_err(event_failure)?;
            self.captured = Some((generation, connect.clone()));
        }
        self.queue(Input::ConnectionSettings {
            connection: generation,
            receive_maximum: connect.receive_maximum,
            maximum_packet_size: connect.max_packet_size,
        })?;
        if self.session_requests.len() >= self.limits.connections {
            return self.close(generation, "session_request_limit");
        }
        let request = self
            .next_session_request
            .checked_add(1)
            .ok_or_else(|| Failure::plain("session_request_exhausted"))?;
        self.next_session_request = request;
        self.session_requests.insert(
            request,
            PendingSession {
                client_id: connect.client_id.clone(),
                connection: generation,
                operation: None,
                close_intent: None,
            },
        );
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.pending = true;
            peer.connect_expiry = connect.expiry;
            peer.will_managed = connect.will.is_some();
        }
        if let Some(old) = self.live_incumbent(connect.client_id.as_slice(), generation) {
            self.takeover_begun_for(generation);
            self.ensure_takeover_closing(old)?;
        }
        self.will_connects.insert(
            generation,
            PendingWillConnect {
                connect,
                awaiting: false,
                answered: false,
                reported_pending: false,
                retry_at: Some(self.clock_now()),
            },
        );
        self.pump_will_connects()?;
        Ok(())
    }
    /// The closure of an incumbent begins for the CONNECT of `successor`:
    /// its connection records it for the whole attempt.
    fn takeover_begun_for(&mut self, successor: ConnectionGeneration) {
        if let Some(peer) = self.peers.get_mut(&successor) {
            peer.cold_mut().takeover_begun = true;
            // Its CONNECT deadline moves later (`Peer::connect_at`): the
            // entry armed before fires early, finds it not due, and is
            // armed again at the new instant.
            self.peer_deadlines.touch(successor);
        }
    }

    /// Whether a takeover began for the CONNECT of `generation`.
    fn takeover_begun(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_deref())
            .is_some_and(|cold| cold.takeover_begun)
    }

    /// Whether the connection `generation` is gone, closing or retiring:
    /// nothing may answer or advance its CONNECT any more.
    fn peer_terminal(&self, generation: ConnectionGeneration) -> bool {
        !self.peers.contains_key(&generation) || self.peer_closing(generation)
    }

    /// The first terminal decision on the connection `generation` (the
    /// writer of its close facts, `latch_close_facts`, or a closing reply
    /// whose facts it latches): every structure where its CONNECT waits
    /// lets it go at once, not when its transport has finished. Its
    /// password check is forgotten (its source's slot given back), the
    /// reload's held set, both Will indexes and the lifecycle queue's
    /// opens and parked members forget it, and its unsubmitted session
    /// requests go; a submitted one (its operation bound) stays for the
    /// reconciliation of its close (record 0071). An answer read later
    /// for any of them finds nothing to advance.
    fn abandon_pending_connect(&mut self, generation: ConnectionGeneration) {
        self.auth.forget(generation);
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
        {
            cold.authenticating = false;
        }
        self.reload_forget(generation);
        self.will_connects.remove(&generation);
        if self.lifecycle.forget_open_of(generation) {
            self.lifecycle.clear_latch();
        }
        if self.session_requests.remove_unsubmitted_of(generation) {
            self.closes_may_settle();
        }
    }

    /// No closing connection waits in a structure its CONNECT left at its
    /// first terminal decision (`abandon_pending_connect`), checked at the
    /// end of every turn in tests.
    #[cfg(test)]
    fn assert_closing_abandoned(&self) {
        for (&generation, peer) in self.peers.iter() {
            if peer.closing().is_none() && peer.retire_code().is_none() {
                continue;
            }
            debug_assert!(
                !self.auth.is_waiting(generation)
                    && !self.will_connects.contains_key(&generation)
                    && !self.reload_holds(generation)
                    && self
                        .session_requests
                        .of(generation)
                        .is_none_or(|request| request.operation.is_some())
                    && !self
                        .lifecycle
                        .all()
                        .any(|w| w.connection == Some(generation) && lane::is_open(&w.input)),
                "the closing connection {generation:?} still waits for its CONNECT"
            );
        }
    }

    /// Whether nothing more may be submitted for the CONNECT of
    /// `generation`: its connection is gone, closing or retiring, or, not
    /// yet answered, the end of its input is reserved (`end_begins`).
    fn connect_ended(&self, generation: ConnectionGeneration) -> bool {
        self.peer_terminal(generation)
            || self.peers.get(&generation).is_some_and(|peer| {
                !peer.connected && peer.cold.as_ref().is_some_and(|c| c.input_end.is_some())
            })
    }

    /// Whether the connection `generation` is closing or retiring.
    fn peer_closing(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .is_some_and(|peer| peer.closing().is_some() || peer.retire_code().is_some())
    }

    /// Whether the CONNECT of `generation` was taken, its answer has not
    /// entered the connection's output (no success CONNACK queued, no
    /// refusal nor close decided) and its budget has ended at `now`.
    fn connect_overdue_at(&self, generation: ConnectionGeneration, now: Instant) -> bool {
        self.peers.get(&generation).is_some_and(|peer| {
            peer.connect_taken()
                && (peer.pending || !peer.connected)
                && peer.closing().is_none()
                && peer
                    .connect_at(self.started, self.limits.settings.bounds.connect)
                    .is_some_and(|at| now >= at)
        })
    }

    /// `connect_overdue_at` the turn's clock (`clock_now`).
    fn connect_overdue(&self, generation: ConnectionGeneration) -> bool {
        self.connect_overdue_at(generation, self.clock_now())
    }

    /// Debug builds: a turn advances no CONNECT past its budget. Every one
    /// was decided at the turn's start (`expire_overdue_connects`), and the
    /// turn's clock is fixed, so none becomes due later in it.
    #[inline]
    fn assert_within_budget(&self, generation: ConnectionGeneration) {
        debug_assert!(
            self.pass_now.is_none() || !self.connect_overdue(generation),
            "the CONNECT of connection {} advanced past its budget",
            generation.get()
        );
    }

    /// The first step of a turn at `now`: every CONNECT the coordinator
    /// took whose answer has not entered its connection's output and whose
    /// budget has ended is decided, in two phases. The first decides each
    /// of them without reading any input or closing anything
    /// (`expire_taken_connect`): when it ends, every one is closing, so
    /// that no step after it, and no drain nested in a close, can answer
    /// or advance one of them. The second settles the flushes and performs
    /// the closes it latched (`after_connect_expiry`). The turn's clock is
    /// fixed and a CONNECT taken during the turn is due later than it:
    /// the set decided here is every one the turn could find past its
    /// budget.
    #[cold]
    #[inline(never)]
    fn expire_overdue_connects(&mut self, now: Instant) -> Result<(), Failure> {
        let mut due = Vec::new();
        self.peer_deadlines.take_due_connects(
            now,
            &mut self.peers,
            self.started,
            self.progress_at,
            &mut due,
        );
        let mut after = Vec::new();
        for generation in due {
            if let Some(next) = self.expire_taken_connect(generation, now)? {
                after.push(next);
            }
        }
        // Tests: the index missed none (`PeerDeadlines::take_due_connects`).
        #[cfg(test)]
        self.assert_no_connect_overdue(now);
        self.after_connect_expiry(after)
    }

    /// Tests: no CONNECT is past its budget at `now` once the turn's start
    /// has decided (`expire_overdue_connects`, or a guard that found no
    /// entry due): the index missed none.
    #[cfg(test)]
    fn assert_no_connect_overdue(&self, now: Instant) {
        for &generation in self.peers.keys() {
            assert!(
                !self.connect_overdue_at(generation, now),
                "the CONNECT of connection {} is past its budget after the turn's expiry: \
                 its deadline is missing from the index",
                generation.get()
            );
        }
    }

    /// The decision for the CONNECT of `generation` when its budget has
    /// ended at `now` (`connect_overdue_at`), its first phase: nothing is
    /// read, nothing closed. When no takeover began for it and the broker
    /// can still withdraw it for certain (its password check waiting, a
    /// hold for a policy reload, its Will lookup, its open unplanned in
    /// the lifecycle queue), it is withdrawn and answered busy; any other
    /// is closed without CONNACK, its open reconciled (record 0071), after
    /// what an unread decoded prefix decides. Returns what the second
    /// phase owes it.
    fn expire_taken_connect(
        &mut self,
        generation: ConnectionGeneration,
        now: Instant,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        if !self.connect_overdue_at(generation, now) {
            return Ok(None);
        }
        // A hold ends either way; the incumbent of a takeover begun closes
        // on its own.
        if let Some(connect) = self.reload_release(generation) {
            if !self.takeover_begun(generation) {
                return self.expire_busy(
                    generation,
                    "reload_hold",
                    connect.version,
                    connect.max_packet_size as usize,
                );
            }
        } else if let Some(connect) = self.auth.expire(generation) {
            // The check is cancelled and its source's slot released.
            if !self.end_authenticating(generation) {
                return Ok(None);
            }
            return self.expire_busy(
                generation,
                crate::auth::gate::STAGE_CHECK_DEADLINE,
                connect.version,
                connect.max_packet_size as usize,
            );
        } else if let Some(stage) = self.withdraw_cancellable_attempt(generation) {
            let (version, max_packet) = self
                .peers
                .get(&generation)
                .map_or((codec::Version::default(), usize::MAX), |peer| {
                    (peer.version.unwrap_or_default(), peer.max_packet as usize)
                });
            return self.expire_busy(generation, stage, version, max_packet);
        }
        self.expire_silently(generation)
    }

    /// A withdrawn CONNECT past its budget answered busy (MQTT 5 0x89,
    /// MQTT 3.1.1 return code 3) under the version and maximum packet size
    /// of its CONNECT. Queued, it is scheduled as any closing reply: its
    /// connection is listed for a visit in this turn (`pending_peers`),
    /// which begins its flush and arms its fallback, whether or not
    /// anything else is ready. A refusal over that maximum or that the
    /// output does not take closes the connection in the second phase.
    fn expire_busy(
        &mut self,
        generation: ConnectionGeneration,
        stage: &'static str,
        version: codec::Version,
        max_packet: usize,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.version = Some(version);
        }
        let Some(code) =
            self.connect_refusal_queued(generation, stage, crate::auth::gate::BUSY, max_packet)?
        else {
            return Ok(None);
        };
        self.latch_close_facts(generation, code, None)?;
        Ok(Some(ConnectExpiry {
            generation,
            code,
            after_inputs: false,
        }))
    }

    /// A CONNECT past its budget the broker cannot withdraw (a takeover
    /// begun, or its open planned, with the owner or the writer, or its
    /// answer still inside the broker), its first phase: its Will lookup
    /// and an open of it still local to the coordinator go (a late barrier
    /// answer, the barrier pump and the next plan find nothing of it;
    /// an operation bound to its session request stays, reconciled at the
    /// close), and its close is latched: what an unread decoded prefix
    /// decides (a protocol error, or the client's DISCONNECT with its own
    /// expiry and Will decision), else `connect_deadline`, an end of the
    /// peer's input read before it keeping its own facts. No reply is
    /// written for the prefix: nothing precedes a CONNACK.
    fn expire_silently(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        // The latch lets its CONNECT go everywhere it waits
        // (`abandon_pending_connect`).
        let after_inputs = match self.decoded_prefix_decision(generation) {
            Some((_, decision)) => {
                self.latch_prefix_decision(generation, decision)?;
                true
            }
            None => {
                self.latch_close_facts(generation, "connect_deadline", None)?;
                false
            }
        };
        Ok(Some(ConnectExpiry {
            generation,
            code: "connect_deadline",
            after_inputs,
        }))
    }

    /// The second phase of the expiry of CONNECTs past their budget, once
    /// every one is closing: the closes latched in the first. A close may
    /// drain the inputs: none of them can answer or advance a CONNECT
    /// decided in the first phase.
    fn after_connect_expiry(&mut self, after: Vec<ConnectExpiry>) -> Result<(), Failure> {
        for ConnectExpiry {
            generation,
            code,
            after_inputs,
        } in after
        {
            // As `close_decided` closes after a prefix's decision: the
            // inputs before it are applied first.
            if after_inputs {
                self.drain_inputs()?;
            }
            self.close(generation, code)?;
        }
        Ok(())
    }

    /// At its CONNECT deadline, the attempt of `generation` withdrawn if
    /// the broker can still cancel it for certain, and the stage it was
    /// withdrawn from: waiting for the Will lookup of its Client
    /// Identifier (`will_lookup`), its waiter removed so that a late answer
    /// is ignored; or its open waiting in the lifecycle queue, local to the
    /// coordinator (`open_queued`), removed from it. In both, no closure of
    /// an incumbent began for it and neither the owner nor the writer holds
    /// anything of it. Otherwise (a takeover begun, an open the queue
    /// planned, the owner took or the writer was offered) nothing changes:
    /// `None`, and the connection is closed silently, its open reconciled
    /// (record 0071).
    #[cold]
    #[inline(never)]
    fn withdraw_cancellable_attempt(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<&'static str> {
        if !self.attempt_withdrawable(generation) {
            return None;
        }
        let stage = if self.will_connects.remove(&generation).is_some() {
            "will_lookup"
        } else if self.lifecycle.forget_open_of(generation) {
            "open_queued"
        } else {
            return None;
        };
        self.withdraw_attempt(generation);
        Some(stage)
    }

    /// Whether nothing of the attempt of `generation` is with the owner or
    /// the writer and no takeover began for it: its one session request
    /// unsubmitted, no lifecycle operation of it recorded.
    fn attempt_withdrawable(&self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get(&generation) else {
            return false;
        };
        if peer.connected
            || !peer.pending
            || peer.closing().is_some()
            || self.takeover_begun(generation)
        {
            return false;
        }
        let unsubmitted = self
            .session_requests
            .of(generation)
            .is_some_and(|request| request.operation.is_none());
        unsubmitted && self.owner.lifecycle_op_for_connection(generation).is_none()
    }

    /// Withdraws the attempt of `generation`, out of its stage already.
    fn withdraw_attempt(&mut self, generation: ConnectionGeneration) {
        // Its session request goes with it, before its refusal is queued:
        // a later CONNECT of its Client Identifier, and the choice of an
        // assigned one, no longer wait for this connection's retirement.
        self.session_requests.remove_of(generation);
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.pending = false;
        }
        self.closes_may_settle();
    }

    /// Idempotent takeover close: if `old` is already flushing a terminal
    /// closing frame (`closing().is_some()`), leave that flush intact so a
    /// second overlapping takeover does not try to enqueue onto the sealed
    /// outgoing lane and abort the incumbent's queued `DISCONNECT 0x8e`.
    fn ensure_takeover_closing(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        if self
            .peers
            .get(&old)
            .is_some_and(|peer| peer.closing().is_some())
        {
            return Ok(());
        }
        // What the client sent on it may wait for its transport to read it: the
        // take-over is then decided by a visit of that connection
        // (`peer_deadline_check`), whatever becomes of this CONNECT.
        let until = self.clock_now() + READ_DEFER_STEP;
        if let Some(peer) = self.peers.get_mut(&old) {
            if (peer.cold.as_deref()).is_some_and(|cold| cold.takeover_look.is_some()) {
                return Ok(());
            }
            if peer.io.may_hold_input() {
                peer.cold_mut().takeover_look = Some(until);
                self.peer_deadlines.touch(old);
                self.peer_deadlines
                    .arm(old, peer, self.started, self.progress_at);
                self.no_longer_reads(old);
                return Ok(());
            }
        }
        self.take_over(old)
    }

    /// Takes over the session of `old`, whose transport has read what its client
    /// sent, or had the time to.
    fn take_over(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        // What the old connection sent before the CONNECT precedes it;
        // a DISCONNECT among it ends the connection itself.
        let present = self.peers.contains_key(&old);
        self.apply_framed_before_takeover(old)?;
        if present
            && self
                .peers
                .get(&old)
                .is_none_or(|peer| peer.closing().is_some())
        {
            // A closing reply among those packets (a refused header) was
            // decided in this CONNECT's step: its session clock is
            // latched now, not at the incumbent's next visit.
            return self.settle_takeover_closing(old);
        }
        #[cfg(feature = "model-trace")]
        self.trace_takeover(old, "NewConnect", serde_json::json!({}));
        self.start_takeover(old)
    }
    /// Applies, in their order, the packets of `old` its task had already
    /// framed when a CONNECT of the same client takes its session over:
    /// they precede that CONNECT. A PUBACK retires its delivery; a
    /// DISCONNECT 0x00 cancels the Will (MQTT-3.14.4-3) and closes the
    /// connection itself. The cutoff is what the task framed until now, at
    /// most its input slots: what it frames later is not read, so later
    /// arrivals cannot postpone the takeover, and a delivery they would
    /// have acknowledged is sent again with DUP. The applied packets are a
    /// prefix: it ends at the first one that would wait (a business packet
    /// held for capacity, a publication behind its window, a SUBSCRIBE
    /// being served, a packet other than DISCONNECT without two ordinary
    /// input places), at a transport event, or once the connection closes.
    /// A refused header within the prefix is answered as on the ordinary
    /// path, and the connection closes with its cause.
    #[cold]
    #[inline(never)]
    fn apply_framed_before_takeover(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        fn waits(peer: &Peer) -> bool {
            !peer.connected
                || peer.pending
                || peer.cold.as_deref().is_some_and(|c| {
                    c.closing.is_some()
                        || c.requests.is_some()
                        || c.held_packet.is_some()
                        || c.deferred_publish.is_some()
                        || !c.behind.is_empty()
                })
        }
        let mut framed = VecDeque::new();
        match self.peers.get(&old) {
            Some(peer) if !waits(peer) => loop {
                let room = net::INPUT_SLOTS.saturating_sub(framed.len());
                if room == 0 || peer.io.drain_incoming(&mut framed, room) != net::DrainStatus::More
                {
                    break;
                }
            },
            _ => return Ok(()),
        }
        while let Some(incoming) = framed.pop_front() {
            if self.peers.get(&old).is_none_or(waits) {
                break;
            }
            match incoming {
                net::Incoming::Packet {
                    first,
                    body,
                    observed,
                } => {
                    // A DISCONNECT queues no ordinary input: the end it records
                    // takes the closing lane, as the takeover's own close would.
                    if (first >> 4 != 14 && self.ordinary_room() < 2)
                        || (business_header(first) && self.business_waits(old))
                    {
                        break;
                    }
                    self.progress = self.progress.wrapping_add(1);
                    self.arrived_packet(old, first, body, observed)?;
                }
                // A refused header ends the connection as on the ordinary
                // path, with its own cause and reason code.
                net::Incoming::Refused { code } => {
                    self.progress = self.progress.wrapping_add(1);
                    return self.header_refused(old, code);
                }
                _ => break,
            }
        }
        Ok(())
    }
    /// The owner's close of a connection whose session is taken over
    /// (`CloseReason::SessionTakenOver`): as `Runtime::start_takeover`
    /// closes it, unless its close is decided already.
    fn takeover_close(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        if self
            .peers
            .get(&generation)
            .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        {
            return Ok(());
        }
        self.start_takeover(generation)
    }

    fn start_takeover(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        #[cfg(feature = "mutants")]
        if crate::mutant::taken_over_left_open(old.get()) {
            return Ok(());
        }
        // What the old transport decoded before comes first: its client's
        // DISCONNECT, or a protocol error, decides its close, and the
        // take-over writes no notice then.
        match self.take_up_decoded_prefix(old)? {
            PrefixOutcome::Nothing => {}
            PrefixOutcome::Read => return Ok(()),
            PrefixOutcome::Latched(decision) => {
                self.drain_inputs()?;
                return self.close(old, decision.code());
            }
        }
        // The old transport closes before the new Will/Open can be accepted.
        if let Some(peer) = self.peers.get_mut(&old) {
            let legacy_close = peer.version == Some(codec::Version::V311);
            #[cfg(feature = "mutants")]
            if legacy_close && crate::mutant::active(crate::mutant::Mutant::LegacyTakeoverKeptOpen)
            {
                return Ok(());
            }
            if legacy_close {
                return self.close(old, "session_taken_over");
            }
            let bytes = codec::disconnect_reason(0x8e);
            if peer
                .io
                .try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from(bytes),
                    payload: None,
                    report: net::WriteReport::Complete,
                    live: None,
                })
                .is_ok()
            {
                #[cfg(feature = "mutants")]
                let kept_open = crate::mutant::takeover_kept_open(old.get());
                #[cfg(not(feature = "mutants"))]
                let kept_open = false;
                if !kept_open {
                    peer.set_closing(("session_taken_over", crate::mono::now()));
                }
                self.pending_peers.insert(old);
                self.settle_takeover_closing(old)?;
                #[cfg(feature = "test-hooks")]
                if self.hooks.directory.is_some() {
                    self.events
                        .emit(
                            "takeover_disconnect_queued",
                            json!({"connection": old.get().to_string()}),
                        )
                        .map_err(event_failure)?;
                }
            } else {
                self.close(old, "session_taken_over")?;
            }
        }
        Ok(())
    }
    fn begin_session_open(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.assert_within_budget(generation);
        // A reload that began since its CONNECT was admitted may touch its
        // principal: it waits with the CONNECTs the event holds.
        let Some(connect) = self.reload_rehold(generation, connect) else {
            return Ok(());
        };
        // The session's owner: the principal its CONNECT established
        // (`connect_authorize`); None is the anonymous principal.
        let Some(owner) = self.peers.get(&generation).map(|peer| match &peer.auth {
            security::PeerAuth::Anonymous => None,
            security::PeerAuth::User(name) => Some(name.clone()),
        }) else {
            return Ok(());
        };
        self.queue(Input::OpenSessionWillAt {
            owner,
            now: self.session_now()?,
            connection: generation,
            client_id: connect.client_id,
            clean_start: connect.clean_start,
            expiry: connect.expiry,
            will: connect.will,
        })
    }
    /// A queued open found blocked when it is taken (`takeover_blocked_by`)
    /// waits again as a pending CONNECT: its session request is kept, an
    /// incumbent still open is closed for it, and its Will barrier is sent
    /// again once nothing blocks it. A pending CONNECT is read only for its
    /// Client Identifier, Clean Start, expiry and Will; the rest is the
    /// peer's. Cold: the CONNECT order (`SessionRequests`) leaves nothing
    /// to block an open between its barrier's answer and its step.
    #[cold]
    #[inline(never)]
    fn open_blocked_again(&mut self, open: Input) -> Result<(), Failure> {
        let (connection, client_id, clean_start, expiry, will) = match open {
            Input::OpenSessionWillAt {
                connection,
                client_id,
                clean_start,
                expiry,
                will,
                ..
            } => (connection, client_id, clean_start, expiry, will),
            Input::OpenSessionAt {
                connection,
                client_id,
                clean_start,
                expiry,
                ..
            } => (connection, client_id, clean_start, expiry, None),
            _ => return Err(Failure::plain("open_blocked_again_input")),
        };
        self.assert_within_budget(connection);
        let Some(peer) = self.peers.get(&connection) else {
            return Ok(());
        };
        let connect = codec::Connect {
            version: peer.version.unwrap_or_default(),
            will,
            client_id,
            clean_start,
            expiry,
            keep_alive: peer.keep_alive,
            max_packet_size: peer.max_packet,
            receive_maximum: peer.receive_maximum,
            topic_alias_maximum: 0,
            request_problem_information: true,
            credentials: codec::Credentials::default(),
        };
        // An open a reload under way touches waits with the CONNECTs the
        // event holds.
        let Some(connect) = self.reload_rehold(connection, connect) else {
            return Ok(());
        };
        if self.foreign_session(connection, connect.client_id.as_slice()) {
            return self.refuse_foreign_takeover(connection);
        }
        if let Some(old) = self.live_incumbent(connect.client_id.as_slice(), connection) {
            self.takeover_begun_for(connection);
            self.ensure_takeover_closing(old)?;
        }
        self.will_connects.insert(
            connection,
            PendingWillConnect {
                connect,
                awaiting: false,
                answered: false,
                reported_pending: false,
                retry_at: Some(self.clock_now()),
            },
        );
        Ok(())
    }
    /// When the barrier pump has work for the pending CONNECT of
    /// `connection` (`pump_will_connects`), if it has any: at its retry,
    /// when an incumbent of its session is still open and not yet closing
    /// (the pump closes it for it), or when nothing blocks its takeover and
    /// the writer's control lane did not refuse its barrier at `now`.
    /// Otherwise nothing: what it waits for (an earlier open's answer, the
    /// incumbent's close, a release) wakes the coordinator. So does the end of
    /// the time that an incumbent has to read what its client sent
    /// (`PeerDeadline::Takeover`): until then the pump has nothing to do.
    fn will_connect_due(
        &self,
        connection: ConnectionGeneration,
        pending: &PendingWillConnect,
        now: Instant,
    ) -> Option<Instant> {
        if pending.awaiting {
            return None;
        }
        let retry_at = pending.retry_at?;
        let client = pending.connect.client_id.as_slice();
        if let Some(old) = self.live_incumbent(client, connection) {
            return self
                .peers
                .get(&old)
                .is_some_and(|peer| {
                    let cold = peer.cold.as_deref();
                    peer.closing().is_none() && cold.is_none_or(|c| c.takeover_look.is_none())
                })
                .then_some(retry_at);
        }
        (!(self.will_barrier_blocked && retry_at <= now)
            && self.takeover_blocked_by(client, connection).is_none())
        .then_some(retry_at)
    }
    /// The Will of `client` may have gone, or has its last answer, a refusal
    /// too; or Wills of clients not known here may have gone, if none. The
    /// CONNECTs that wait for it ask the store again. Asked
    /// from time to time instead, as many clients as there are Wills would
    /// give it more questions than Wills.
    fn will_went(&mut self, client: Option<&SharedBytes>) {
        let now = self.clock_now();
        for waiting in self.will_connects.values_mut() {
            if client.is_none_or(|client| *client == waiting.connect.client_id) {
                waiting.retry_at = Some(now);
            }
        }
    }
    /// Sends the Will barriers due whose takeover nothing blocks
    /// (`takeover_blocked_by`), and closes an incumbent still open that a
    /// due one takes over.
    fn pump_will_connects(&mut self) -> Result<(), Failure> {
        if self.will_connects.is_empty() {
            self.will_barrier_blocked = false;
            return Ok(());
        }
        let now = self.clock_now();
        // In their order: a barrier to send, or an incumbent still open to
        // close first.
        let mut ready = Vec::new();
        let mut foreign = Vec::new();
        let mut barriers = 0;
        #[cfg(feature = "mutants")]
        let deviated = crate::mutant::refused_input_read_selected();
        #[cfg(not(feature = "mutants"))]
        let deviated = false;
        for (connection, pending) in &self.will_connects {
            // A closing connection's waiter went at its first terminal
            // decision (`abandon_pending_connect`).
            debug_assert!(
                deviated || !self.peer_closing(*connection),
                "a closing connection's Will waiter is still indexed"
            );
            if pending.awaiting || pending.retry_at.is_none_or(|at| at > now) {
                continue;
            }
            let client = pending.connect.client_id.as_slice();
            if self.foreign_session(*connection, client) {
                foreign.push(*connection);
            } else if let Some(old) = self.live_incumbent(client, *connection) {
                ready.push((*connection, Some(old)));
            } else if barriers < LIFECYCLE_IN_FLIGHT
                && self.takeover_blocked_by(client, *connection).is_none()
            {
                barriers += 1;
                ready.push((*connection, None));
            }
        }
        // The barriers are enqueued without a signal; the writer is
        // signalled once for them on every exit, an error included. A
        // refusal of the lane leaves the barriers due waiting for a place;
        // the closes selected after it still go: a close takes no place in
        // the lane, and the incumbent's due deadline would otherwise turn
        // the coordinator pass after pass.
        self.will_barrier_blocked = false;
        let mut sent = false;
        // Nothing is enqueued yet: a refusal here needs no signal. A
        // refusal or a close below may drain the inputs: each selection is
        // checked again before it is acted on: its waiter still there (a
        // close lets it go).
        for connection in foreign {
            if !self.will_connects.contains_key(&connection) {
                continue;
            }
            self.refuse_foreign_takeover(connection)?;
        }
        let result = 'pump: {
            for (connection, incumbent) in ready {
                if !self
                    .will_connects
                    .get(&connection)
                    .is_some_and(|pending| !pending.awaiting)
                {
                    continue;
                }
                if let Some(old) = incumbent {
                    self.takeover_begun_for(connection);
                    if let Err(failure) = self.ensure_takeover_closing(old) {
                        break 'pump Err(failure);
                    }
                    continue;
                }
                if self.will_barrier_blocked {
                    continue;
                }
                let pending = self
                    .will_connects
                    .get_mut(&connection)
                    .expect("selected pending connect");
                let request = ControlRequest::WillBarrier {
                    connection,
                    client: pending.connect.client_id.clone(),
                };
                match self.writer.try_send_control_quiet(request) {
                    Ok(()) => {
                        pending.awaiting = true;
                        pending.retry_at = None;
                        sent = true;
                        self.progress = self.progress.wrapping_add(1);
                        #[cfg(feature = "model-trace")]
                        self.trace_open_new(connection);
                    }
                    Err(TrySendError::Full(_)) => {
                        self.will_barrier_blocked = true;
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        break 'pump Err(Failure::plain("writer_control_disconnected"));
                    }
                }
            }
            Ok(())
        };
        if sent {
            self.writer.wake_control();
        }
        result
    }
    #[cfg(test)]
    fn packet(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: impl Into<net::FrameBytes>,
    ) -> Result<(), Failure> {
        let observed = self.clock.now();
        self.packet_at(generation, first, body.into(), observed)
    }

    fn authorization_refusal(
        &mut self,
        generation: ConnectionGeneration,
        stage: &'static str,
        before_connack: Option<usize>,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "authorization_refused",
                json!({"connection":generation.get().to_string(),
            "details":{"stage":stage,"reason":0x87}}),
            )
            .map_err(event_failure)?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            let bytes = if before_connack.is_some() {
                Some(
                    codec::session_refusal_for(version, 0x87)
                        .map_err(|_| Failure::plain("connack_authorization_reason"))?,
                )
            } else if version == Version::V5 {
                Some(codec::disconnect_reason(0x87))
            } else {
                None
            };
            if let Some(bytes) = bytes
                && bytes.len() <= before_connack.unwrap_or(peer.max_packet_bytes())
                && peer
                    .io
                    .try_send_outgoing(net::Write {
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        expiry: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                #[cfg(feature = "mutants")]
                let kept_open = before_connack.is_some()
                    && version == Version::V5
                    && crate::mutant::active(crate::mutant::Mutant::AuthorizationRefusalKeptOpen);
                #[cfg(not(feature = "mutants"))]
                let kept_open = false;
                if !kept_open {
                    peer.set_closing(("not_authorized", crate::mono::now()));
                }
                self.pending_peers.insert(generation);
                if !kept_open {
                    self.abandon_pending_connect(generation);
                }
                return Ok(());
            }
        }
        self.close(generation, "not_authorized")
    }

    /// Refuses a CONNECT on its credentials with `reason` (`REFUSAL`, or
    /// `BUSY` for a check that cannot start in time, or 0x83 outside the
    /// profile): the refusal CONNACK, then the close. The journal names the
    /// stage, never a credential.
    fn connect_refusal(
        &mut self,
        generation: ConnectionGeneration,
        stage: &'static str,
        reason: u8,
        max_packet: usize,
    ) -> Result<(), Failure> {
        match self.connect_refusal_queued(generation, stage, reason, max_packet)? {
            None => Ok(()),
            Some(code) => self.close(generation, code),
        }
    }

    /// `connect_refusal` up to its close: `None` when the refusal entered
    /// the connection's output (its closing flush owed), else the code of
    /// the close it owes.
    fn connect_refusal_queued(
        &mut self,
        generation: ConnectionGeneration,
        stage: &'static str,
        reason: u8,
        max_packet: usize,
    ) -> Result<Option<&'static str>, Failure> {
        let (kind, code) = if reason == crate::auth::gate::BUSY {
            ("connect_busy", "server_busy")
        } else {
            ("credentials_refused", "not_authorized")
        };
        self.events
            .emit(
                kind,
                json!({"connection":generation.get().to_string(),
                    "details":{"stage":stage,"reason":reason}}),
            )
            .map_err(event_failure)?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            let bytes = codec::session_refusal_for(version, reason)
                .map_err(|_| Failure::plain("connack_credentials_reason"))?;
            if bytes.len() <= max_packet
                && peer
                    .io
                    .try_send_outgoing(net::Write {
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        expiry: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                peer.set_closing((code, crate::mono::now()));
                self.pending_peers.insert(generation);
                self.abandon_pending_connect(generation);
                return Ok(None);
            }
        }
        Ok(Some(code))
    }

    /// A fixed header the transport refused: the transport reads no
    /// further packet. An MQTT 5 client that holds its CONNACK is told why
    /// before the close. A refused first header names no protocol version
    /// to answer in, and MQTT 3.1.1 has no packet for it.
    fn header_refused(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let (name, reason) = if code == "packet_too_large" {
            ("PacketTooLarge", 0x95u8)
        } else {
            ("MalformedHeader", 0x81u8)
        };
        self.events
            .emit(
                "packet_refused",
                json!({"connection":generation.get().to_string(),
                    "details":{"code":name,"reason":reason}}),
            )
            .map_err(event_failure)?;
        if let Some(p) = self.peers.get_mut(&generation)
            && p.connected
            && p.version == Some(codec::Version::V5)
            && p.closing().is_none()
        {
            let bytes = codec::disconnect_reason(reason);
            let limit = p.max_packet_bytes();
            #[cfg(feature = "mutants")]
            let limit = if crate::mutant::refusal_unbounded() {
                usize::MAX
            } else {
                limit
            };
            if bytes.len() <= limit
                && p.io
                    .try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                p.set_closing((code, crate::mono::now()));
                self.pending_peers.insert(generation);
                self.abandon_pending_connect(generation);
                return Ok(());
            }
        }
        self.close(generation, code)
    }

    /// The deliveries that an acknowledgement read now would name (tests).
    #[cfg(test)]
    fn awaited_acks(&self) -> Vec<(ConnectionKey, OutboundPacketId)> {
        self.peers
            .iter()
            .filter_map(|(&generation, peer)| {
                let session = peer.session?;
                Some(ConnectionKey {
                    session,
                    generation,
                })
            })
            .flat_map(|connection| {
                self.owner
                    .outgoing_packet_ids(connection.session)
                    .filter(move |&packet_id| self.ack_target(connection, packet_id).is_some())
                    .map(move |packet_id| (connection, packet_id))
            })
            .collect()
    }

    /// The delivery that an acknowledgement read now names
    /// (`Owner::sent_ack_target`), unless its frame was given up.
    fn ack_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
    ) -> Option<PubackTarget> {
        let target = self.owner.sent_ack_target(connection, packet_id)?;
        #[cfg(feature = "test-hooks")]
        if self
            .emission_barriers
            .iter()
            .any(|held| held.effect.id() == target.frame)
        {
            return None;
        }
        let unsent_from = self
            .peers
            .get(&connection.generation)?
            .cold
            .as_deref()
            .and_then(|cold| cold.unsent_from);
        unsent_from
            .is_none_or(|first| target.frame.sequence < first)
            .then_some(target)
    }

    fn packet_at(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: impl Into<net::FrameBytes>,
        observed: net::FrameObservation,
    ) -> Result<(), Failure> {
        let mut body = body.into();
        let (has_wire_progress, version, bridge) = match self.peers.get(&generation) {
            Some(peer) => (
                peer.io.has_pending_wire_progress(),
                peer.version,
                peer.bridge,
            ),
            None => {
                if !self.admit_generation(generation)? {
                    return Ok(());
                }
                (false, None, false)
            }
        };
        if has_wire_progress {
            self.wire_progress(generation)?;
        }
        if first >> 4 == 1
            && let Some(version) = version
        {
            #[cfg(feature = "mutants")]
            if crate::mutant::second_connect_ignored(version) {
                return Ok(());
            }
            #[cfg(feature = "mutants")]
            if version == codec::Version::V5
                && crate::mutant::active(crate::mutant::Mutant::SecondConnectAnswered)
                && let Some(p) = self.peers.get_mut(&generation)
                && p.io
                    .try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(vec![0x20, 3, 0, 0, 0]),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                p.set_closing(("second_connect", crate::mono::now()));
                self.pending_peers.insert(generation);
                return Ok(());
            }
            let _ = version;
            return self.close(generation, "second_connect");
        }
        // The Maximum Packet Size of the CONNACK binds every later packet
        // of an MQTT 5 client, not only a PUBLISH whose payload is too
        // large (MQTT-3.2.2-15). The CONNECT came before any announcement.
        if self.limits.settings.packet_too_large(
            version == Some(codec::Version::V5),
            codec::wire_size(body.len()),
        ) {
            return self.header_refused(generation, "packet_too_large");
        }
        // A CONNECT's credentials are read only on a listener that offers
        // them; elsewhere the decoder refuses them as outside the profile.
        // A listener serves the protocol versions of its settings. Only the
        // decoding of a CONNECT reads the two.
        if first >> 4 == 1 {
            codec::offer_credentials(self.credentials_offered(generation));
            codec::serve_versions(self.versions(generation));
            if let Some(peer) = self.peers.get_mut(&generation) {
                peer.bridge = codec::of_a_bridge(&body);
            }
        }
        let mut decoded = match codec::decode_frame(
            version.unwrap_or_default(),
            first,
            &mut body,
            Bounds {
                bridge,
                ..self.bounds()
            },
            Some(&mut self.topic_cache),
        ) {
            Ok(v) => v,
            Err(error) => {
                self.events
                    .emit(
                        "packet_refused",
                        json!({
                            "connection": generation.get().to_string(),
                            "details": {"code": error.code(), "reason": error.reason_code()},
                        }),
                    )
                    .map_err(event_failure)?;
                // Refusal output has the same bounded absolute write path as business frames.
                if let Some(p) = self.peers.get_mut(&generation) {
                    let cap = if p.connected {
                        Some(p.max_packet)
                    } else {
                        error.peer_maximum()
                    };
                    #[cfg(feature = "mutants")]
                    let cap = cap.map(|cap| {
                        if crate::mutant::refusal_unbounded() {
                            u32::MAX
                        } else {
                            cap
                        }
                    });
                    #[cfg(feature = "mutants")]
                    let cap = cap.or_else(|| {
                        (!p.connected)
                            .then(|| crate::mutant::malformed_legacy_connect_cap(first, &body))
                            .flatten()
                    });
                    let response_version = version
                        .or_else(|| {
                            (first >> 4 == 1)
                                .then(|| codec::connect_response_version(&body))
                                .flatten()
                        })
                        .unwrap_or_default();
                    let before_connack = !p.connected;
                    if let Some(cap) = cap
                        && let Some(bytes) =
                            codec::refusal_for(response_version, error, before_connack)
                        && bytes.len() <= cap as usize
                        && p.io
                            .try_send_outgoing(net::Write {
                                expiry: None,
                                correlation: None,
                                bytes: net::FrameBytes::from(bytes),
                                payload: None,
                                report: net::WriteReport::Complete,
                                live: None,
                            })
                            .is_ok()
                    {
                        #[cfg(feature = "mutants")]
                        let kept_open = (!p.connected
                            && crate::mutant::refusal_kept_open(response_version, error.code()))
                            || (p.connected
                                && crate::mutant::connected_refusal_kept_open(
                                    response_version,
                                    error.reason_code(),
                                ));
                        #[cfg(not(feature = "mutants"))]
                        let kept_open = false;
                        if !kept_open {
                            p.set_closing(("packet_refused", crate::mono::now()));
                        }
                        #[cfg(feature = "mutants")]
                        if !p.connected && first >> 4 == 1 {
                            crate::mutant::note_refused_connect(response_version);
                        }
                        self.pending_peers.insert(generation);
                        if !kept_open {
                            self.abandon_pending_connect(generation);
                        }
                        return Ok(());
                    }
                }
                return self.close(generation, "packet_refused");
            }
        };
        if let Some(security) = &self.security {
            let needs_auth = matches!(
                decoded,
                Packet::Core(_) | Packet::TimedPublish { .. } | Packet::Requests(_)
            );
            if needs_auth {
                let Some(principal) = self
                    .peers
                    .get(&generation)
                    .and_then(|peer| peer.io.principal())
                else {
                    return self.close(generation, "tls_principal_missing");
                };
                let policy = &security.policy;
                let refused_stage = match &mut decoded {
                    Packet::Core(InboundPacket::Subscribe {
                        filters, denied, ..
                    }) => {
                        *denied = policy.denied_filters(principal, filters);
                        if *denied != 0 {
                            self.events
                                .emit("authorization_refused", subscribe_denied(generation))
                                .map_err(event_failure)?;
                        }
                        None
                    }
                    Packet::Core(packet) | Packet::TimedPublish { packet, .. } => (!policy
                        .allows_packet(principal, packet))
                    .then_some(if matches!(packet, InboundPacket::Publish { .. }) {
                        "publish"
                    } else {
                        "unsubscribe"
                    }),
                    // The unit requests of a SUBSCRIBE are authorized as they
                    // are served (`serve_requests`).
                    Packet::Requests(requests) => (requests.unsubscribe
                        && !requests
                            .stored(&body)
                            .all(|filter| policy.allows_filter(principal, filter)))
                    .then_some("unsubscribe"),
                    _ => None,
                };
                if let Some(stage) = refused_stage {
                    #[cfg(feature = "mutants")]
                    if stage == "publish"
                        && version == Some(codec::Version::V311)
                        && crate::mutant::active(
                            crate::mutant::Mutant::LegacyUnauthorizedPublishDropped,
                        )
                    {
                        return Ok(());
                    }
                    return self.authorization_refusal(generation, stage, None);
                }
            }
        }
        let decoded = match decoded {
            Packet::TimedPublish {
                mut packet,
                interval,
            } => {
                // This may be older than the reactor's latest clock reading:
                // channel and pending-CONNECT waits consume message lifetime.
                let observed = observed.map_err(|error| Failure::plain(error.code()))?;
                let expiry = MessageExpiry { observed, interval };
                let InboundPacket::Publish {
                    expiry: saved,
                    topic,
                    qos,
                    retain,
                    ..
                } = &mut packet
                else {
                    return Err(Failure::plain("timed_publish_kind"));
                };
                *saved = Some(expiry);
                let topic = std::str::from_utf8(topic.as_slice())
                    .map_err(|_| Failure::plain("invalid_topic"))?;
                self.events
                    .emit_with("message_expiry_received", || {
                        let mut details = json!({
                            "qos": qos.to_wire(),
                            "retain": retain,
                            "interval": interval,
                            "authority": "reader_frame_completion",
                            "logical": observed.logical.to_string(),
                        });
                        crate::events::insert_text(&mut details, "topic", topic);
                        json!({
                            "connection": generation.get().to_string(),
                            "details": details,
                        })
                    })
                    .map_err(event_failure)?;
                self.message_clock_needed = true;
                Packet::Core(packet)
            }
            other => other,
        };
        self.sys.counts.received(&decoded);
        let started = self.started;
        let shards_active = self.shards.is_some();
        let p = self
            .peers
            .get_mut(&generation)
            .ok_or_else(|| Failure::plain("generation_missing"))?;
        if p.keep_alive != 0 && p.io.last_heard().is_none() {
            p.last_packet_ns =
                u64::try_from(crate::mono::since(started).as_nanos()).unwrap_or(u64::MAX);
            self.peer_deadlines.touch(generation);
        }
        match decoded {
            Packet::TimedPublish { .. } => Err(Failure::plain("timed_publish_not_anchored")),
            Packet::Connect(connect) => match self.admit_connect(generation, &connect)? {
                ConnectAdmission::Ready => self.connect(generation, connect),
                // The CONNECT waits for its verdict (`drain_auth_results`).
                ConnectAdmission::Pending => self.wait_for_credentials(generation, connect),
                ConnectAdmission::Answered => Ok(()),
            },
            Packet::Requests(requests) => {
                if !p.connected {
                    return self.close(generation, "packet_before_connack");
                }
                // Known before the first of its requests, which the store keeps.
                if requests.answer_len() > p.max_packet as usize {
                    return self.close(generation, "outgoing_packet_limit");
                }
                if p.cold
                    .as_deref()
                    .is_some_and(|cold| cold.requests.is_some())
                {
                    return Err(Failure::plain("requests_overlap"));
                }
                if !requests.unsubscribe {
                    if shards_active {
                        p.io.owe_suback();
                    }
                    if let Some(session) = p.session {
                        owe_suback(&mut self.owner, self.shards.as_mut(), session, true);
                    }
                }
                // `serve_requests` answers it at once when it refuses each filter.
                let length = p.arrived.take(p.ingress + 1).unwrap_or_default();
                let cold = p.cold_mut();
                cold.requests = Some(Requests {
                    left: requests,
                    body,
                    length,
                    codes: Vec::with_capacity(requests.filters),
                    awaiting: false,
                    denied: false,
                });
                self.pending_peers.insert(generation);
                self.serve_requests(generation)
            }
            Packet::Disconnect {
                expiry,
                publish_will,
            } => {
                if disconnect_expiry_forbidden(p.connect_expiry, expiry) {
                    let bytes = codec::disconnect_reason(0x82);
                    self.events.emit("packet_refused", json!({
                        "connection": generation.get().to_string(),
                        "details": {"code": "SessionExpiryIncreaseForbidden", "reason": 0x82},
                    })).map_err(event_failure)?;
                    if bytes.len() <= p.max_packet_bytes()
                        && p.io
                            .try_send_outgoing(net::Write {
                                expiry: None,
                                correlation: None,
                                bytes: net::FrameBytes::from(bytes),
                                payload: None,
                                report: net::WriteReport::Complete,
                                live: None,
                            })
                            .is_ok()
                    {
                        p.set_closing(("packet_refused", crate::mono::now()));
                        self.pending_peers.insert(generation);
                        self.abandon_pending_connect(generation);
                        return Ok(());
                    }
                    return self.close(generation, "packet_refused");
                }
                self.latch_client_disconnect(generation, expiry, publish_will)?;
                // Earlier decoded packets precede this close in the TCP stream.
                // Apply their facts while this generation is authoritative;
                // accepted durable work then outlives its transport.
                self.drain_inputs()?;
                self.close(generation, "client_disconnect")
            }
            Packet::Core(packet) => {
                if !p.connected {
                    return self.close(generation, "packet_before_connack");
                }
                if shards_active && matches!(packet, InboundPacket::Subscribe { .. }) {
                    p.io.owe_suback();
                }
                p.ingress = p
                    .ingress
                    .checked_add(1)
                    .ok_or_else(|| Failure::plain("ingress_exhausted"))?;
                let ingress_order = p.ingress;
                let peer_session = p.session;
                #[cfg(feature = "test-hooks")]
                if MUTANT_QOS0_ACCOUNTING
                    && matches!(
                        &packet,
                        InboundPacket::Publish {
                            qos: mqttiumd_contract::packet::Qos::AtMostOnce,
                            ..
                        }
                    )
                {
                    let charged = p
                        .receiving_mut()
                        .publish_qos(
                            65535,
                            ingress_order,
                            mqttiumd_contract::packet::Qos::AtLeastOnce,
                        )
                        .is_ok();
                    self.events
                        .emit(
                            "qos0_receive_credit",
                            json!({
                                "connection": generation.get().to_string(),
                                "details": {"charged": charged, "wrong_qos": 1},
                            }),
                        )
                        .map_err(event_failure)?;
                }
                if let InboundPacket::Publish { qos, payload, .. } = &packet
                    && let Some(limit) = self.limits.settings.message_size_limit
                    && payload.len() as u64 > u64::from(limit)
                {
                    // The owner refuses it for its size (`publish_refusal`).
                    // A client of MQTT 3.1.1 is not told: the journal is.
                    self.events
                        .counted(&self.local_tallies)
                        .emit_with("publish_refused", || {
                            json!({
                                "connection": generation.get().to_string(),
                                "details": {
                                    "cause": "message_size_limit",
                                    "qos": qos.to_wire(),
                                    "payload_bytes": payload.len().to_string(),
                                    "limit_bytes": limit.to_string(),
                                },
                            })
                        })
                        .map_err(event_failure)?;
                }
                if let InboundPacket::Publish {
                    packet_id: Some(id),
                    qos,
                    dup,
                    ..
                } = &packet
                {
                    let pid = id.get();
                    let wire_qos = qos.to_wire();
                    let dup = *dup;
                    self.events
                        .counted(&self.local_tallies)
                        .emit_with("publish_validated", || {
                            json!({
                                "connection": generation.get().to_string(),
                                "details": {
                                    "packet_id": pid,
                                    "qos": wire_qos,
                                    "dup": dup,
                                    "publish_order": ingress_order.to_string(),
                                },
                            })
                        })
                        .map_err(event_failure)?;
                }
                if let InboundPacket::Publish {
                    packet_id: Some(id),
                    qos,
                    ..
                } = &packet
                    && p.receiving_mut()
                        .publish_qos(id.get(), ingress_order, *qos)
                        .is_err()
                {
                    let id_raw = id.get();
                    let qos_val = *qos;
                    if p.io.has_pending_written() {
                        // A failure of the transport does not overtake the
                        // packets it decoded before: the visit closes on it
                        // once those read with this one are applied.
                        if let Some(code) = self.collect_written(generation)? {
                            if let Some(peer) = self.peers.get_mut(&generation) {
                                peer.cold_mut().write_failure.get_or_insert(code);
                            }
                            self.pending_peers.insert(generation);
                        }
                        if self.peers.get_mut(&generation).is_some_and(|peer| {
                            peer.receiving_mut()
                                .publish_qos(id_raw, ingress_order, qos_val)
                                .is_ok()
                        }) {
                            return self.queue(Input::Packet {
                                connection: generation,
                                ingress_order,
                                packet,
                            });
                        }
                    }
                    let answer_leaves = self.window_releases(generation).next().is_some();
                    let Some(p) = self.peers.get_mut(&generation) else {
                        return Ok(());
                    };
                    // The publication waits while a place comes free without
                    // the client, so the broker never has more of them than
                    // the Receive Maximum. Once every place waits for a
                    // PUBREL, one more is a violation of MQTT 5. MQTT 3.1.1
                    // announces no maximum: there it is pressure, and the
                    // PUBREL is looked for behind it (record 0060).
                    if answer_leaves
                        || p.version == Some(codec::Version::V311)
                        || p.receiving
                            .as_ref()
                            .is_some_and(|window| window.frees_a_place())
                    {
                        let cold = p.cold_mut();
                        if cold.deferred_publish.is_some() {
                            return Err(Failure::plain("deferred_publish_overlap"));
                        }
                        cold.deferred_publish = Some(DeferredPublish {
                            packet,
                            ingress_order,
                        });
                        self.pending_peers.insert(generation);
                        self.events
                            .emit(
                                "publish_waiting_wire",
                                json!({
                                    "connection": generation.get().to_string(),
                                    "details": {"publish_order": ingress_order.to_string()},
                                }),
                            )
                            .map_err(event_failure)?;
                        return Ok(());
                    }
                    return self.refuse_receive_maximum(generation);
                }
                if let InboundPacket::Pubrel { packet_id } = &packet
                    && let Some(window) = p.receiving.as_mut()
                {
                    window.pubrel_observed(packet_id.get());
                }
                if let InboundPacket::Puback { packet_id, reason } = packet {
                    // The durable identity belongs to this transport's
                    // confirmed CONNECT. A takeover may already have moved
                    // owner authority while its old Close effect is blocked.
                    // Preserve the original key, never retarget or fail other
                    // connections merely because this generation is stale.
                    let session =
                        peer_session.ok_or_else(|| Failure::plain("puback_session_unconfirmed"))?;
                    let connection = ConnectionKey {
                        session,
                        generation,
                    };
                    // This is the authoritative observation boundary: decoded
                    // bytes have left the reader channel, but this input has
                    // not entered either owner queue. Missing means finalNone.
                    let target = self.ack_target(connection, packet_id);
                    self.puback_observation = self
                        .puback_observation
                        .checked_add(1)
                        .ok_or_else(|| Failure::plain("puback_observation_exhausted"))?;
                    let observation = self.puback_observation;
                    self.counted()
                        .emit_with("puback_observed", || {
                            puback_fields(
                                connection,
                                packet_id,
                                reason,
                                target,
                                Some(observation),
                                "observed",
                            )
                        })
                        .map_err(event_failure)?;
                    #[cfg(feature = "test-hooks")]
                    if self.hooks.directory.as_ref().is_some_and(|dir| {
                        consume_control(&dir.join("copy-next-puback-observation"))
                    }) {
                        let copied = CopiedPuback {
                            connection,
                            packet_id,
                            reason,
                            target,
                            observation: self.puback_observation,
                        };
                        self.events
                            .emit("puback_observation_copied", copied.fields("copied"))
                            .map_err(event_failure)?;
                        self.copied_puback = Some(copied);
                    }
                    return self.queue(Input::ObservedPuback {
                        connection,
                        packet_id,
                        reason,
                        target,
                    });
                }
                if let InboundPacket::Qos2Ack {
                    kind,
                    packet_id,
                    reason,
                } = packet
                {
                    let session = peer_session
                        .ok_or_else(|| Failure::plain("qos2_ack_session_unconfirmed"))?;
                    let connection = ConnectionKey {
                        session,
                        generation,
                    };
                    let target = self.ack_target(connection, packet_id);
                    return self.queue(Input::ObservedQos2Ack {
                        connection,
                        kind,
                        packet_id,
                        reason,
                        target,
                    });
                }
                self.queue(Input::Packet {
                    connection: generation,
                    ingress_order,
                    packet,
                })
            }
        }
    }
    fn admit_generation(&self, generation: ConnectionGeneration) -> Result<bool, Failure> {
        if self.peers.contains_key(&generation) {
            return Ok(true);
        }
        #[cfg(feature = "test-hooks")]
        if MUTANT_ALLOW_STALE {
            self.events
                .emit(
                    "stale_generation_accepted",
                    json!({"connection":generation.get().to_string()}),
                )
                .map_err(event_failure)?;
            return Ok(true);
        }
        self.events
            .emit(
                "stale_generation_ignored",
                json!({"connection":generation.get().to_string()}),
            )
            .map_err(event_failure)?;
        Ok(false)
    }
    fn connections(&mut self) -> Result<(), Failure> {
        self.connections_at(crate::mono::now())
    }
    fn connections_at(&mut self, now: Instant) -> Result<(), Failure> {
        self.pump_will_connects()?;
        let mut keys = std::mem::take(&mut self.peer_keys);
        keys.clear();
        let now_ns = self.elapsed_ns(now);
        self.ready_peers.drain_into(&mut self.ready_raw);
        keys.extend(self.pending_peers.iter().copied());
        keys.extend(self.ready_raw.drain(..).map(ConnectionGeneration::new));
        #[cfg(test)]
        for (&generation, peer) in self.peers.iter() {
            if peer.io.uses_std_channel() {
                keys.push(generation);
            }
        }
        // An idle connection is visited only when one of its deadlines is
        // due: the cost does not grow with the idle connections.
        self.peer_deadlines.take_due(
            now,
            &mut self.peers,
            self.started,
            self.progress_at,
            &mut keys,
        );
        if keys.len() > 1 {
            keys.sort_unstable();
            keys.dedup();
        }
        let active_peer_count = keys.len();
        let max_non_ack_per_peer = if active_peer_count > 16 {
            (512 / active_peer_count).clamp(16, 32)
        } else {
            32
        };
        let mut cursor_start = 0usize;
        if !keys.is_empty() {
            cursor_start = self.peer_cursor % keys.len();
            keys.rotate_left(cursor_start);
            self.peer_cursor = cursor_start + 1;
        }
        let mut starved_offset: Option<usize> = None;
        let result = (|| -> Result<(), Failure> {
            for (peer_offset, &generation) in keys.iter().enumerate() {
                self.peer_deadlines.touch(generation);
                let (
                    active,
                    needs_deadline_check,
                    deadline_due,
                    is_retiring,
                    tls,
                    has_wire_progress,
                    has_written,
                    has_cold,
                ) = match self.peers.get_mut(&generation) {
                    Some(peer) => {
                        let deadline_due = std::mem::take(&mut peer.deadline_due);
                        let io_active = peer.io.take_activity();
                        let cold = peer.cold.as_deref();
                        let state_active = io_active || cold.is_some_and(PeerCold::state_active);
                        let needs_deadline = deadline_due
                            || peer.pending
                            || !peer.connected
                            || cold.is_some_and(|c| {
                                c.closing.is_some()
                                    || c.capacity_wait.is_some()
                                    || c.takeover_look.is_some()
                            });
                        (
                            state_active,
                            needs_deadline,
                            deadline_due,
                            cold.and_then(|c| c.retire_code),
                            peer.io.is_tls(),
                            peer.io.has_pending_wire_progress(),
                            peer.io.has_pending_written(),
                            cold.is_some(),
                        )
                    }
                    None => {
                        if !self.pending_peers.is_empty() {
                            self.pending_peers.remove(&generation);
                        }
                        continue;
                    }
                };
                if !active && !needs_deadline_check {
                    // Whatever cleared its work since it was listed (a
                    // credit wait another visit's drain applied) may leave
                    // a deadline owed again: its idle shrink.
                    if let Some(peer) = self.peers.get_mut(&generation) {
                        self.peer_deadlines
                            .arm(generation, peer, self.started, self.progress_at);
                    }
                    if !self.pending_peers.is_empty() {
                        self.pending_peers.remove(&generation);
                    }
                    continue;
                }
                if let Some(code) = is_retiring {
                    // Visited until it is gone, also from its deadline; an
                    // end that waits in the line takes it out again
                    // (`end_waits`).
                    self.pending_peers.insert(generation);
                    self.step_retiring(generation, code)?;
                    continue;
                }
                let mut drained_incoming = true;
                if active {
                    let mut tls_close = None;
                    let mut write_close = None;
                    let mut input_ended = false;
                    if has_wire_progress {
                        self.wire_progress(generation)?;
                    }
                    self.output_passed(generation)?;
                    if has_written && let Some(code) = self.collect_written(generation)? {
                        write_close = Some(code);
                    }
                    let backpressured = if has_cold {
                        match self.cold_peer_prelude(generation)? {
                            Some(backpressured) => backpressured,
                            None => continue,
                        }
                    } else {
                        false
                    };
                    drained_incoming = false;
                    if !backpressured
                        && self.ordinary_room() >= 2
                        && let Some(mut ingress) = self
                            .peers
                            .get(&generation)
                            .filter(|peer| {
                                peer.connected
                                    && !peer.pending
                                    && peer.cold.is_none()
                                    && peer.io.has_pending_incoming()
                            })
                            .and_then(|peer| peer.io.incoming_batch())
                    {
                        // Cap non-ACK ingress packets at 32 per peer per turn so
                        // one publisher cannot monopolize the lane, while allowing
                        // credit-releasing ACKs (PUBACK/PUBREC/PUBREL/PUBCOMP) to
                        // drain up to 256 per turn so a fan-in subscriber keeps up
                        // with many publishers inside one group commit.
                        let mut batch = std::mem::take(&mut self.scratch_incoming);
                        batch.clear();
                        let mut hit_terminal = false;
                        let mut restored = false;
                        let mut status = net::DrainStatus::Empty;
                        let mut total_drained = 0usize;
                        let mut non_ack_drained = 0usize;
                        let mut saw_ack = false;
                        // The packets of this visit answered with a frame,
                        // and the room of the output once asked.
                        let mut answers = 0usize;
                        let mut output_room = None;
                        let max_non_ack = max_non_ack_per_peer;
                        const MAX_TOTAL_FAST: usize = 256;
                        loop {
                            let room = self.ordinary_room().saturating_sub(1);
                            if room == 0 {
                                starved_offset.get_or_insert(peer_offset);
                                break;
                            }
                            if total_drained >= MAX_TOTAL_FAST || non_ack_drained >= max_non_ack {
                                break;
                            }
                            let cap = if saw_ack {
                                32
                            } else {
                                (max_non_ack - non_ack_drained).min(32)
                            };
                            let chunk = cap.min(room).min(MAX_TOTAL_FAST - total_drained);
                            status = ingress.take(&mut batch, chunk);
                            if batch.is_empty() {
                                break;
                            }
                            let mut stopped_early = false;
                            while let Some(incoming) = batch.pop_front() {
                                self.progress = self.progress.wrapping_add(1);
                                if self.ordinary_room() < 2 {
                                    starved_offset.get_or_insert(peer_offset);
                                    batch.push_front(incoming);
                                    stopped_early = true;
                                    break;
                                }
                                if let net::Incoming::Packet { first, .. } = &incoming
                                    && !matches!(first >> 4, 4..=7)
                                    && non_ack_drained >= max_non_ack
                                {
                                    batch.push_front(incoming);
                                    stopped_early = true;
                                    break;
                                }
                                let business_waits = self.business_waits(generation);
                                let (stop, peer_pending, has_deferred) =
                                    match self.peers.get(&generation) {
                                        Some(p) => {
                                            let c = p.cold.as_deref();
                                            (
                                                c.is_some_and(|c| {
                                                    #[cfg(feature = "mutants")]
                                                    if c.closing.is_some()
                                                        && !p.connected
                                                        && crate::mutant::refused_input_read()
                                                    {
                                                        return c.requests.is_some();
                                                    }
                                                    c.closing.is_some() || c.requests.is_some()
                                                }),
                                                p.pending,
                                                c.is_some_and(|c| c.deferred_publish.is_some()),
                                            )
                                        }
                                        None => (true, false, false),
                                    };
                                if stop {
                                    batch.push_front(incoming);
                                    stopped_early = true;
                                    break;
                                }
                                total_drained += 1;
                                match incoming {
                                    net::Incoming::Authenticated { since, elapsed } => {
                                        non_ack_drained += 1;
                                        self.authenticated(generation, since, elapsed)?;
                                    }
                                    net::Incoming::Packet {
                                        first,
                                        body,
                                        observed,
                                    } => {
                                        if matches!(first >> 4, 4..=7) {
                                            saw_ack = true;
                                        } else {
                                            non_ack_drained += 1;
                                        }
                                        if first >> 4 != 14 && peer_pending {
                                            if let Some(peer) = self.peers.get_mut(&generation) {
                                                peer.cold_mut().held_packet =
                                                    Some((first, body, observed));
                                            }
                                            stopped_early = true;
                                            break;
                                        }
                                        // A PUBREL meets the packets kept
                                        // behind the waiting publication: one
                                        // that ends the connection is read
                                        // now, whatever the PUBREL's identifier.
                                        if has_deferred
                                            && first >> 4 == 6
                                            && let Some((at, decision)) =
                                                self.blocking_decision(generation)
                                        {
                                            hit_terminal = true;
                                            self.close_on_blocking_decision(
                                                generation, at, decision,
                                            )?;
                                            stopped_early = true;
                                            break;
                                        }
                                        if has_deferred
                                            && let Some(peer) = self.peers.get_mut(&generation)
                                            && !peer.overtakes_deferred(first, &body)
                                        {
                                            match peer.keep_behind((first, body, observed)) {
                                                Ok(()) => continue,
                                                Err(packet) => {
                                                    peer.cold_mut().held_packet = Some(packet);
                                                    stopped_early = true;
                                                    break;
                                                }
                                            }
                                        }
                                        if business_waits
                                            && business_header(first)
                                            && let Some(peer) = self.peers.get_mut(&generation)
                                        {
                                            peer.cold_mut().held_packet =
                                                Some((first, body, observed));
                                            stopped_early = true;
                                            break;
                                        }
                                        if self.answer_held(
                                            generation,
                                            first,
                                            answers,
                                            &mut output_room,
                                        ) && let Some(peer) = self.peers.get_mut(&generation)
                                        {
                                            peer.cold_mut().held_packet =
                                                Some((first, body, observed));
                                            stopped_early = true;
                                            break;
                                        }
                                        answers += usize::from(Self::answered_with_frame(first));
                                        self.arrived_packet(generation, first, body, observed)?;
                                    }
                                    net::Incoming::Refused { code } => {
                                        hit_terminal = true;
                                        self.header_refused(generation, code)?;
                                        stopped_early = true;
                                        break;
                                    }
                                    net::Incoming::InputEnded { code } => {
                                        hit_terminal = true;
                                        self.on_input_ended(generation, code)?;
                                        stopped_early = true;
                                        break;
                                    }
                                    net::Incoming::Closed { code } => {
                                        hit_terminal = true;
                                        if tls {
                                            input_ended = true;
                                            tls_close = Some(code);
                                            stopped_early = true;
                                            break;
                                        }
                                        self.end_begins(generation);
                                        self.drain_inputs()?;
                                        self.close_at_transport_end(generation, code)?;
                                        stopped_early = true;
                                        break;
                                    }
                                }
                            }
                            restored = !batch.is_empty();
                            ingress.finish(&mut batch);
                            if stopped_early || status != net::DrainStatus::More {
                                break;
                            }
                        }
                        if !restored && !hit_terminal {
                            match status {
                                net::DrainStatus::Empty => {
                                    drained_incoming = true;
                                }
                                net::DrainStatus::Disconnected => {
                                    drained_incoming = true;
                                    let code = self
                                        .peers
                                        .get(&generation)
                                        .and_then(|p| p.io.terminal_reason())
                                        .unwrap_or("reader_closed");
                                    if tls {
                                        input_ended = true;
                                        tls_close = Some(code);
                                    } else {
                                        self.end_begins(generation);
                                        self.drain_inputs()?;
                                        self.close_at_transport_end(generation, code)?;
                                    }
                                }
                                net::DrainStatus::More => {}
                            }
                        }
                        self.scratch_incoming = batch;
                    } else {
                        let mut one = std::mem::take(&mut self.scratch_incoming);
                        one.clear();
                        let mut answers = 0usize;
                        let mut output_room = None;
                        for _ in 0..max_non_ack_per_peer {
                            // A CONNECT can use one slot now and reserve one for Open.
                            // Leave the bytes with their socket reader until both fit.
                            // Behind a blocked output, the end of the input or a
                            // DISCONNECT is taken if it is next; any other packet is
                            // kept, and has its limit.
                            if backpressured
                                && !self.peers.get(&generation).is_some_and(Peer::may_reach_end)
                            {
                                break;
                            }
                            if self.ordinary_room() < 2 {
                                starved_offset.get_or_insert(peer_offset);
                                break;
                            }
                            let business_waits = self.business_waits(generation);
                            // A packet that was kept behind a publication is
                            // older than the held packet and than the lane.
                            let mut from_behind = false;
                            let incoming = match self.peers.get_mut(&generation) {
                                Some(p)
                                    if p.cold.as_deref().is_some_and(|c| {
                                        #[cfg(feature = "mutants")]
                                        if c.closing.is_some()
                                            && !p.connected
                                            && crate::mutant::refused_input_read()
                                        {
                                            return c.requests.is_some();
                                        }
                                        c.closing.is_some() || c.requests.is_some()
                                    }) =>
                                {
                                    break;
                                }
                                Some(p)
                                    if p.input_held()
                                        && p.cold
                                            .as_deref()
                                            .is_some_and(|c| c.held_packet.is_some()) =>
                                {
                                    break;
                                }
                                Some(p)
                                    if p.cold.as_deref().is_some_and(|c| {
                                        c.deferred_publish.is_none() && !c.behind.is_empty()
                                    }) =>
                                {
                                    let cold = p.cold.as_mut().expect("checked cold");
                                    if business_waits
                                        && cold
                                            .behind
                                            .front()
                                            .is_some_and(|(first, ..)| business_header(*first))
                                    {
                                        break;
                                    }
                                    let (first, body, observed) =
                                        cold.behind.pop_front().expect("checked packet behind");
                                    p.gc_cold();
                                    from_behind = true;
                                    Ok(net::Incoming::Packet {
                                        first,
                                        body,
                                        observed,
                                    })
                                }
                                Some(p)
                                    if business_waits
                                        && p.cold.as_deref().is_some_and(|c| {
                                            c.deferred_publish.is_none()
                                                && c.held_packet.as_ref().is_some_and(
                                                    |(first, ..)| business_header(*first),
                                                )
                                        }) =>
                                {
                                    break;
                                }
                                Some(p) => {
                                    let held = p.cold.as_mut().and_then(|c| c.held_packet.take());
                                    if held.is_some() {
                                        p.gc_cold();
                                    }
                                    match held {
                                        Some((first, body, observed)) => {
                                            Ok(net::Incoming::Packet {
                                                first,
                                                body,
                                                observed,
                                            })
                                        }
                                        None if !p.io.has_pending_incoming() => {
                                            drained_incoming = true;
                                            break;
                                        }
                                        None => {
                                            one.clear();
                                            let status = p.io.drain_incoming(&mut one, 1);
                                            if let Some(pkt) = one.pop_front() {
                                                Ok(pkt)
                                            } else if status == net::DrainStatus::Disconnected {
                                                Err(TryRecvError::Disconnected)
                                            } else {
                                                Err(TryRecvError::Empty)
                                            }
                                        }
                                    }
                                }
                                None => break,
                            };
                            if incoming.is_ok() {
                                self.progress = self.progress.wrapping_add(1);
                            }
                            match incoming {
                                Ok(net::Incoming::Authenticated { since, elapsed }) => {
                                    self.authenticated(generation, since, elapsed)?;
                                }
                                Ok(net::Incoming::Packet {
                                    first,
                                    body,
                                    observed,
                                }) => {
                                    if let Some(cold) = self
                                        .peers
                                        .get_mut(&generation)
                                        .and_then(|peer| peer.cold.as_deref_mut())
                                        && cold.gives_up(first)
                                    {
                                        cold.note_not_taken(first);
                                        continue;
                                    }
                                    if backpressured
                                        && first >> 4 != 14
                                        && let Some(peer) = self.peers.get_mut(&generation)
                                    {
                                        peer.cold_mut().held_packet = Some((first, body, observed));
                                        break;
                                    }
                                    #[cfg(feature = "mutants")]
                                    if first >> 4 == 12
                                        && let Some(p) =
                                            self.peers.get(&generation).filter(|p| p.pending)
                                        && crate::mutant::active(
                                            crate::mutant::Mutant::PingreqBeforeConnack,
                                        )
                                    {
                                        // A PINGREQ read while the session opens is
                                        // answered at once, ahead of the CONNACK.
                                        let _ = p.io.try_send_outgoing(net::Write {
                                            expiry: None,
                                            correlation: None,
                                            bytes: net::FrameBytes::from(vec![0xd0, 0]),
                                            payload: None,
                                            report: net::WriteReport::None,
                                            live: None,
                                        });
                                        continue;
                                    }
                                    #[cfg(feature = "mutants")]
                                    if first >> 4 == 8
                                        && let Some(p) =
                                            self.peers.get(&generation).filter(|p| p.pending)
                                        && crate::mutant::active(
                                            crate::mutant::Mutant::DisconnectBeforeConnack,
                                        )
                                    {
                                        // A SUBSCRIBE read while the session opens is refused
                                        // by DISCONNECT 0x81 at once, ahead of the CONNACK.
                                        let _ = p.io.try_send_outgoing(net::Write {
                                            expiry: None,
                                            correlation: None,
                                            bytes: net::FrameBytes::from(vec![0xe0, 2, 0x81, 0]),
                                            payload: None,
                                            report: net::WriteReport::None,
                                            live: None,
                                        });
                                        continue;
                                    }
                                    let held = first >> 4 != 14
                                        && self
                                            .peers
                                            .get(&generation)
                                            .is_some_and(Peer::input_held);
                                    if held {
                                        self.peers
                                            .get_mut(&generation)
                                            .expect("checked peer")
                                            .cold_mut()
                                            .held_packet = Some((first, body, observed));
                                        break;
                                    }
                                    // A publication waits for a slot of the window.
                                    // The PUBREL of another exchange goes ahead: it
                                    // frees a slot. Every other packet waits behind
                                    // it, in order. Retain the first packet that
                                    // does not fit for the local-progress check.
                                    // A PUBREL first meets the packets kept
                                    // behind: one that ends the connection
                                    // is read now, whatever its identifier.
                                    if first >> 4 == 6
                                        && self
                                            .peers
                                            .get(&generation)
                                            .is_some_and(|peer| peer.deferred_publish().is_some())
                                        && let Some((at, decision)) =
                                            self.blocking_decision(generation)
                                    {
                                        self.close_on_blocking_decision(generation, at, decision)?;
                                        break;
                                    }
                                    if let Some(peer) = self.peers.get_mut(&generation)
                                        && peer.deferred_publish().is_some()
                                        && !peer.overtakes_deferred(first, &body)
                                    {
                                        match peer.keep_behind((first, body, observed)) {
                                            Ok(()) => continue,
                                            Err(packet) => {
                                                peer.cold_mut().held_packet = Some(packet);
                                                break;
                                            }
                                        }
                                    }
                                    // It was taken from the lane to learn what it is;
                                    // it goes no further for now (record 0046).
                                    if business_waits
                                        && business_header(first)
                                        && let Some(peer) = self.peers.get_mut(&generation)
                                    {
                                        let cold = peer.cold_mut();
                                        if from_behind {
                                            cold.behind.put_back((first, body, observed));
                                        } else {
                                            cold.held_packet = Some((first, body, observed));
                                        }
                                        break;
                                    }
                                    if self.answer_held(
                                        generation,
                                        first,
                                        answers,
                                        &mut output_room,
                                    ) && let Some(peer) = self.peers.get_mut(&generation)
                                    {
                                        let cold = peer.cold_mut();
                                        if from_behind {
                                            cold.behind.put_back((first, body, observed));
                                        } else {
                                            cold.held_packet = Some((first, body, observed));
                                        }
                                        break;
                                    }
                                    answers += usize::from(Self::answered_with_frame(first));
                                    self.note_end_progress(generation);
                                    self.arrived_packet(generation, first, body, observed)?
                                }
                                Ok(net::Incoming::Refused { code }) => {
                                    self.header_refused(generation, code)?;
                                    break;
                                }
                                Ok(net::Incoming::InputEnded { code }) => {
                                    self.on_input_ended(generation, code)?;
                                    break;
                                }
                                Ok(net::Incoming::Closed { code }) => {
                                    if tls {
                                        input_ended = true;
                                        tls_close = Some(code);
                                        break;
                                    }
                                    self.end_begins(generation);
                                    self.drain_inputs()?;
                                    self.close_at_transport_end(generation, code)?;
                                    break;
                                }
                                Err(TryRecvError::Empty) => {
                                    drained_incoming = true;
                                    break;
                                }
                                Err(TryRecvError::Disconnected) => {
                                    drained_incoming = true;
                                    let code = self
                                        .peers
                                        .get(&generation)
                                        .and_then(|p| p.io.terminal_reason())
                                        .unwrap_or("reader_closed");
                                    if tls {
                                        input_ended = true;
                                        tls_close = Some(code);
                                        break;
                                    }
                                    self.end_begins(generation);
                                    self.drain_inputs()?;
                                    self.close_at_transport_end(generation, code)?;
                                    break;
                                }
                            }
                        }
                        self.scratch_incoming = one;
                    }
                    if self
                        .peers
                        .get(&generation)
                        .is_some_and(|peer| peer.io.has_pending_written())
                        && let Some(code) = self.collect_written(generation)?
                    {
                        write_close.get_or_insert(code);
                    }
                    // A closing reply the packets just read queued
                    // (`Peer::set_closing`) begins its flush in this step.
                    let (unsettled, flushing, holds) = self
                        .peers
                        .get(&generation)
                        .and_then(|peer| peer.cold.as_deref())
                        .map_or((false, false, false), |cold| match cold.closing {
                            Some(facts) => (
                                facts.observed_at.is_none(),
                                cold.flush_target.is_some(),
                                false,
                            ),
                            None => (
                                false,
                                false,
                                cold.end_wait.is_some() || cold.holds_packets(),
                            ),
                        });
                    if unsettled {
                        self.settle_closing(generation)?;
                    }
                    if let Some(code) = self
                        .peers
                        .get_mut(&generation)
                        .and_then(|peer| peer.cold.as_deref_mut())
                        .and_then(|cold| cold.write_failure.take())
                    {
                        write_close.get_or_insert(code);
                    }
                    if let Some(code) = write_close {
                        if tls {
                            tls_close.get_or_insert(code);
                        } else {
                            self.close_at_transport_end(generation, code)?;
                        }
                    }
                    // The closing flush is done once the transport's
                    // watermark reaches its target: the retirement begins,
                    // on TLS once the frame facts before it are applied.
                    if (unsettled || flushing)
                        && let Some(code) = self.peers.get(&generation).and_then(|peer| {
                            let cold = peer.cold.as_deref()?;
                            let target = cold.flush_target?;
                            (cold.retire_code.is_none() && peer.io.flush_complete(target))
                                .then(|| peer.closing().map_or("closing_flushed", |(code, _)| code))
                        })
                    {
                        if tls {
                            tls_close.get_or_insert(code);
                        } else {
                            self.close(generation, code)?;
                        }
                    }
                    if holds {
                        self.input_end_turn(generation)?;
                    }
                    // A TLS write terminal can precede a decoded normal DISCONNECT.
                    // Defer this close until the ordered input terminal. Keep running
                    // connection deadlines while earlier input is held behind Open.
                    if let Some(code) = tls_close
                        && (input_ended
                            || self
                                .peers
                                .get(&generation)
                                .is_some_and(|peer| peer.closing().is_some()))
                    {
                        self.take_up_before_transport_end(generation)?;
                        self.end_begins(generation);
                        // The two queue observations may race even though they come
                        // from one TLS task. Apply the frame facts while the exact
                        // generation still owns its exchange.
                        self.drain_inputs()?;
                        if self.terminal_inputs_of(generation)
                            && let Some(facts) = self.latch_close_facts(generation, code, None)?
                        {
                            let since = facts.decided;
                            let cold = self
                                .peers
                                .get_mut(&generation)
                                .expect("live peer")
                                .cold_mut();
                            if peer_deadlines::end_instant(
                                since,
                                peer_deadlines::TLS_TERMINAL_GRACE,
                                false,
                            )
                            .is_some_and(|at| now < at)
                            {
                                cold.tls_grace = true;
                                #[cfg(test)]
                                {
                                    cold.grace_entered = true;
                                }
                                self.pending_peers.insert(generation);
                                continue;
                            }
                        }
                        self.close(generation, code)?;
                    }
                }
                self.settle_input(generation);
                if needs_deadline_check {
                    self.peer_deadline_check(generation, now, deadline_due, active)?;
                }
                match self.peers.get_mut(&generation) {
                    Some(peer) => {
                        if active {
                            peer.active_ns = now_ns;
                            // Something to shrink: a queue above its idle
                            // capacity, or a receive window to drop.
                            if peer.io.queues_grown() || peer.receiving.is_some() {
                                peer.shrink_listed = true;
                            }
                        }
                        self.peer_deadlines
                            .arm(generation, peer, self.started, self.progress_at);
                        let left = peer.needs_poll() || !drained_incoming || peer.io.has_pending();
                        let in_line = peer.cold.as_deref().is_some_and(PeerCold::waits_in_line);
                        if left && !(in_line && self.rests_in_line(generation)) {
                            self.pending_peers.insert(generation);
                        } else if !self.pending_peers.is_empty() {
                            self.pending_peers.remove(&generation);
                        }
                    }
                    None => {
                        if !self.pending_peers.is_empty() {
                            self.pending_peers.remove(&generation);
                        }
                    }
                }
            }
            Ok(())
        })();
        if let Some(offset) = starved_offset {
            self.peer_cursor = cursor_start.wrapping_add(offset);
        }
        self.peer_keys = keys;
        result?;
        if !self.retiring.reap() {
            return Err(Failure::plain("socket_thread_panicked"));
        }
        Ok(())
    }
    /// One turn of a retiring connection: its last frame facts, then its
    /// close once its task finished and no terminal input of it waits
    /// (cold).
    #[cold]
    #[inline(never)]
    fn step_retiring(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.wire_progress(generation)?;
        self.collect_written_to_empty(generation)?;
        self.drain_inputs()?;
        if !self
            .peers
            .get(&generation)
            .is_some_and(|peer| peer.io.is_finished())
        {
            return Ok(());
        }
        // `takeover`: the load above returned true.
        #[cfg(feature = "model-trace")]
        self.trace_seen_finished(generation);
        // JoinHandle completion makes the producer's final sends visible:
        // read to the lane's end, past its slots, before the close fails
        // anything.
        self.collect_written_to_empty(generation)?;
        self.drain_inputs()?;
        if self.terminal_inputs_of(generation) {
            return Ok(());
        }
        self.finish_close(generation, code)?;
        Ok(())
    }

    /// The cold state of an active connection before its input is read:
    /// a blocked output still waiting, deferred publications, requests, a
    /// held prefix and a held packet answered with a frame while its output
    /// refused one and a frame of it is still owed (`answer_waits`).
    /// `Some(backpressured)`, or `None` when it closed (cold: a plain
    /// connection has no cold state).
    #[cold]
    #[inline(never)]
    fn cold_peer_prelude(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<bool>, Failure> {
        let backpressured = {
            self.peers.get_mut(&generation).is_some_and(|peer| {
                if let Some(effect) = peer.blocked_output()
                    && self
                        .owner
                        .outbox()
                        .pending()
                        .any(|pending| pending.id() == effect)
                {
                    peer.output_awaited()
                } else {
                    if let Some(c) = peer.cold.as_mut() {
                        c.blocked_output = None;
                    }
                    peer.gc_cold();
                    false
                }
            })
        };
        if !backpressured {
            self.retry_deferred_publish(generation)?;
        }
        self.serve_requests(generation)?;
        // A held packet that cannot fit keeps its place. Repeated
        // polls of the same retained packet are not reader progress.
        let blocked_prefix = self
            .peers
            .get(&generation)
            .is_some_and(Peer::lookahead_blocked);
        // After the end of the input, its turn gives up the publication that
        // waits (`input_end_turn`).
        if blocked_prefix
            && self
                .peers
                .get(&generation)
                .filter(|peer| !peer.io.input_ended())
                .and_then(|peer| peer.receiving.as_ref())
                .is_some_and(|window| window.all_wait_for_remote_pubrel())
        {
            // What is kept behind, then the held packet, came first.
            self.close_decided(generation, "receive_lookahead_capacity")?;
            return Ok(None);
        }
        let answer_held = self
            .peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_deref())
            .and_then(|cold| cold.held_packet.as_ref())
            .is_some_and(|&(first, ..)| self.answer_held(generation, first, 0, &mut None));
        Ok(Some(backpressured || blocked_prefix || answer_held))
    }

    /// The deadlines of a connection: its close timeout, the CONNECT
    /// deadline, a capacity wait and keep alive, then idle shrinking on a
    /// sweep (cold: a sweep every 100 ms, or a connection not yet plain).
    #[cold]
    #[inline(never)]
    fn peer_deadline_check(
        &mut self,
        generation: ConnectionGeneration,
        now: Instant,
        deadline_sweep: bool,
        active: bool,
    ) -> Result<(), Failure> {
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let closing = p.closing();
        if closing.is_none()
            && let Some(until) = p.cold.as_deref().and_then(PeerCold::takes_over_at)
            && (now >= until || !p.io.may_hold_input())
        {
            return self.take_over(generation);
        }
        let capacity_wait = p.cold.as_deref().and_then(|c| c.capacity_wait);
        // Read before the instant Keep Alive runs from: a packet recorded
        // after it defers the judgment.
        let heard_mark = p.io.heard_mark();
        let last_heard_or_pkt = p.last_heard_or_packet(self.started);
        let expired = if let Some((code, since)) = closing {
            peer_deadlines::end_instant(since, CLOSE_FLUSH_FALLBACK, true)
                .is_some_and(|at| now >= at)
                .then_some(code)
        } else if (p.pending || !p.connected)
            && p.connect_at(self.started, self.limits.settings.bounds.connect)
                .is_some_and(|at| now >= at)
        {
            Some("connect_deadline")
        } else if capacity_wait
            .and_then(|since| {
                let since = since.max(self.progress_at.credit);
                peer_deadlines::end_instant(since, self.limits.settings.bounds.credit, true)
            })
            .is_some_and(|at| now >= at)
        {
            Some("input_capacity")
        } else if p
            // The clock runs from the last complete packet the transport
            // received, taken by the core or not: a peer the broker keeps
            // hearing is not silent, a packet the broker holds does not
            // stop the clock, and taking an old packet does not restart
            // it. The time the core took a packet stands in only for a
            // transport that has reported no reception.
            .keep_alive_at(last_heard_or_pkt, self.started)
            .is_some_and(|at| now >= at)
        {
            Some("keep_alive")
        } else {
            if deadline_sweep
                && !active
                && p.connected
                && !p.pending
                && p.cold.is_none()
                && now.saturating_duration_since(p.idle_since(self.started))
                    >= peer_deadlines::IDLE_SHRINK
            {
                p.arrived.shrink();
                let _released = p.io.shrink_idle_queues();
                #[cfg(test)]
                start::census_shrink(_released);
                // A queue whose lock was held is left grown: the shrink is
                // retried once the connection has been idle that long again.
                p.shrink_listed = p.io.queues_grown();
                if p.shrink_listed {
                    p.active_ns =
                        u64::try_from(now.saturating_duration_since(self.started).as_nanos())
                            .unwrap_or(u64::MAX);
                }
                if p.receiving.as_ref().is_some_and(|w| w.is_empty()) {
                    p.receiving = None;
                }
            }
            None
        };
        // Keep Alive is judged only once what the peer sent has been read
        // and recorded: bytes still in its socket are read first (the
        // transport is asked to run), bytes its transport took and has not
        // recorded yet, or a packet recorded since `heard_mark`, defer the
        // judgment to a later pass (`Connection::may_have_heard_since`).
        // The deferral lets the broker read; it lasts the grace of
        // `Peer::read_grace` unless a packet is recorded: bytes that frame
        // no packet (TLS records without application data) do not hold it.
        // A transport that has stopped reading may take longer: while bytes wait
        // there (`Connection::leaves_unread`), only the broker has not looked at
        // them, so the grace has not begun. When they came, and whether more
        // could have, the system says (`Connection::judge_unread`).
        // A deferred deadline is judged again a step later
        // (`READ_DEFER_STEP`), not at the next pass: its instant, the same
        // here and in the index (`Peer::keep_alive_at`, `Peer::connect_at`),
        // moves past `now`, and the coordinator waits for it or for a
        // signal, such as the lane's of a packet the peer sent meanwhile.
        // Until the coordinator takes the CONNECT, the CONNECT deadline is
        // the peer's and is judged the same way; a packet the transport
        // has recorded heard is the CONNECT, received, and defers it too,
        // in the input lane or about to be. Once taken, the deadline is
        // the broker's budget from the take, deferred by nothing.
        let started = self.started;
        #[cfg(any(test, feature = "test-hooks"))]
        let judged = expired;
        let expired = expired.filter(|&code| match code {
            "keep_alive" => !self
                .peers
                .get_mut(&generation)
                .is_some_and(|p| p.keep_alive_waits(last_heard_or_pkt, heard_mark, now, started)),
            "connect_deadline" => !self.peers.get_mut(&generation).is_some_and(|p| {
                !p.connect_taken()
                    && (heard_mark != 0 || p.io.may_have_heard_since(heard_mark))
                    && (p.read_grace(p.created_instant(started), now, started)
                        || p.io.heard_mark() != heard_mark)
            }),
            _ => true,
        });
        // A deadline deferred for the transport to read is armed past
        // `now` (tests: `Runtime::check_deferrals`).
        #[cfg(any(test, feature = "test-hooks"))]
        if expired.is_none()
            && let Some(code) = judged
        {
            let kind = if code == "keep_alive" {
                PeerDeadline::KeepAlive
            } else {
                PeerDeadline::Connect
            };
            wait_bound::deferred(wait_bound::Deferral::Peer(generation, kind, now));
        }
        // A CONNECT taken is decided at the start of the turn its budget
        // ends in (`expire_overdue_connects`); a direct call decides it the
        // same way, both phases at once.
        if expired == Some("connect_deadline")
            && self.peers.get(&generation).is_some_and(Peer::connect_taken)
        {
            let after = self.expire_taken_connect(generation, now)?;
            return self.after_connect_expiry(after.into_iter().collect());
        }
        if let Some(code) = expired {
            self.close_decided(generation, code)?;
        }
        Ok(())
    }

    /// Collect exact frame facts independently of whether transport retirement
    /// was requested. A terminal task does not order the other input channel.
    fn collect_written(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<&'static str>, Failure> {
        Ok(self.collect_written_once(generation)?.0)
    }

    /// `collect_written` until the lane is empty, the inputs it queued
    /// applied between two chunks (the caller applies the last chunk's):
    /// what a task published past the lane's slots at its end is read
    /// before anything is failed by a close.
    fn collect_written_to_empty(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<&'static str>, Failure> {
        let mut first = None;
        loop {
            if !self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.has_pending_written())
            {
                return Ok(first);
            }
            let (close, status) = self.collect_written_once(generation)?;
            if let Some(code) = close {
                first.get_or_insert(code);
            }
            if status != net::DrainStatus::More {
                return Ok(first);
            }
            // The inputs of a chunk are applied before the next: the
            // terminal lane holds at most one chunk's.
            self.drain_inputs()?;
        }
    }

    /// One chunk of the receipt lane (`WRITTEN_SLOTS`): the failure code
    /// that ends the connection, if one was read, and whether more waits.
    fn collect_written_once(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(Option<&'static str>, net::DrainStatus), Failure> {
        let mut batch = std::mem::take(&mut self.scratch_written);
        batch.clear();
        let (tls, status) = match self.peers.get(&generation) {
            Some(peer) => (
                peer.io.is_tls(),
                peer.io.drain_written(&mut batch, net::WRITTEN_SLOTS),
            ),
            None => {
                self.scratch_written = batch;
                return Ok((None, net::DrainStatus::Empty));
            }
        };
        let mut tls_close = None;
        let res = (|| -> Result<(), Failure> {
            for written in batch.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                match written {
                    net::Written::NotStarted { correlation } => {
                        if let Some((effect, connection)) = correlation
                            && let Some(pending) = self.frames.remove(&effect)
                        {
                            if pending.connection != connection {
                                return Err(Failure::plain("frame_connection_mismatch"));
                            }
                            self.not_started(effect, connection.generation)?;
                            if pending.kind == FrameKind::Publish0 {
                                self.queue(Input::Qos0EmitRefused {
                                    effect,
                                    connection,
                                    reason: Qos0DropReason::MessageExpired,
                                })?;
                            } else {
                                self.queue(Input::FrameResult {
                                    effect,
                                    connection,
                                    progress: FrameProgress::Expired,
                                })?;
                            }
                        }
                    }
                    net::Written::Complete { correlation, bytes } => {
                        if let Some((effect, connection)) = correlation {
                            #[cfg(feature = "test-hooks")]
                            if self
                                .frames
                                .get(&effect)
                                .is_some_and(|frame| frame.kind == FrameKind::Publish)
                                && self.hooks.directory.as_ref().is_some_and(|dir| {
                                    consume_control(&dir.join("hold-next-outgoing-written"))
                                })
                            {
                                if self.deferred_outgoing_written.is_some() {
                                    return Err(Failure::plain("outgoing_written_hold_overlap"));
                                }
                                self.copied_outgoing_frame = Some((
                                    effect,
                                    connection,
                                    FrameProgress::Written {
                                        confirmed: bytes as u64,
                                        total: bytes as u64,
                                    },
                                ));
                                self.deferred_outgoing_written =
                                    Some((effect, connection, bytes, crate::mono::now()));
                                self.events
                                    .emit(
                                        "outgoing_written_held",
                                        json!({
                                            "connection": connection.generation.get().to_string(),
                                            "details": {
                                                "effect": effect_text(effect),
                                                "socket_write_complete": true,
                                                "bytes": bytes,
                                            },
                                        }),
                                    )
                                    .map_err(event_failure)?;
                                continue;
                            }
                            #[cfg(feature = "test-hooks")]
                            if !self.deferred_ack_used
                                && self.hooks.pause.iter().any(|p| p == "ack.receipt")
                                && let Some(pending) = self.frames.get(&effect)
                                && pending.kind == FrameKind::Puback
                            {
                                self.events.emit("barrier_hit", json!({
                                    "point": "ack.receipt",
                                    "connection": generation.get().to_string(),
                                    "details": {
                                        "effect": effect_text(effect),
                                        "packet_id": pending.packet_id.unwrap_or(0),
                                        "publish_order": pending.receive_serial.map(|v|v.to_string()).unwrap_or_default(),
                                        "bytes": bytes,
                                        "socket_write_complete": true,
                                    },
                                })).map_err(event_failure)?;
                                self.deferred_ack_used = true;
                                self.deferred_ack =
                                    Some((effect, connection, bytes, crate::mono::now()));
                                continue;
                            }
                            self.written_complete(effect, connection, bytes)?;
                            #[cfg(feature = "model-trace")]
                            self.trace_collect(effect, connection, "Complete");
                        } else if let Some(peer) = self.peers.get_mut(&generation) {
                            peer.arrived.has_left(bytes);
                        }
                    }
                    net::Written::Failed { correlation, code } => {
                        if let Some((effect, connection)) = correlation {
                            if let Some(frame) = self.frames.remove(&effect) {
                                self.retained_write_failed(effect, &frame, code)?;
                            }
                            self.queue(Input::FrameResult {
                                effect,
                                connection,
                                progress: FrameProgress::Failed,
                            })?;
                            #[cfg(feature = "model-trace")]
                            self.trace_collect(effect, connection, "Failed");
                        }
                        self.no_longer_reads(generation);
                        tls_close.get_or_insert(code);
                    }
                    net::Written::Live(live) => {
                        if let net::FrameEnd::Failed { code } = live.end {
                            tls_close.get_or_insert(code);
                        }
                        self.live_ended(*live)?;
                    }
                }
            }
            if status == net::DrainStatus::Disconnected {
                self.no_longer_reads(generation);
                if tls {
                    let reason = self
                        .peers
                        .get(&generation)
                        .and_then(|peer| peer.io.terminal_reason());
                    tls_close.get_or_insert(reason.unwrap_or("writer_closed"));
                } else {
                    tls_close.get_or_insert("writer_closed");
                }
            }
            Ok(())
        })();
        batch.clear();
        self.scratch_written = batch;
        res?;
        Ok((tls_close, status))
    }

    /// The core waited for the output of the connection to get so far.
    #[inline]
    fn output_passed(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        let Some((gone, session)) = peer.io.output_passed().zip(peer.session) else {
            return Ok(());
        };
        let connection = ConnectionKey {
            session,
            generation,
        };
        self.queue(Input::OutputGone {
            connection,
            gone,
            waited: true,
        })
    }

    /// The record of the end of a live message.
    fn live_ended(&mut self, live: net::LiveEnd) -> Result<(), Failure> {
        let (effect, connection) = (live.effect, live.connection);
        let generation = connection.generation;
        #[cfg(feature = "model-trace")]
        self.trace_collect(effect, connection, live.end.name());
        let reason = match live.end {
            net::FrameEnd::Written { bytes } => {
                return self.publish0_written(effect, generation, bytes);
            }
            net::FrameEnd::Expired => {
                self.not_started(effect, generation)?;
                Qos0DropReason::MessageExpired
            }
            net::FrameEnd::Failed { .. } => Qos0DropReason::WriteFailed,
        };
        self.events
            .qos0_dropped(
                Qos0Origin::Live(live.origin),
                Some(connection.session),
                1,
                reason,
            )
            .map_err(event_failure)
    }

    /// The record of a message that expired before the first byte of its frame
    /// left.
    fn not_started(
        &self,
        effect: EffectId,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "message_transmission_not_started",
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "effect": effect_text(effect),
                        "reason": "Expired",
                        "authority": "zero_socket_bytes",
                    },
                }),
            )
            .map_err(event_failure)
    }

    /// The record of a QoS 0 PUBLISH written.
    fn publish0_written(
        &self,
        effect: EffectId,
        generation: ConnectionGeneration,
        bytes: usize,
    ) -> Result<(), Failure> {
        self.counted()
            .emit_with("frame_written", || {
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "packet_kind": "PUBLISH",
                        "qos": 0,
                        "effect": effect_text(effect),
                        "bytes": bytes,
                    },
                })
            })
            .map_err(event_failure)
    }

    /// Network completion and core receipt consumption have separate lanes.
    /// No lock is held across I/O. Scope/occurrence/QoS are checked for every
    /// early receive-credit release; stale progress is never inferred by PI.
    fn wire_progress(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let mut batch = std::mem::take(&mut self.scratch_progress);
        batch.clear();
        if let Some(peer) = self.peers.get(&generation) {
            peer.io
                .drain_wire_progress(&mut batch, net::OUTPUT_SLOTS + 1 + 8);
        }
        if batch.is_empty() {
            self.scratch_progress = batch;
            return Ok(());
        }
        let res = (|| -> Result<(), Failure> {
            let Some(peer) = self.peers.get_mut(&generation) else {
                return Ok(());
            };
            for progress in batch.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                // Written may already have consumed a completion between two
                // polls of these independent lanes. Its late copy is harmless.
                let Some(frame) = self.frames.get_mut(&progress.effect) else {
                    continue;
                };
                if frame.connection != progress.connection
                    || progress.connection.generation != generation
                {
                    return Err(Failure::plain("wire_progress_connection_mismatch"));
                }
                if let Some((id, terminal)) = frame.packet_id.zip(frame.terminal) {
                    let released = peer.receiving_complete(id, frame.receive_serial, terminal);
                    frame.wire_released |= released;
                    let frame_kind = frame.kind;
                    let frame_serial = frame.receive_serial;
                    self.events.counted(&self.local_tallies).emit_with("wire_receive_credit",||json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "effect": effect_text(progress.effect),
                            "packet_kind": frame_kind.as_str(),
                            "packet_id": id,
                            "publish_order": frame_serial.map(|v|v.to_string()).unwrap_or_default(),
                            "released": released,
                        },
                    })).map_err(event_failure)?;
                }
            }
            Ok(())
        })();
        batch.clear();
        self.scratch_progress = batch;
        res
    }

    fn retry_deferred_publish(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        if self.ordinary_room() == 0 {
            return Ok(());
        }
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let Some(deferred) = peer.deferred_publish() else {
            return Ok(());
        };
        // Once the connection's close is decided nothing of it is admitted:
        // the decision came first.
        if peer.closing().is_some() {
            return Ok(());
        }
        let InboundPacket::Publish {
            packet_id: Some(id),
            qos,
            ..
        } = &deferred.packet
        else {
            return Err(Failure::plain("deferred_publish_kind"));
        };
        let (id_raw, qos_val, ingress_order) = (id.get(), *qos, deferred.ingress_order);
        if peer
            .receiving_mut()
            .publish_qos(id_raw, ingress_order, qos_val)
            .is_ok()
        {
            let deferred = peer
                .cold
                .as_mut()
                .and_then(|c| c.deferred_publish.take())
                .ok_or_else(|| Failure::plain("deferred_publish_missing"))?;
            peer.gc_cold();
            self.note_end_progress(generation);
            self.queue(Input::Packet {
                connection: generation,
                ingress_order: deferred.ingress_order,
                packet: deferred.packet,
            })?;
        }
        Ok(())
    }
    /// A socket write receipt is local progress, not evidence of peer receipt.
    fn written_complete(
        &mut self,
        effect: EffectId,
        connection: ConnectionKey,
        bytes: usize,
    ) -> Result<(), Failure> {
        let Some(pending) = self.frames.remove(&effect) else {
            if !self.peers.contains_key(&connection.generation) {
                self.events
                    .emit(
                        "frame_result_ignored",
                        json!({
                            "connection": connection.generation.get().to_string(),
                            "details": {"effect": effect_text(effect), "code": "retired_transport"},
                        }),
                    )
                    .map_err(event_failure)?;
                return Ok(());
            }
            return Err(Failure::plain("uncorrelated_frame_result"));
        };
        self.session_cardinality_dirty = true;
        if pending.connection != connection {
            return Err(Failure::plain("frame_connection_mismatch"));
        }
        let generation = connection.generation;
        let (kind, id) = (pending.kind, pending.packet_id);
        if kind == FrameKind::Publish0 {
            self.publish0_written(effect, generation, bytes)?;
        } else if kind != FrameKind::Pingresp || pending.was_retained {
            let serial = pending.receive_serial;
            self.counted()
                .emit_with("frame_written", || {
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "packet_kind": kind.as_str(),
                            "effect": effect_text(effect),
                            "packet_id": id.unwrap_or(0),
                            "publish_order": serial.map(|v|v.to_string()).unwrap_or_default(),
                            "bytes": bytes,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        if kind == FrameKind::Pubrec
            && pending.terminal.is_none()
            && let Some(id) = id
            && let Some(peer) = self.peers.get_mut(&generation)
            && let Some(window) = peer.receiving.as_mut()
        {
            window.pubrec_written(id, pending.receive_serial);
        }
        if let Some(terminal) = pending.terminal
            && let Some(p) = self.peers.get_mut(&generation)
            && let Some(id) = id
        {
            let released_now = p.receiving_complete(id, pending.receive_serial, terminal);
            // If no newer occurrence occupies the identifier, this receipt
            // confirms its own already published wire completion. A newer
            // occurrence still meets the exact guards and is left untouched.
            let released = released_now || (pending.wire_released && !p.receiving_contains(id));
            #[cfg(feature = "test-hooks")]
            let released = if MUTANT_STALE_RECEIPT && !released {
                p.receiving.as_mut().is_some_and(|w| w.complete_current(id))
            } else {
                released
            };
            let serial = pending.receive_serial;
            self.counted()
                .emit_with("receive_credit", || {
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "packet_kind": kind.as_str(),
                            "effect": effect_text(effect),
                            "packet_id": id,
                            "publish_order": serial.map(|v|v.to_string()).unwrap_or_default(),
                            "released": released,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        #[cfg(feature = "test-hooks")]
        if kind == FrameKind::Publish
            && self
                .hooks
                .directory
                .as_ref()
                .is_some_and(|dir| consume_control(&dir.join("copy-next-outgoing-frame-result")))
        {
            self.copied_outgoing_frame = Some((
                effect,
                connection,
                FrameProgress::Written {
                    confirmed: bytes as u64,
                    total: bytes as u64,
                },
            ));
            self.events
                .emit(
                    "outgoing_frame_result_copied",
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {"effect": effect_text(effect), "bytes": bytes},
                    }),
                )
                .map_err(event_failure)?;
        }
        self.queue(Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Written {
                confirmed: bytes as u64,
                total: bytes as u64,
            },
        })
    }
    #[cfg(feature = "test-hooks")]
    fn controls(&mut self) -> Result<(), Failure> {
        if let Some(dir) = self.hooks.directory.clone() {
            if consume_control(&dir.join("replay-copied-puback-observation")) {
                let copied = self
                    .copied_puback
                    .ok_or_else(|| Failure::plain("puback_copy_missing"))?;
                self.events
                    .emit("puback_observation_replayed", copied.fields("replayed"))
                    .map_err(event_failure)?;
                self.queue(copied.input())?;
            }
            if let Some((effect, connection, bytes, since)) = self.deferred_outgoing_written {
                if !self.frames.contains_key(&effect) {
                    self.deferred_outgoing_written = None;
                    self.events.emit("outgoing_written_discarded",json!({
                        "connection": connection.generation.get().to_string(),
                        "details": {"effect": effect_text(effect), "code": "connection_closed"},
                    })).map_err(event_failure)?;
                } else if crate::mono::since(since) > Duration::from_secs(30) {
                    return Err(Failure::plain("outgoing_written_deadline"));
                } else if consume_control(&dir.join("release-outgoing-written")) {
                    self.deferred_outgoing_written = None;
                    self.written_complete(effect, connection, bytes)?;
                    self.events
                        .emit(
                            "outgoing_written_released",
                            json!({
                                "connection": connection.generation.get().to_string(),
                                "details": {"effect": effect_text(effect)},
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
            if consume_control(&dir.join("replay-last-outgoing-frame-result")) {
                let (effect, connection, progress) = self
                    .copied_outgoing_frame
                    .ok_or_else(|| Failure::plain("outgoing_frame_copy_missing"))?;
                self.queue(Input::FrameResult {
                    effect,
                    connection,
                    progress,
                })?;
                self.events
                    .emit(
                        "outgoing_frame_result_replayed",
                        json!({
                            "connection": connection.generation.get().to_string(),
                            "details": {"effect": effect_text(effect)},
                        }),
                    )
                    .map_err(event_failure)?;
            }
            if consume_control(&dir.join("replay-last-finish-result")) {
                let (effect, operation_id, reply) = self
                    .last_finish_result
                    .ok_or_else(|| Failure::plain("finish_result_copy_missing"))?;
                self.queue(Input::StoreResult {
                    effect,
                    operation: operation_id,
                    reply,
                })?;
                self.events
                    .emit(
                        "finish_result_replayed",
                        json!({
                            "operation": operation(operation_id),
                            "command_kind": "Finish",
                            "details": {"effect": effect_text(effect)},
                        }),
                    )
                    .map_err(event_failure)?;
            }
        }
        if self
            .hooks
            .directory
            .as_ref()
            .is_none_or(|d| !d.join("hold-work-pages").exists())
        {
            while let Some(response) = self.deferred_work.pop_front() {
                let Response::Work {
                    effect,
                    session,
                    result,
                } = response
                else {
                    return Err(Failure::plain("held_work_kind"));
                };
                let removed = self.work_reads.remove(&effect);
                self.writer_pending -= usize::from(removed.is_some() && self.shards.is_some());
                if removed != Some(session) {
                    return Err(Failure::plain("uncorrelated_work_page"));
                }
                if let Some(permit) = self.page_permits.get_mut(&effect) {
                    permit.advance(crate::writer::permits::Stage::Input);
                }
                let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                self.session_cardinality_dirty = true;
                if !self.session_ids.contains(&session) {
                    self.dispose_page(effect);
                    self.counted()
                        .emit(
                            "work_page_ignored",
                            json!({
                                "details": {
                                    "session": session.get().to_string(),
                                    "effect": effect_text(effect),
                                    "code": "retired_session",
                                },
                            }),
                        )
                        .map_err(event_failure)?;
                    continue;
                }
                for item in page.items.as_slice() {
                    if self.work_cache.len() >= self.limits.capacities().delivery_rows()
                        && !self.work_cache.contains_key(&item.delivery)
                    {
                        return Err(Failure::plain("work_cache_budget"));
                    }
                    self.work_cache.insert(item.delivery, item.clone());
                }
                self.queue(Input::WorkPage {
                    effect,
                    session,
                    items: page.items,
                    next: page.next,
                    left_out: page.left_out,
                    frontier: page.frontier,
                    read_rev: page.read_rev,
                })?;
            }
        }
        if let Some(dir) = &self.hooks.directory {
            let replay = dir.join("replay-last-consume-result");
            if replay.exists() {
                std::fs::remove_file(replay).map_err(|_| Failure::plain("hook_release"))?;
                let (effect, operation, reply) = self
                    .last_consume_result
                    .ok_or_else(|| Failure::plain("no_consume_result"))?;
                self.queue(Input::StoreResult {
                    effect,
                    operation,
                    reply,
                })?;
                self.events
                    .emit(
                        "consume_result_replayed",
                        json!({"operation":crate::events::operation(operation)}),
                    )
                    .map_err(event_failure)?;
            }
        }
        if let Some((effect, connection, bytes, since)) = self.deferred_ack {
            if !self.frames.contains_key(&effect) {
                self.deferred_ack = None;
            } else if crate::mono::since(since) > Duration::from_secs(30) {
                return Err(Failure::plain("ack_receipt_deadline"));
            } else if let Some(dir) = &self.hooks.directory {
                let release = dir.join("release-ack.receipt");
                if release
                    .try_exists()
                    .map_err(|_| Failure::plain("hook_release"))?
                {
                    std::fs::remove_file(release).map_err(|_| Failure::plain("hook_release"))?;
                    self.deferred_ack = None;
                    self.written_complete(effect, connection, bytes)?;
                    self.events
                        .emit(
                            "barrier_released",
                            json!({
                                "point": "ack.receipt",
                                "connection": connection.generation.get().to_string(),
                                "details": {"effect": effect_text(effect)},
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
        }
        if let Some(dir) = &self.hooks.directory
            && consume_control(&dir.join("replay-session-close"))
        {
            let copied = self
                .copied_session_close
                .ok_or_else(|| Failure::plain("no_copied_session_close"))?;
            self.events
                .emit("session_close_replayed", copied.fields())
                .map_err(event_failure)?;
            self.queue(Input::ConnectionClosed {
                connection: copied.generation,
            })?;
        }
        if let Some(dir) = &self.hooks.directory
            && consume_control(&dir.join("replay-session-change"))
        {
            let copied = self
                .copied_session_change
                .clone()
                .ok_or_else(|| Failure::plain("no_copied_session_change"))?;
            self.events
                .emit("session_change_replayed", copied.fields())
                .map_err(event_failure)?;
            self.session_changed(copied)?;
        }
        if let Some(dir) = &self.hooks.directory {
            let replay = dir.join("replay-captured");
            if replay.exists() {
                std::fs::remove_file(replay).map_err(|_| Failure::plain("hook_release"))?;
                let (generation, connect) = self
                    .captured
                    .clone()
                    .ok_or_else(|| Failure::plain("no_captured_input"))?;
                if self.admit_generation(generation)? {
                    self.connect(generation, connect)?;
                }
            }
        }
        Ok(())
    }
    fn retained_write_failed(
        &self,
        effect: EffectId,
        frame: &PendingFrame,
        code: &str,
    ) -> Result<(), Failure> {
        if frame.was_retained {
            self.counted()
                .emit(
                    "frame_failed",
                    json!({"connection":frame.connection.generation.get().to_string(),
                "details":{"effect":effect_text(effect),"packet_kind":frame.kind.as_str(),"code":code}}),
                )
                .map_err(event_failure)?;
        }
        Ok(())
    }
}
#[cfg(feature = "test-hooks")]
impl AppliedSessionChange {
    fn fields(&self) -> serde_json::Value {
        let (action, session) = match self.change {
            SessionChange::Opened { session, .. } => ("Opened", session),
            SessionChange::Closed { session, .. } => ("Closed", session),
            SessionChange::Detached { session, .. } => ("Detached", session),
        };
        let mut fields = json!({
            "operation": operation(self.operation),
            "details": {"action": action, "session": session.get().to_string()},
        });
        if let Some(connection) = self.connection {
            fields["connection"] = json!(connection.get().to_string());
        }
        fields
    }
}
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy)]
struct SessionCloseObservation {
    generation: ConnectionGeneration,
    session: SessionId,
    opened_by: Option<OperationId>,
}
#[cfg(feature = "test-hooks")]
impl SessionCloseObservation {
    fn fields(self) -> serde_json::Value {
        let mut fields = json!({
            "connection": self.generation.get().to_string(),
            "details": {"session": self.session.get().to_string()},
        });
        if let Some(token) = self.opened_by {
            fields["operation"] = operation(token);
        }
        fields
    }
}
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy)]
struct CopiedPuback {
    connection: ConnectionKey,
    packet_id: OutboundPacketId,
    reason: u8,
    target: Option<PubackTarget>,
    observation: u64,
}
#[cfg(feature = "test-hooks")]
impl CopiedPuback {
    fn input(self) -> Input {
        Input::ObservedPuback {
            connection: self.connection,
            packet_id: self.packet_id,
            reason: self.reason,
            target: self.target,
        }
    }
    fn fields(self, code: &str) -> serde_json::Value {
        puback_fields(
            self.connection,
            self.packet_id,
            self.reason,
            self.target,
            Some(self.observation),
            code,
        )
    }
}
#[cfg(feature = "test-hooks")]
fn consume_control(path: &std::path::Path) -> bool {
    path.exists() && std::fs::remove_file(path).is_ok()
}
#[cfg(feature = "test-hooks")]
struct HeldEmission {
    point: &'static str,
    effect: OwnedEffect,
    since: Instant,
    released: bool,
}
/// What the step loop reads of the input it steps, classified once before
/// the step: by `Runtime::classify_input` on the data plane (a packet, a
/// frame result, an observed acknowledgement), by
/// `Runtime::classify_other_input` for every other input.
#[derive(Default)]
struct StepFacts {
    /// An input outside the data plane: the dispositions of its step that
    /// concern only those inputs are read (`Runtime::applied_other_first`,
    /// `Runtime::applied_other_then`, `Runtime::other_input_settled`).
    other: bool,
    /// A step that may admit a lifecycle flight without a plan (a deadline
    /// issuing a fenced end again, a recovery): the live lifecycle is
    /// watched across it however quiet the queue.
    may_raise_lifecycle: bool,
    /// A packet, and its ingress order.
    packet: Option<(ConnectionGeneration, u64)>,
    business: Option<ConnectionGeneration>,
    ready_work: Option<(SessionId, bool)>,
    observed_puback: Option<(ConnectionKey, OutboundPacketId, u8, PubackTarget)>,
    fast_batch_step: bool,
    zero_effect_step: bool,
    stepped_release: bool,
    wakes_business: bool,
    returns_credit: bool,
    may_change_bindings: bool,
    may_change_timers: bool,
    is_receipt_collected: bool,
    is_recovery: bool,
    // Only inputs outside the data plane set the fields below.
    /// Bounded by its own batch, not by a turn (a recovery, the removal of
    /// a message-expiry sweep).
    unbounded_work: bool,
    /// A notification of stored work without delivery shards: its read
    /// takes its turn and a page permit first.
    reader: Option<SessionId>,
    answer_effect: Option<EffectId>,
    reply_input: bool,
    page: Option<(EffectId, SessionId, bool)>,
    finish: Option<(OperationId, DeliveryId)>,
    collected: Option<(ReceiptCollection, ReceiptClosure, u16, u64, bool)>,
    will_progress: bool,
    /// With delivery shards, the session of a SUBSCRIBE committed after it
    /// went on to another connection.
    resumed: Option<SessionId>,
    opening: Option<ConnectionGeneration>,
    settings: Option<ConnectionGeneration>,
    previous_lifecycle: Option<OperationId>,
    lifecycle_result: Option<OperationId>,
    lifecycle_answered: bool,
    lifecycle_settled: bool,
    was_rejected_certain: bool,
    control_refusal: Option<&'static str>,
}

struct Sink<'a, 'b> {
    writer: &'a mut StoreHandle<'b>,
    peers: &'a mut PeerTable,
    events: crate::events::Counted<'a>,
    inflight: &'a mut ScopedSeqMap<EffectId, OperationId>,
    lifecycle_inflight: &'a mut BTreeMap<EffectId, OperationId>,
    reply_pools: &'a Arc<crate::writer::permits::ReplyPools>,
    lifecycle_ops: &'a [OperationId],
    outbox_lifecycle_resolves: &'a mut BTreeSet<EffectId>,
    will_reads: &'a mut Option<EffectId>,
    work_reads: &'a mut ScopedSeqMap<EffectId, SessionId>,
    /// `Runtime::writer_pending`, kept as the sink submits requests.
    writer_pending: &'a mut usize,
    #[cfg(feature = "model-trace")]
    sessions: &'a Sessions,
    bindings: &'a SegmentedMap<SessionId, ConnectionGeneration>,
    #[cfg(feature = "test-hooks")]
    work_cache: &'a BTreeMap<DeliveryId, WorkItem>,
    #[cfg(feature = "test-hooks")]
    hooks: &'a Hooks,
    #[cfg(feature = "test-hooks")]
    emission_barriers: &'a mut VecDeque<HeldEmission>,
    #[cfg(feature = "test-hooks")]
    releasing_qos0: bool,
    timers: &'a mut timers::Timers,
    inputs: &'a mut Ordered,
    queued_work_sessions: &'a mut SegmentedSet<SessionId>,
    /// The work notifications that wait for an ordinary place
    /// (`Runtime::queue_work`): a CONNACK's, when the lane has none.
    pending_work: &'a mut Turns,
    terminal_inputs: &'a mut Results,
    terminal_effects: &'a mut ScopedSeqMap<EffectId, u32>,
    ordinary_reserved: usize,
    frames: &'a mut ScopedSeqMap<EffectId, PendingFrame>,
    /// What the live messages give back.
    live: &'a net::LiveTotals,
    shards_active: bool,
    shard_attach_ready: &'a mut Vec<ConnectionKey>,
    shard_suback_ready: &'a mut Vec<SessionId>,
    /// Read, never copied: the sink is built at every step.
    limits: &'a Limits,
    close: &'a mut Vec<(ConnectionGeneration, &'static str)>,
    output_ended: &'a mut Vec<ConnectionGeneration>,
    mark_pending_peers: &'a mut Vec<ConnectionGeneration>,
    pending_work_targets: &'a mut Vec<SessionId>,
    wake_control: bool,
    session_change: Option<AppliedSessionChange>,
    error: Option<Failure>,
    /// Debug builds: the turn's clock, the run's start and the CONNECT
    /// budget, for the assertion that no answer enters the output of a
    /// CONNECT past its budget (`Runtime::assert_within_budget`).
    #[cfg(debug_assertions)]
    budget: Option<(Instant, Instant, Duration)>,
}
/// The answers the writer's business lane owes outside the queues of
/// inputs (`Runtime::writer_pending`): the store requests in flight, the
/// Will read in flight and the pages' share (the reads in flight with
/// delivery shards, `page_quota` reserved whole without them).
fn writer_pending_of(
    shards: bool,
    in_flight_limit: usize,
    work_reads: usize,
    inflight: usize,
    will_read: bool,
) -> usize {
    let pages = if shards {
        work_reads
    } else {
        page_quota(in_flight_limit)
    };
    pages + inflight + usize::from(will_read)
}
/// The core's work budget exhausted: the run stops (cold).
#[cold]
#[inline(never)]
fn core_exhausted() -> Failure {
    Failure::plain("core_exhausted")
}
/// The generation of a fact of the closing lane.
fn closing_generation(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::ConnectionClosed { connection } => Some(*connection),
        Input::EndSessionWill { connection, .. }
        | Input::EndSession { connection, .. }
        | Input::DetachSession { connection, .. } => Some(connection.generation),
        _ => None,
    }
}
fn input_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet { connection, .. } => Some(*connection),
        Input::ObservedPuback { connection, .. } | Input::ObservedQos2Ack { connection, .. } => {
            Some(connection.generation)
        }
        _ => None,
    }
}
fn puback_fields(
    connection: ConnectionKey,
    packet_id: OutboundPacketId,
    reason: u8,
    target: Option<PubackTarget>,
    observation: Option<u64>,
    code: &str,
) -> serde_json::Value {
    let target = target.map(|target| {
        json!({
            "delivery_id": {
                "publication_id": {
                    "incarnation": target.delivery.publication.incarnation().get().to_string(),
                    "epoch": target.delivery.publication.epoch().get().to_string(),
                    "owner": target.delivery.publication.owner().get().to_string(),
                    "sequence": target.delivery.publication.sequence().get().to_string(),
                },
                "index": target.delivery.index,
            },
            "claim_operation_id": operation(target.claim),
            "frame_effect_id": {
                "epoch": target.frame.epoch.get().to_string(),
                "owner": target.frame.owner.get().to_string(),
                "sequence": target.frame.sequence.get().to_string(),
            },
        })
    });
    let mut puback = json!({
        "connection": {
            "session": connection.session.get().to_string(),
            "generation": connection.generation.get().to_string(),
        },
        "packet_id": packet_id.get(),
        "reason_code": reason,
        "target": target,
    });
    if let Some(sequence) = observation {
        puback["source_observation_sequence"] = json!(sequence.to_string());
    }
    json!({
        "connection": connection.generation.get().to_string(),
        "puback": puback,
        "details": {"authority": "reader_dequeue", "code": code},
    })
}
/// The kind of an outgoing frame the runtime tracks until its write is
/// reported. `Publish0` is a QoS 0 PUBLISH, which has no packet identifier.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FrameKind {
    Connack,
    Pingresp,
    Puback,
    Pubrec,
    Pubcomp,
    Pubrel,
    Suback,
    Unsuback,
    Publish,
    Publish0,
}

impl FrameKind {
    /// The name the event journal gives the frame.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Connack => "CONNACK",
            Self::Pingresp => "PINGRESP",
            Self::Puback => "PUBACK",
            Self::Pubrec => "PUBREC",
            Self::Pubcomp => "PUBCOMP",
            Self::Pubrel => "PUBREL",
            Self::Suback => "SUBACK",
            Self::Unsuback => "UNSUBACK",
            Self::Publish => "PUBLISH",
            Self::Publish0 => "PUBLISH0",
        }
    }
}

fn frame_info(frame: OutboundFrame) -> (FrameKind, Option<u16>) {
    match frame {
        OutboundFrame::Connack { .. } => (FrameKind::Connack, None),
        OutboundFrame::Pingresp => (FrameKind::Pingresp, None),
        OutboundFrame::Puback { packet_id, .. } => (FrameKind::Puback, Some(packet_id.get())),
        OutboundFrame::Pubrec { packet_id, .. } => (FrameKind::Pubrec, Some(packet_id.get())),
        OutboundFrame::Pubcomp { packet_id, .. } => (FrameKind::Pubcomp, Some(packet_id.get())),
        OutboundFrame::Pubrel { packet_id } => (FrameKind::Pubrel, Some(packet_id.get())),
        OutboundFrame::Suback { packet_id, .. } => (FrameKind::Suback, Some(packet_id.get())),
        OutboundFrame::Unsuback { packet_id, .. } => (FrameKind::Unsuback, Some(packet_id.get())),
    }
}
/// PUBLISH, SUBSCRIBE and UNSUBSCRIBE ask the broker for new work. Every
/// other packet completes or ends work it already holds.
fn business_header(first: u8) -> bool {
    matches!(first >> 4, 3 | 8 | 10)
}
fn business_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet {
            connection,
            packet:
                InboundPacket::Publish { .. }
                | InboundPacket::Subscribe { .. }
                | InboundPacket::Unsubscribe { .. },
            ..
        } => Some(*connection),
        _ => None,
    }
}
/// The connection whose later packets a deferred input keeps in order
/// (`Runtime::waits_behind_deferred`): a business packet's, or a PUBREL's,
/// which the core hands back only when it answers no exchange (Packet
/// Identifier not found, decided before the identifier's next use) or
/// closes the connection.
fn deferral_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::Packet {
            connection,
            packet: InboundPacket::Pubrel { .. },
            ..
        } => Some(*connection),
        _ => business_connection(input),
    }
}
fn hex_domain(domain: [u8; 32]) -> String {
    domain.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn delivery_text(id: mqttiumd_contract::ids::DeliveryId) -> String {
    format!(
        "{}/{}/{}/{}/{}",
        id.publication.incarnation().get(),
        id.publication.epoch().get(),
        id.publication.owner().get(),
        id.publication.sequence().get(),
        id.index
    )
}
fn expiry_json(expiry: SessionExpiry) -> serde_json::Value {
    match expiry {
        SessionExpiry::OnDisconnect => json!("OnDisconnect"),
        SessionExpiry::Never => json!("Never"),
        SessionExpiry::After(seconds) => json!({"After":seconds}),
    }
}
fn recipe_details(recipe: &Recipe) -> serde_json::Value {
    let recipe = recipe.inner_publication();
    if let Recipe::ExpiringPublication(value) = recipe {
        let (publication, topic) = match &value.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(v) => {
                (v.admission.publication, &v.admission.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(v) => {
                (v.publication, &v.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(v) => {
                (v.publication, &v.message.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(v) => {
                (v.publication, &v.message.topic)
            }
        };
        let mut details = json!({
            "publication": format!("{:?}",publication),
            "message_expiry_from": value.expiry.observed.logical.to_string(),
            "message_expiry_interval": value.expiry.interval,
        });
        let topic = String::from_utf8_lossy(topic.as_slice());
        crate::events::insert_text(&mut details, "topic", &topic);
        return details;
    }
    match recipe {
        Recipe::WillPublication(value) => {
            json!({
                "will": operation_text(value.will),
                "publication": format!("{:?}",value.publication),
                "destinations": value.targets.len(),
                "topic_bytes": value.topic.len(),
                "payload_bytes": value.payload.length.get(),
            })
        }
        Recipe::WideWill(value) => {
            json!({
                "will": operation_text(value.will),
                "publication": format!("{:?}",value.publication),
                "destinations": value.message.targets.len(),
                "topic_bytes": value.message.topic.len(),
                "payload_bytes": value.message.payload.length.get(),
            })
        }
        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
            SessionAction::Open {
                expected,
                clean_start,
                expiry,
                ..
            }
            | SessionAction::OpenWillAt {
                expected,
                clean_start,
                expiry,
                ..
            }
            | SessionAction::OpenAt {
                expected,
                clean_start,
                expiry,
                ..
            } => {
                json!({
                    "action": "Open",
                    "clean_start": clean_start,
                    "expiry": expiry_json(*expiry),
                    "expected_session": expected.map(|g|g.session.get().to_string()),
                })
            }
            SessionAction::EndWill {
                guard,
                expiry,
                observed_at,
                publish,
            } => {
                json!({
                    "action": "EndWill",
                    "session": guard.session.get().to_string(),
                    "opened_by": guard.opened_by.map(operation_text),
                    "expiry": expiry_json(*expiry),
                    "observed_at": observed_at.to_string(),
                    "publish": publish,
                })
            }
            SessionAction::Detach {
                guard,
                expiry,
                observed_at,
            } => {
                json!({
                    "action": "Detach",
                    "session": guard.session.get().to_string(),
                    "expiry": expiry_json(*expiry),
                    "observed_at": observed_at.to_string(),
                })
            }
            SessionAction::Expire {
                guard,
                detached,
                now,
            } => {
                json!({
                    "action": "Expire",
                    "session": guard.session.get().to_string(),
                    "detached_by": operation(detached.operation),
                    "deadline": detached.deadline.map(|n|n.to_string()),
                    "now": now.to_string(),
                })
            }
            SessionAction::Close { guard, reason } => {
                json!({
                    "action": "Close",
                    "session": guard.session.get().to_string(),
                    "opened_by": guard.opened_by.map(operation_text).unwrap_or_default(),
                    "reason": format!("{reason:?}"),
                })
            }
        },
        Recipe::ConsumeDelivery(c) => {
            json!({"delivery":delivery_text(c.delivery),"target":c.target.get().to_string()})
        }
        Recipe::ClaimDelivery(c) => {
            json!({
                "delivery": delivery_text(c.delivery),
                "target": c.target.get().to_string(),
                "packet_id": c.packet_id.get(),
            })
        }
        Recipe::FinishDelivery(c) => {
            json!({
                "delivery": delivery_text(c.delivery),
                "target": c.target.get().to_string(),
                "packet_id": c.packet_id.get(),
                "claim": operation_text(c.claim),
            })
        }
        _ => json!({}),
    }
}
/// The origin of a QoS 0 delivery as the journal names it.
pub(crate) fn qos0_origin(origin: Qos0Origin) -> String {
    match origin {
        Qos0Origin::Live(LiveOrigin::Volatile { publication }) => format!(
            "volatile/{}/{}/{}",
            publication.source.session.get(),
            publication.source.generation.get(),
            publication.ingress_order
        ),
        Qos0Origin::Live(LiveOrigin::Will { will }) => format!("will/{}", operation_text(will)),
        Qos0Origin::Live(LiveOrigin::Broker { .. }) => String::from("broker"),
        Qos0Origin::Consumed {
            delivery,
            operation: id,
        } => format!(
            "consumed/{}/{}",
            delivery_text(delivery),
            operation_text(id)
        ),
    }
}
fn operation_text(id: OperationId) -> String {
    format!(
        "{}/{}/{}/{}",
        id.incarnation().get(),
        id.epoch().get(),
        id.owner().get(),
        id.sequence().get()
    )
}
fn effect_text(id: EffectId) -> String {
    format!(
        "{}/{}/{}",
        id.epoch.get(),
        id.owner.get(),
        id.sequence.get()
    )
}
fn event_failure(_: std::io::Error) -> Failure {
    Failure::plain("events_unavailable")
}
fn nz(v: u32) -> NonZeroU32 {
    NonZeroU32::new(v).expect("fixed nonzero budget")
}

mod arrived;
mod behind;
mod certificates;
mod lane;
// The pure functions of the lifecycle choice are its specification: the
// check of every test build recomputes each decision with them, and the
// exploration keeps the first candidate, whose faults it must find; other
// builds use the queue, the kept bits and the conditions only.
#[allow(dead_code)]
mod lifecycle_queue;
mod peer_deadlines;
mod reading;
pub mod reload;
mod retiring;
pub(crate) mod room;
mod scalar_deadlines;
mod session_deadlines;
mod session_requests;
mod sessions;
mod sink;
mod start;
mod stop;
pub(crate) mod sys_tree;
pub(crate) mod timers;
pub(crate) mod turns;
mod wait_bound;
pub(crate) mod waiting_frames;
use arrived::Arrived;
use behind::Behind;
mod wide_line;
use lane::{Closes, Lane, Ordered, Park, Releases, Results};
use peer_deadlines::{PeerDeadline, PeerDeadlines};
use retiring::Retiring;
use room::{Outputs, RoomWatch};
use scalar_deadlines::WILL_DISCOVERY_THROTTLE;
use session_deadlines::{CHECKPOINT_LATE, CHECKPOINT_PERIOD, SessionDeadlines};
use session_requests::SessionRequests;
use sessions::Sessions;
pub use start::run;
pub(crate) use start::{STARTUP_BOUND, STOP_BOUND};
pub(crate) use stop::{Fewest, StopPhase, StopWait};
use turns::{ReadLine, Turns};
use waiting_frames::{FrameLink, waiting_frames};

#[cfg(all(test, not(loom)))]
#[path = "runtime_tests/replay/mod.rs"]
mod replay;
#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;

#[cfg(test)]
thread_local! {
    /// A defect a test plants in the runtime of its thread: an undecided
    /// answer of a lifecycle command is applied as a refusal.
    static UNDECIDED_LIFECYCLE_AS_REFUSED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the runtime of its thread: the session
    /// change of a lifecycle command whose connection is closed is dropped
    /// by the coordinator, after the owner applied it.
    static SUPPRESS_CLOSED_SESSION_CHANGE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the coordinator and the delivery shards
    /// of its thread (model `MReadyWork`, `mut-keep-flag-after-pop`): the
    /// pop of a work turn leaves the session's once-only flag set, so no
    /// later report queues another turn for it.
    pub(crate) static KEEP_WORK_FLAG_AFTER_POP: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// `model-trace`: the reply of the store a step of the coordinator
/// applies, as the `inline-lease` family records it: its operation and
/// `committed` (an admission's, or a Will's), `rejected`, `unknown` or `other`.
#[cfg(feature = "model-trace")]
fn trace_lease_reply(input: &Input) -> Option<(OperationId, &'static str)> {
    let Input::StoreResult {
        operation, reply, ..
    } = input
    else {
        return None;
    };
    let kind = match reply {
        StoreReply::Outcome(StoreOutcome::Committed(
            CommitFacts::PublicationAdmitted { .. } | CommitFacts::WillPublished { .. },
        )) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "rejected",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    };
    Some((*operation, kind))
}

/// `model-trace`: the session and the generations of a `takeover` run
/// (`models/takeover/README.md`, "Trace check"), and the binding its last
/// record observed.
#[cfg(feature = "model-trace")]
pub(super) struct TakeoverTrace {
    pub(super) session: SessionId,
    pub(super) old: ConnectionGeneration,
    pub(super) new: ConnectionGeneration,
    pub(super) bound: Option<ConnectionGeneration>,
    /// The connections' handles, the old one's first: each says whether
    /// `finish_close` removed its peer (`ConnCore::trace_removed`).
    pub(super) handles: [net::OutgoingHandle; 2],
    /// The frames whose Failed `finish_close` queued since it removed a
    /// peer of the run.
    pub(super) failed: Vec<String>,
    /// Whether the core's load of each task's `finished` returned true.
    pub(super) seen: [bool; 2],
}

#[cfg(all(test, feature = "model-trace"))]
impl TakeoverTrace {
    pub(super) fn new(
        session: SessionId,
        old: ConnectionGeneration,
        new: ConnectionGeneration,
        handles: [net::OutgoingHandle; 2],
    ) -> Self {
        Self {
            session,
            old,
            new,
            bound: Some(old),
            handles,
            failed: Vec::new(),
            seen: [false; 2],
        }
    }
}

/// `model-trace`: a frame of `connection` as a `takeover` record names it,
/// `<effect>@<session>:<generation>`.
#[cfg(feature = "model-trace")]
fn takeover_frame(effect: EffectId, connection: ConnectionKey) -> String {
    format!(
        "{}@{}:{}",
        crate::model_trace::effect(effect),
        connection.session.get(),
        connection.generation.get()
    )
}

/// `model-trace`: an input of a `takeover` run the owner is about to step.
#[cfg(feature = "model-trace")]
#[derive(Clone, Copy)]
enum TakeoverInput {
    Frame(&'static str, EffectId, ConnectionKey, &'static str),
    Closed(&'static str),
}

#[cfg(feature = "model-trace")]
impl Runtime<'_> {
    fn takeover_role(&self, generation: ConnectionGeneration) -> Option<&'static str> {
        let trace = self.takeover_trace.as_ref()?;
        if generation == trace.old {
            Some("old")
        } else if generation == trace.new {
            Some("new")
        } else {
            None
        }
    }

    fn takeover_record(action: &'static str, obs: serde_json::Value) -> crate::model_trace::Record {
        crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
    }

    /// A step of the core on `generation`, if it is one of the run's.
    fn trace_takeover(
        &self,
        generation: ConnectionGeneration,
        action: &'static str,
        mut obs: serde_json::Value,
    ) {
        let Some(role) = self.takeover_role(generation) else {
            return;
        };
        obs["conn"] = role.into();
        crate::model_trace::emit_in("takeover-core", || Self::takeover_record(action, obs));
    }

    /// The index of `generation` in the run, the old connection's 0.
    fn takeover_index(&self, generation: ConnectionGeneration) -> Option<usize> {
        match self.takeover_role(generation)? {
            "old" => Some(0),
            _ => Some(1),
        }
    }

    /// A Failed queued for a frame of a connection whose peer
    /// `finish_close` removed and whose close it has not queued yet: one
    /// frame the close fails.
    fn trace_close_failed(&mut self, effect: EffectId, connection: ConnectionKey) {
        if let Some(index) = self.takeover_index(connection.generation)
            && let Some(trace) = self.takeover_trace.as_mut()
            && trace.handles[index].removed()
        {
            trace.failed.push(takeover_frame(effect, connection));
        }
    }

    /// `finish_close` queued the close of `generation` after it removed
    /// its peer: the frames it failed, and whether the retiring pass's load
    /// of the task's `finished` returned true before. A ConnectionClosed queued without
    /// that removal is not this step and records nothing.
    fn trace_finish_close(&mut self, generation: ConnectionGeneration) {
        let Some(index) = self.takeover_index(generation) else {
            return;
        };
        let Some(trace) = self.takeover_trace.as_mut() else {
            return;
        };
        if !trace.handles[index].take_removed() {
            return;
        }
        let failed = std::mem::take(&mut trace.failed);
        let seen = trace.seen[index];
        self.trace_takeover(
            generation,
            "FinishClose",
            serde_json::json!({ "failed": failed, "seen": seen }),
        );
    }

    /// The retiring pass's load of `generation`'s `finished` returned
    /// true: the first time, a record that receives the task's flag.
    fn trace_seen_finished(&mut self, generation: ConnectionGeneration) {
        let Some(index) = self.takeover_index(generation) else {
            return;
        };
        let Some(trace) = self.takeover_trace.as_mut() else {
            return;
        };
        if std::mem::replace(&mut trace.seen[index], true) {
            return;
        }
        let role = if index == 0 { "old" } else { "new" };
        crate::model_trace::emit_in("takeover-core", || {
            Self::takeover_record(
                "Finished",
                serde_json::json!({ "conn": role, "finished": true }),
            )
            .recv(crate::model_trace::Cause::Named(format!("finished:{role}")))
        });
    }

    /// The core applied a receipt of a frame of `connection`.
    fn trace_collect(&self, effect: EffectId, connection: ConnectionKey, kind: &'static str) {
        let frame = takeover_frame(effect, connection);
        self.trace_takeover(
            connection.generation,
            "Collect",
            serde_json::json!({ "receipt": [frame, kind] }),
        );
    }

    /// The Will barrier of `connection`'s open was sent: its open began.
    fn trace_open_new(&self, connection: ConnectionGeneration) {
        let Some(trace) = self.takeover_trace.as_ref() else {
            return;
        };
        if connection == trace.new {
            self.trace_takeover(
                connection,
                "OpenNew",
                serde_json::json!({ "old_present": self.peers.contains_key(&trace.old) }),
            );
        }
    }

    fn takeover_input(&self, input: &Input) -> Option<TakeoverInput> {
        match input {
            Input::FrameResult {
                effect,
                connection,
                progress,
            } => {
                // Expired is not a step of MTakeoverInFlight.
                let kind = match progress {
                    FrameProgress::Written { .. } => "Complete",
                    FrameProgress::Failed => "Failed",
                    FrameProgress::Expired => return None,
                };
                Some(TakeoverInput::Frame(
                    self.takeover_role(connection.generation)?,
                    *effect,
                    *connection,
                    kind,
                ))
            }
            Input::ConnectionClosed { connection } => {
                Some(TakeoverInput::Closed(self.takeover_role(*connection)?))
            }
            _ => None,
        }
    }

    /// The owner applied an input: the record of a result or a close of
    /// the run's generations, and the open, when the session's binding
    /// became the new generation; each with the binding after the step.
    fn trace_owner_takeover(&mut self, input: Option<TakeoverInput>) {
        let Some((session, old, new, previous)) = self
            .takeover_trace
            .as_ref()
            .map(|trace| (trace.session, trace.old, trace.new, trace.bound))
        else {
            return;
        };
        let bound = self.owner.connection_of(session);
        let role = |generation: Option<ConnectionGeneration>| match generation {
            Some(g) if g == old => "old",
            Some(g) if g == new => "new",
            Some(_) => "other",
            None => "none",
        };
        match input {
            Some(TakeoverInput::Frame(conn, effect, key, kind)) => {
                crate::model_trace::emit_in("takeover-core", || {
                    Self::takeover_record(
                        "OwnerFrame",
                        serde_json::json!({
                            "conn": conn,
                            "frame": format!(
                                "{}@{}:{}",
                                crate::model_trace::effect(effect),
                                key.session.get(),
                                key.generation.get()
                            ),
                            "kind": kind,
                            "bound": role(bound),
                        }),
                    )
                });
            }
            Some(TakeoverInput::Closed(conn)) => {
                crate::model_trace::emit_in("takeover-core", || {
                    Self::takeover_record(
                        "OwnerClosed",
                        serde_json::json!({ "conn": conn, "bound": role(bound) }),
                    )
                });
            }
            None => {
                if bound == Some(new) && previous != bound {
                    crate::model_trace::emit_in("takeover-core", || {
                        Self::takeover_record("OwnerOpen", serde_json::json!({ "bound": "new" }))
                    });
                }
            }
        }
        if let Some(trace) = self.takeover_trace.as_mut() {
            trace.bound = bound;
        }
    }
}

/// The operation and the reply of a store result the owner is about to
/// step, when it answers a session open the owner holds, for the trace
/// check of `models/session-open-batch` (ADR 0072 §4). The reply is the one
/// the owner steps: after the runtime received it.
#[cfg(feature = "model-trace")]
fn trace_open_result(owner: &Owner, input: &Input) -> Option<(OperationId, &'static str)> {
    let Input::StoreResult {
        operation, reply, ..
    } = input
    else {
        return None;
    };
    if !matches!(
        owner.lifecycle_action_of(*operation),
        Some(
            SessionAction::Open { .. }
                | SessionAction::OpenAt { .. }
                | SessionAction::OpenWillAt { .. }
        )
    ) {
        return None;
    }
    let reply = match reply {
        StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "refused",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    };
    Some((*operation, reply))
}

/// The record of the owner's step of that result (`OwnerResult`): the reply
/// it stepped, whether the operation is still in flight after the step,
/// and the number of sessions the owner holds.
#[cfg(feature = "model-trace")]
fn trace_owner_result(
    owner: &Owner,
    traced: Option<(OperationId, &'static str)>,
) -> Option<crate::model_trace::Record> {
    let (id, reply) = traced?;
    let obs = json!({
        "op": crate::model_trace::operation(id),
        "reply": reply,
        "live": owner.lifecycle_operation_is_live(id),
        "sessions": owner.session_status().sessions,
    });
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        "OwnerResult",
        obs,
    ))
}

/// The answer the runtime of this thread applies, under the planted defect.
#[cfg(test)]
fn undecided_lifecycle_as_refused(reply: StoreReply) -> StoreReply {
    if UNDECIDED_LIFECYCLE_AS_REFUSED.with(std::cell::Cell::get)
        && reply == StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
    {
        return StoreReply::Outcome(StoreOutcome::RejectedCertain(
            mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
        ));
    }
    reply
}

/// One and a half Keep Alive, in milliseconds: the silence after which a
/// connection is closed (MQTT-3.1.2-22, with the client's value per
/// MQTT-3.2.2-22).
#[inline]
fn keep_alive_ms(keep_alive: u16) -> u64 {
    #[cfg(feature = "mutants")]
    if crate::mutant::active(crate::mutant::Mutant::KeepAliveFactorDoubled) {
        return u64::from(keep_alive) * 3000;
    }
    u64::from(keep_alive) * 1500
}

/// An assigned ClientID: `prefix`, then 128 random bits written as
/// Mosquitto writes them (8-4-4-4-12 uppercase hexadecimal digits).
fn assigned_client_id(prefix: &str) -> Result<String, Failure> {
    use std::fmt::Write as _;
    let mut bits = [0u8; 16];
    #[cfg(test)]
    let drawn =
        ASSIGNED_ID_BITS.with(|seam| seam.borrow_mut().as_mut().map(|draw| draw(&mut bits)));
    #[cfg(not(test))]
    let drawn: Option<()> = None;
    if drawn.is_none() {
        getrandom::fill(&mut bits).map_err(|_| Failure::plain("random_unavailable"))?;
    }
    let mut id = String::with_capacity(prefix.len() + 36);
    id.push_str(prefix);
    for (index, byte) in bits.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        let _ = write!(id, "{byte:02X}");
    }
    Ok(id)
}

/// A draw of the bits of an assigned ClientID (tests of collisions).
#[cfg(test)]
pub(crate) type AssignedIdDraw = Box<dyn FnMut(&mut [u8; 16])>;

#[cfg(test)]
thread_local! {
    /// Draws the bits of the next assigned ClientIDs in place of the
    /// system's random source (tests of collisions).
    pub(crate) static ASSIGNED_ID_BITS: std::cell::RefCell<Option<AssignedIdDraw>> =
        const { std::cell::RefCell::new(None) };
}
