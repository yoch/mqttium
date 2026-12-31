//! One bounded owner reactor, independent socket tasks and a single SQLite writer.
use crate::capacities::{Capacities, MOST_READS};
use crate::events::lifecycle::Named;
use crate::session_time::{BrokerClock, CivilClock};
#[cfg(test)]
use crate::settings::{CAPACITY_WAIT, CONNECT_DEADLINE};
use crate::{
    codec::{self, Bounds, Packet, Version},
    events::{Events, delivery_text, operation, operation_text, qos0_origin},
    net,
    receiving::Terminal,
    security::{self, ListenerId, Security, SecurityMode},
    service_manager::ServiceManager,
    topic_aliases::{Aliases, TopicAliases},
    writer::{
        Boot, ControlRequest, ControlResponse, DirectWriter, Failure, Hooks, Request, Response,
        Session, StoreHandle, Writer,
    },
};
use mqttiumd_contract::capacity::{PayloadBytes, Resource, WakeCondition, WorkUnits};
use mqttiumd_contract::command::{DeliveryCause, Recipe};
use mqttiumd_contract::effects::{
    CloseReason, Effect, EffectSink, FrameProgress, Input, OwnedEffect, OwnerAuthority,
    RecoveredFact, SubmitBlock, SubmitResult,
};
use mqttiumd_contract::flat_map::{ScopedSeqMap, SegmentedMap, SegmentedSet};
use mqttiumd_contract::ids::{
    AccountId, ConnectionGeneration, ConnectionKey, DeliveryId, EffectId, EffectSeq,
    LogicalDuration, LogicalOwnerId, LogicalTime, OperationId, OperationSeq, OutboundPacketId,
    RunEpoch, SessionId, StoreIncarnation,
};
#[cfg(test)]
use mqttiumd_contract::ids::{DeadlineToken, Revision};
use mqttiumd_contract::live::Line;
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{InboundPacket, OutboundFrame, Qos, SharedBytes};
#[cfg(feature = "test-hooks")]
use mqttiumd_contract::pubsub::WorkItem;
use mqttiumd_contract::pubsub::{PubackTarget, Qos0DropReason, Qos0Origin};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply,
};
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionDetachment, SessionEndReason, SessionExpiry, SessionGuard,
};
use mqttiumd_contract::step::{StepOutcome, TurnGrant};
use mqttiumd_contract::will::WillState;
use mqttiumd_core::connect_cutoff::{Cutoff, Waited, cutoff};
use mqttiumd_core::filter_hash::FilterKey;
use mqttiumd_core::owner::{
    ChangesInFlight, LifecycleBarrier, Owner, OwnerConfig, PublishRefusal, RefusedPublish,
};
use mqttiumd_core::times::{self, ReadDeferral};
use mqttiumd_store_api::{ReadError, ReadPhase};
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
// One FIFO with reserved capacity for accepted writer requests and due deadlines.
const WRITER_INPUTS: usize = crate::writer::QUEUE;

/// The reads of stored work admitted at once: one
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
fn retained_in_flight(in_flight: usize) -> usize {
    crate::writer::GROUP.min(in_flight / 2)
}
/// The messages of the clients with the writer at once: as many as four
/// commits take, since every other command is executed behind them, and all
/// but an eighth of the writer's commands at most, the rest is for the others
/// (`Owner::set_messages_in_flight`).
fn messages_in_flight(in_flight: usize) -> usize {
    (4 * crate::writer::GROUP).min(in_flight - in_flight / 8)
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

/// How long a deadline charged to the peer and deferred to read what the
/// peer sent waits before it is judged again (`Peer::read_grace`): the
/// coordinator's passes for one such deadline are bounded by one per step
/// over its grace, and a packet recorded meanwhile is served at the
/// signal of its lane, not at the step.
pub(crate) const READ_DEFER_STEP: Duration = Duration::from_nanos(times::STEP_NS);
/// How long a deadline charged to the peer, past its instant, may wait
/// for the transport to read what the peer sent (`Peer::read_grace`),
/// from its first deferral. Fixed, and independent of the partial-packet
/// timeout (`mqttiumd_partial_packet_timeout`, up to an hour): tied to it,
/// it would let a peer hold an unauthenticated connection, or one past its
/// Keep Alive, that long past its deadline.
#[cfg(test)]
pub(crate) const READ_DEFER_GRACE: Duration = Duration::from_nanos(times::GRACE_NS);
/// Bounded fallback deadline for retiring a closing peer whose terminal
/// `DISCONNECT` / refusal `CONNACK` frame cannot flush onto a genuinely
/// stalled socket; healthy sockets retire immediately upon that frame's own
/// `Written::Complete` receipt.
pub(crate) const CLOSE_FLUSH_FALLBACK: Duration = times::CLOSE_FLUSH_FALLBACK;
/// How long a maintenance request the store deferred (a `log` store at the
/// cap of its second segment while the checkpoint image is written, or a
/// medium with no room) waits before it is sent again.
pub(crate) const MAINTENANCE_DEFERRED: Duration = Duration::from_millis(100);
/// How long the owner waits for the answer to a session open before its
/// one prompt resolution (ADR 0071): a third of [`crate::settings::CONNECT_DEADLINE`], so a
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
/// (one second under the default [`crate::settings::CONNECT_DEADLINE`]), and never longer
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
        // The core names the publisher (`Owner::next_woken_publisher`).
        WakeCondition::ReceiversReady | WakeCondition::TurnGranted => false,
    }
}

/// Closing and terminal facts applied by one pass over the inputs. With
/// the ordinary inputs of the same pass they stay under the effect box.
const PASS_FACTS: usize = 16;
/// The periodic wait cap restored by comparison tests.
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
/// A summary of the observations counted is written this long after the
/// first pass that found one unwritten.
const COUNTERS_INTERVAL: Duration = Duration::from_secs(1);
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
    /// Whether the coordinator of this thread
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
    /// Packet identifiers held by the delivery table.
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
    /// when there were more; with as many where the configuration gives no
    /// number.
    #[must_use]
    pub fn within_sessions(self, capacities: &Capacities) -> (Self, Option<String>) {
        if !self.written {
            return (Self::unset(capacities).with_settings(self.settings), None);
        }
        match capacities.connections(self.connections) {
            (_, None) => (self, None),
            (sessions, warning) => (Self::new(sessions).with_settings(self.settings), warning),
        }
    }

    /// The limits of a configuration that allows `connections` at most, or that
    /// says nothing of them.
    #[must_use]
    pub fn of(connections: Option<usize>, capacities: &Capacities) -> Self {
        connections.map_or_else(|| Self::unset(capacities), Self::new)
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

    /// These limits, for a store that holds `messages` at its start: when the
    /// run may have fewer, the owner still has the place to read them.
    #[must_use]
    pub fn holding(mut self, messages: u64) -> Self {
        let held = u32::try_from(messages).unwrap_or(u32::MAX);
        let capacity = &mut self.settings.capacities.stored_messages;
        *capacity = held.max(*capacity);
        self.outgoing_bindings = self.settings.capacities.delivery_rows();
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
    pub storage_mode: crate::stored_memory::StorageMode,
    /// The listeners, in the order of the configuration.
    pub listeners: Vec<crate::security::ParsedListener>,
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
    /// The time at which the Will that its open takes back would be published.
    takes_back_before: Option<u64>,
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
#[derive(Clone)]
struct AppliedSessionChange {
    operation: OperationId,
    connection: Option<ConnectionGeneration>,
    client_id: mqttiumd_contract::packet::SharedBytes,
    change: SessionChange,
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
    message_sweep: message_sweep::MessageSweep,
    /// The kept part of a wait's bound (`wait_bound::WaitBound`),
    /// discarded once one of its inputs changed (`Runtime::scalars_moved`).
    wait_bound: std::cell::Cell<wait_bound::WaitBound>,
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
    anchor: clock_anchor::ClockAnchor,
    /// The expiry timers of the detached sessions, their deadlines, earliest
    /// first, and the boot-time timer armed at the earliest
    /// (`session_deadlines::SessionDeadlines`).
    session_deadlines: SessionDeadlines,
    /// Every waiting lifecycle operation (opens, close, Will end and
    /// detach intents, due expiries) and the choice of the next set to
    /// admit (`lifecycle_queue::waiting::LifecycleQueue`, ADR 0069).
    lifecycle: lifecycle_queue::waiting::LifecycleQueue,
    last_expiry_inventory: Option<(usize, bool)>,
    #[cfg(test)]
    _authority: OwnerAuthority,
    owner: Owner,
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
    /// Which connections a pass visits, and which of them first.
    visits: visits::Visits,
    pending_peers: PendingPeers,
    capacity_waiters: usize,
    retiring: Retiring,
    /// The clients' phase of the stop has begun: an end may be left to the
    /// next start (`left_to_the_next_start`).
    stopping: bool,
    sessions: Sessions,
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
    /// Will read in flight and the whole page quota. Read
    /// for the reply room before each step (`reply_room`) and by the sink
    /// (`Sink::writer_reply_room`); recomputed and compared before every
    /// step in test builds (`check_writer_pending`).
    writer_pending: usize,
    last_will_deferred: Option<(OperationId, mqttiumd_core::owner::WillDeferredReason)>,
    next_session_request: u64,
    generation: ConnectionGeneration,
    scratch_incoming: VecDeque<net::Incoming>,
    scratch_written: Vec<net::Written>,
    scratch_progress: Vec<net::WireProgress>,
    scratch_responses: Vec<Response>,
    /// The per-session queue bound's journal: receivers skipped and not
    /// yet recorded, and when each session's last record was written.
    queue_dropped: QueueDroppedJournal,
    /// What the sink of a dispatch leaves to `after_dispatch`.
    handed: dispatch::Handed,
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
    /// The inputs that the core could not take yet.
    deferred_inputs: line::Line,
    /// The places of the ordinary lane a business packet leaves free
    /// (`business_waits`): the profile's control reserve, or every place
    /// while a policy reload has not swapped, so that no business packet
    /// is read between its flush and its request (`reload_progress`).
    business_reserve: usize,
    /// A packet waits in `deferred_inputs` for room in the effect box.
    effects_awaited: bool,
    /// Whose turn it is among the messages that wait for the wide command in
    /// flight.
    wide: wide_line::WideLine,
    /// The operations that wait for the subscription changes went before the
    /// one at the head of `deferred_inputs`: that one goes next
    /// (`head_lets_others_go`).
    others_went: bool,
    /// When the broker last ended an exchange or applied an answer of the
    /// store, and when the head of `deferred_inputs` last left. A connection
    /// that waits for a credit, or its end for what it has in that line
    /// (`EndWait`), is closed only when nothing of the kind happened for
    /// [`crate::settings::CAPACITY_WAIT`]: a wait behind other work that progresses is
    /// pressure, however long it lasts.
    progress_at: peer_deadlines::Progress,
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
    /// An input waits for room for the answer of a business request
    /// (`Owner::set_reply_room`): the next disposition of a business
    /// answer takes the refused inputs of every lane back.
    reply_room_waits: bool,
    /// `ControlResponse::Barrier` answers received (shutdown only).
    control_barriers_answered: u64,
    /// Lifecycle/Will `ResolveAndFence` effect IDs currently tracked in the
    /// core's outbox: preserved until removed from the outbox so a stale
    /// lifecycle probe never falls through to the business lane even if its
    /// `Finished` record is evicted from the bounded finished ring.
    outbox_lifecycle_resolves: BTreeSet<EffectId>,
    session_changes: session_changes::SessionChanges,
    session_cardinality_dirty: bool,
    last_session_cardinality: Option<[usize; 13]>,
    stored_reads: StoredReads,
    /// Who holds the room that a read or a message lacks.
    room: RoomWatch,
    /// The sessions whose work turn found no place in the ordinary lane,
    /// oldest first.
    pending_work: Turns,
    queued_work_sessions: SegmentedSet<SessionId>,
    timers_dirty: bool,
    receipt_pressure_blocked: bool,
    last_work_scan: Instant,
    last_will_scan: Instant,
    last_maintenance_flush: Instant,
    maintenance_needed: bool,
    /// What a receipt collection could do when a refusal last asked for
    /// maintenance (`collection_eligibility`).
    maintenance_asked: Option<(u64, Option<(usize, usize)>)>,
    started: Instant,
    #[cfg(feature = "test-hooks")]
    hooks: Hooks,
    #[cfg(feature = "test-hooks")]
    held_for_hooks: HeldForHooks,
    retained_output: crate::retained_output::RetainedOutput,
    frames: ScopedSeqMap<EffectId, PendingFrame>,
    puback_observation: u64,
    #[cfg(test)]
    test_controls: TestControls,
}
/// The places left in the ordinary lane, `reservations` counted as taken.
#[inline]
fn ordinary_room(inputs: &Ordered, reservations: usize, limit: usize) -> usize {
    limit.saturating_sub(inputs.ordinary() + reservations)
}
/// The most work turns in the ordinary lane, those refused and set aside
/// included; the other sessions wait in `pending_work`. The packet of another
/// client finds so many before it at most, and a release is offered to so many,
/// however many sessions one message made ready. A session that has more to
/// send takes its next turn at the front, for as long as its window lets it.
const LANE_TURNS: usize = 64;
/// Whether the ordinary lane, with `room` places free, takes one more of the
/// `turns`.
#[inline]
fn turn_room(room: usize, turns: &SegmentedSet<SessionId>) -> bool {
    room != 0 && turns.len() < LANE_TURNS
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

    fn session_now(&self) -> Result<u64, Failure> {
        self.clock
            .now()
            .map(|now| now.logical)
            .map_err(|e| Failure::plain(e.code()))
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

    /// At an orderly stop (`QueueDroppedJournal::flush`).
    fn flush_queue_dropped(&mut self) -> Result<(), Failure> {
        let most = self.limits.settings.max_queued_messages;
        self.queue_dropped
            .flush(&mut self.owner, &self.events, most)
    }

    /// The handshake of `generation` ended at `at`, after `elapsed`. The time
    /// of its CONNECT starts there: that of the handshake was its own.
    fn authenticated(
        &mut self,
        generation: ConnectionGeneration,
        at: Instant,
        elapsed: Duration,
    ) -> Result<(), Failure> {
        let at = self.elapsed_ns(at);
        if let Some(peer) = self.peers.get_mut(&generation) {
            if peer.is_arriving()
                && let Some(on) = self.listeners.get_mut(peer.listener.index())
            {
                on.arriving -= 1;
            }
            peer.created_ns = at;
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
        if let Input::EndAbsentSession { guard, .. } = &input {
            if !self.lifecycle.holds(&input) {
                // The revocation supersedes a waiting expiry of its
                // session: the waiting expiries stay within their bound,
                // and none is left stale behind it. The expiry timer stays
                // marked queued: the session's end retires it.
                self.lifecycle.cancel_expiries(guard.session);
                if self.lifecycle.expiries_waiting() >= self.limits.capacities().sessions() {
                    return Err(Failure::plain("expiry_input_budget"));
                }
                self.session_deadlines.ends_otherwise(guard.session);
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
            if self.inputs.of_writer() >= WRITER_INPUTS {
                return Err(Failure::plain("writer_input_budget"));
            }
        } else if matches!(input, Input::Deadline { .. }) {
            if self.inputs.deadlines() >= DEADLINE_INPUTS {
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
            || self.deferred_inputs.packets_of(generation)
                >= usize::from(self.limits.settings.window())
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
                || self.deferred_inputs.all().any(of)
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

    /// A packet of `conn` left the line: the end that waits for it is looked at.
    fn packet_left_line(&mut self, conn: ConnectionGeneration) {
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
        self.deferred_inputs.all().any(|deferred| {
            matches!(deferred, Input::Packet {
                connection: waiting,
                packet: InboundPacket::Publish { packet_id: Some(id), .. },
                ..
            } if *waiting == connection && id == packet_id)
        })
    }

    /// Behind those of its connection, in the line or aside.
    fn push_deferred_back(&mut self, input: Input) {
        if self.deferred_inputs.push_back(input) {
            self.offer_wide_place(None);
        }
    }

    /// Back to the head, behind the page of a Will that waits there. The
    /// deadlines of the retained messages kept go in their order.
    fn push_deferred_front(&mut self, input: Input) {
        let page = usize::from(self.deferred_inputs.holds_will_page());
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
        let head = self.deferred_inputs.pop_front()?;
        if let Some(conn) = deferral_connection(&head) {
            self.packet_left_line(conn);
        }
        Some(head)
    }

    /// Advances a SUBSCRIBE or UNSUBSCRIBE served as several requests of
    /// the core: gives the core the next unit request once the previous one
    /// is answered, then sends the one acknowledgement of the whole. What
    /// cannot be done now (no room in the lane, a full output lane) is done
    /// on a later turn.
    fn serve_requests(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let room = self.ordinary_room();
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let Some(cold) = p.cold.as_mut() else {
            return Ok(());
        };
        if cold.closing().is_some() {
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
        let sent = p.io.try_send_outgoing(write);
        if sent.is_ok() {
            let notify_session = (!unsubscribe).then_some(p.session).flatten();
            cold.requests = None;
            p.arrived.answered(length, kept);
            p.gc_cold();
            self.progress = self.progress.wrapping_add(1);
            if let Some(session) = notify_session {
                self.owner.owe_suback(session, false);
                self.notify_work(session)?;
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
            let park = self.park(need);
            self.deferred_inputs.refused(Some(park));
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
            self.deferred_inputs.rest();
            self.push_deferred_front(packet);
            if self.deferred_inputs.holds_read_of_wills() && self.head_waits_for_a_client() {
                self.will_read_goes_past();
            }
        } else {
            self.push_deferred_back(packet);
        }
    }
    fn ordinary_room(&self) -> usize {
        let reserved = self.ordinary_reserved();
        ordinary_room(&self.inputs, reserved, self.limits.ordinary_inputs)
    }

    /// The places of the ordinary lane that what waits elsewhere will take.
    #[inline]
    fn ordinary_reserved(&self) -> usize {
        self.places_of_deferred() + self.will_connects.len() + self.ack_inputs.len()
    }

    fn writer_input(input: &Input) -> bool {
        matches!(
            input,
            Input::StoreResult { .. } | Input::WorkPage { .. } | Input::WillPage { .. }
        )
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
    /// Reads the message clock into the owner before the first selection
    /// of a drain that has work, when anything can depend on it.
    fn refresh_message_clock(&mut self) -> Result<(), Failure> {
        let needs_clock = cfg!(any(test, feature = "test-hooks"))
            || self.message_clock_needed
            || self.message_last_time.is_none()
            || self.owner.has_expiring_messages();
        if needs_clock || self.owner.will_discovery_owed() {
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
                self.rearm_ready_work(first, false);
                for target in extra {
                    self.rearm_ready_work(target, false);
                }
            }
        }
        Ok(())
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
                self.inputs.deadlines() < DEADLINE_INPUTS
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
    /// Replaces the coordinator's access policy: its one swap entry point.
    /// The core owner's receiver selection reads the same snapshot, and
    /// every route's coverage is computed again under it before the next
    /// selection. What a connection was given and has not begun to send is
    /// judged here too.
    fn swap_access(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.owner.set_access(policy.clone());
        for peer in self.peers.values() {
            if let Some(session) = peer.session {
                let owner = &self.owner;
                let reads = |topic: &[u8]| owner.may_read(session, topic);
                let refused = peer.io.judge_exchanges(reads);
                self.owner.lines_refused(session, refused);
            }
        }
        self.access = policy;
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
            let told = if let Some(limit) = before_connack {
                let bytes = codec::session_refusal_for(version, 0x87)
                    .map_err(|_| Failure::plain("connack_authorization_reason"))?;
                bytes.len() <= limit
                    && (peer.io)
                        .try_send_outgoing(net::Write {
                            correlation: None,
                            bytes: net::FrameBytes::from(bytes),
                            payload: None,
                            expiry: None,
                            report: net::WriteReport::Complete,
                            live: None,
                        })
                        .is_ok()
            } else {
                peer.tell_disconnect(0x87)
            };
            if told {
                #[cfg(feature = "mutants")]
                let kept_open = before_connack.is_some()
                    && version == Version::V5
                    && crate::mutant::active(crate::mutant::Mutant::AuthorizationRefusalKeptOpen);
                #[cfg(feature = "mutants")]
                if kept_open {
                    self.pending_peers.insert(generation);
                    return Ok(());
                }
                return self.closing_reply(generation, "not_authorized");
            }
        }
        self.close(generation, "not_authorized")
    }

    /// The core refused a PUBLISH before any admission. A client of MQTT 3.1.1
    /// is not told, nor is any at QoS 0: the journal is.
    #[cold]
    fn journal_publish_refused(&self, refused: &RefusedPublish) -> Result<(), Failure> {
        self.counted()
            .emit_with("publish_refused", || {
                let mut details = json!({"qos": refused.qos.to_wire()});
                let topic = String::from_utf8_lossy(refused.topic.as_slice());
                crate::events::insert_text(&mut details, "topic", &topic);
                details["cause"] = match refused.refusal {
                    PublishRefusal::NotAuthorized => "not_authorized",
                    PublishRefusal::OverSizeLimit => {
                        let limit = self.limits.settings.message_size_limit.unwrap_or_default();
                        details["payload_bytes"] = refused.payload_bytes.to_string().into();
                        details["limit_bytes"] = limit.to_string().into();
                        "message_size_limit"
                    }
                }
                .into();
                json!({"connection": refused.connection.get().to_string(), "details": details})
            })
            .map_err(event_failure)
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
        let told = if code == "packet_too_large" {
            ("PacketTooLarge", 0x95)
        } else {
            ("MalformedHeader", 0x81)
        };
        self.close_told(generation, told, code)
    }

    /// Ends a connection with `code`. The journal has why, and so has an MQTT 5
    /// client that holds its CONNACK: a DISCONNECT with the reason, when it takes it.
    fn close_told(
        &mut self,
        generation: ConnectionGeneration,
        (name, reason): (&'static str, u8),
        code: &'static str,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "packet_refused",
                json!({"connection":generation.get().to_string(),
                    "details":{"code":name,"reason":reason}}),
            )
            .map_err(event_failure)?;
        if let Some(p) = self.peers.get_mut(&generation)
            && p.closing().is_none()
            && p.tell_disconnect(reason)
        {
            return self.closing_reply(generation, code);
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
            .held_for_hooks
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
        } else if !p.served()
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
                && p.served()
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

struct Sink<'a, 'b> {
    writer: &'a mut StoreHandle<'b>,
    peers: &'a mut PeerTable,
    /// `Runtime::incumbents`.
    incumbents: &'a SegmentedMap<SessionId, ConnectionGeneration>,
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
    /// The page of a Will waits in the common line, with the room of an answer.
    will_page_waits: bool,
    frames: &'a mut ScopedSeqMap<EffectId, PendingFrame>,
    /// What the live messages give back.
    live: &'a net::LiveTotals,
    /// Read, never copied: the sink is built at every step.
    limits: &'a Limits,
    close: &'a mut Vec<(ConnectionGeneration, &'static str)>,
    output_ended: &'a mut Vec<ConnectionGeneration>,
    mark_pending_peers: &'a mut Vec<ConnectionGeneration>,
    /// The session clock: that of a closing reply it queues.
    clock: &'a BrokerClock,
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
/// Will read and the whole page quota.
#[cfg(test)]
fn writer_pending_of(in_flight_limit: usize, inflight: usize, will_read: bool) -> usize {
    let pages = page_quota(in_flight_limit);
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

mod accept;
mod answers;
mod applied;
mod arrived;
mod behind;
mod capacity;
mod certificates;
mod clock_anchor;
mod connect;
mod connect_time;
mod connection_limit;
mod dispatch;
mod drain;
mod ending;
mod facts;
mod given;
#[cfg(feature = "test-hooks")]
mod hook_controls;
mod idle;
mod lane;
// The pure functions of the lifecycle choice are its specification: the
// check of every test build recomputes each decision with them, and the
// exploration keeps the first candidate, whose faults it must find; other
// builds use the queue, the kept bits and the conditions only.
mod lifecycle;
#[allow(dead_code)]
mod lifecycle_queue;
mod line;
mod listener;
mod message_sweep;
mod peer;
mod peer_deadlines;
mod prefix;
mod publishers;
mod queue_dropped;
mod reading;
mod received;
pub mod reload;
mod retiring;
pub(crate) mod room;
mod scalar_deadlines;
mod sealed;
mod session_changes;
mod session_deadlines;
mod session_ends;
mod session_requests;
mod sessions;
mod sink;
mod start;
mod stop;
mod stored_reads;
pub(crate) mod sys_tree;
mod takeover;
#[cfg(feature = "model-trace")]
mod takeover_trace;
#[cfg(test)]
mod test_controls;
pub(crate) mod timers;
mod turn;
pub(crate) mod turns;
mod verdict;
mod visit;
mod visits;
mod wait_bound;
pub(crate) mod waiting_frames;
use arrived::Arrived;
use behind::Behind;
mod wide_line;
mod will_connects;
mod will_reads;
mod work;
mod writer_results;
mod written;
use dispatch::sink_of;
use facts::StepFacts;
#[cfg(feature = "test-hooks")]
use hook_controls::*;
use lane::{Closes, Lane, Ordered, Park, Releases, Results};
use listener::ListenerRuntime;
use peer::*;
use peer_deadlines::{PeerDeadline, PeerDeadlines};
#[cfg(test)]
use prefix::raw_publish_id;
use prefix::{PrefixDecision, ShadowWindow};
#[cfg(test)]
use queue_dropped::QUEUE_DROPPED_INTERVAL;
use queue_dropped::QueueDroppedJournal;
use retiring::Retiring;
use room::{Outputs, RoomWatch};
use scalar_deadlines::WILL_DISCOVERY_THROTTLE;
use session_changes::Order;
use session_deadlines::{ExpiryTimer, SessionDeadlines};
use session_requests::SessionRequests;
use sessions::Sessions;
pub use start::run;
pub(crate) use stop::{Fewest, StopPhase, StopWait};
use stored_reads::StoredReads;
#[cfg(test)]
use test_controls::TestControls;
use turns::{ReadLine, Turns};
use verdict::Refusal;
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
    /// A defect a test plants in the coordinator
    /// of its thread (model `MReadyWork`, `mut-keep-flag-after-pop`): the
    /// pop of a work turn leaves the session's once-only flag set, so no
    /// later report queues another turn for it.
    pub(crate) static KEEP_WORK_FLAG_AFTER_POP: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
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
    pub(super) handles: [net::TakeoverHandle; 2],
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
        handles: [net::TakeoverHandle; 2],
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
impl Runtime<'_> {}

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
    times::keep_alive_ms(keep_alive)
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
