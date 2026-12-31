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
impl Runtime<'_> {
    #[inline]
    fn origin(&self) -> (StoreIncarnation, RunEpoch, LogicalOwnerId) {
        (self.incarnation, self.epoch, LogicalOwnerId::new(0))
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

    /// At an orderly stop (`QueueDroppedJournal::flush`).
    fn flush_queue_dropped(&mut self) -> Result<(), Failure> {
        let most = self.limits.settings.max_queued_messages;
        self.queue_dropped
            .flush(&mut self.owner, &self.events, most)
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
}

/// The core's work budget exhausted: the run stops (cold).
#[cold]
#[inline(never)]
fn core_exhausted() -> Failure {
    Failure::plain("core_exhausted")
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
mod clocks;
mod connect;
mod connect_time;
mod connection_limit;
mod deadlines;
mod deferral;
mod dispatch;
mod drain;
mod ending;
mod facts;
mod given;
#[cfg(feature = "test-hooks")]
mod hook_controls;
mod idle;
mod lane;
mod lifecycle;
// The pure functions of the lifecycle choice are its specification: the
// check of every test build recomputes each decision with them, and the
// exploration keeps the first candidate, whose faults it must find; other
// builds use the queue, the kept bits and the conditions only.
#[allow(dead_code)]
mod lifecycle_queue;
mod limits;
mod line;
mod listener;
mod message_sweep;
mod named;
mod peer;
mod peer_deadlines;
mod prefix;
mod publishers;
mod queue_dropped;
mod reading;
mod received;
mod refusals;
pub mod reload;
mod requests;
mod retiring;
pub(crate) mod room;
mod scalar_deadlines;
mod sealed;
mod seams;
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
mod wide_line;
mod will_connects;
mod will_reads;
mod work;
mod writer_results;
mod written;

use accept::Newcomer;
#[cfg(test)]
use answers::Reserved;
use applied::AppliedSessionChange;
use arrived::Arrived;
use behind::Behind;
#[cfg(test)]
use capacity::LANE_TURNS;
use capacity::{ordinary_room, park_released, turn_room};
#[cfg(test)]
pub(crate) use connect::ASSIGNED_ID_BITS;
pub use connect::ConnectAdmission;
use connect::PendingSession;
use deadlines::keep_alive_ms;
pub(crate) use deadlines::{
    CLOSE_FLUSH_FALLBACK, MAINTENANCE_DEFERRED, READ_DEFER_STEP, RESOLUTION_DELAY,
    open_resolution_delay_for,
};
#[cfg(test)]
pub(crate) use deadlines::{OPEN_RESOLUTION_DELAY, READ_DEFER_GRACE, open_resolution_delay};
#[cfg(test)]
use deferral::{business_connection, writer_pending_of};
use deferral::{business_header, closing_generation, deferral_connection, input_connection};
use dispatch::sink_of;
use facts::StepFacts;
#[cfg(feature = "test-hooks")]
use hook_controls::*;
use idle::IDLE_TICK;
#[cfg(test)]
use idle::TIMER_FALLBACK_RECHECK;
use lane::{Closes, Lane, Ordered, Park, Releases, Results};
#[cfg(any(test, feature = "test-hooks"))]
use limits::IN_FLIGHT;
pub use limits::Limits;
#[cfg(not(test))]
use limits::reply_storage_taken;
use limits::{
    ACK_SHARE, BOUNDS, DEADLINE_INPUTS, LIFECYCLE_IN_FLIGHT, LIFECYCLE_LIMITS,
    LIFECYCLE_RESOLVE_IN_FLIGHT, LIFECYCLE_STEP_EFFECTS, SESSION_EXPIRY_PER_TURN, WRITER_INPUTS,
    messages_in_flight, page_quota, retained_in_flight,
};
#[cfg(test)]
use limits::{
    CLOSING_INPUTS, CONNECTIONS, CONTINUATIONS, FORCE_REPLY_ROOM, REPLY_STORAGE_TAKEN,
    TERMINAL_INPUTS, reply_storage_taken,
};
use listener::ListenerRuntime;
pub(crate) use named::FrameKind;
use named::{effect_text, frame_info, hex_domain, puback_fields, recipe_details};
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
use sealed::{CloseIntent, ClosingGeneration};
pub(crate) use seams::note_end_visited;
#[cfg(test)]
use seams::{
    DEFERRED_RETRIES_REFUSED, DRAIN_BUDGET, RESOLUTIONS_UNBOUNDED, SETTLES_IN_TESTS,
    SKIPS_EMPTY_SWEEPS_IN_TESTS, SUPPRESS_CLOSED_SESSION_CHANGE, THROTTLES_MAINTENANCE_IN_TESTS,
    UNDECIDED_LIFECYCLE_AS_REFUSED, WORK_TURNS, undecided_lifecycle_as_refused,
};
#[cfg(test)]
pub(crate) use seams::{
    END_VISITED, KEEP_WORK_FLAG_AFTER_POP, SETTLE_WALKED, UNCAPPED_IDLE, WAIT_BOUNDS,
};
use seams::{skips_empty_message_expiry_sweeps, throttles_maintenance};
use session_changes::Order;
use session_deadlines::{ExpiryTimer, SessionDeadlines};
use session_requests::SessionRequests;
use sessions::Sessions;
use sink::Sink;
pub use start::run;
pub(crate) use stop::{Fewest, StopPhase, StopWait};
use stored_reads::StoredReads;
#[cfg(feature = "model-trace")]
use takeover_trace::{
    TakeoverInput, TakeoverTrace, takeover_frame, trace_open_result, trace_owner_result,
};
#[cfg(test)]
use test_controls::TestControls;
#[cfg(test)]
use turn::COUNTERS_INTERVAL;
pub(crate) use turn::{PassEnd, Runnable};
use turns::{ReadLine, Turns};
use verdict::Refusal;
use waiting_frames::{FrameLink, waiting_frames};
use will_connects::PendingWillConnect;
use written::PendingFrame;

#[cfg(all(test, not(loom)))]
#[path = "runtime_tests/replay/mod.rs"]
mod replay;
#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
