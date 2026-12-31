//! Exclusive SQLite worker. A closed socket never cancels an accepted command.
use crate::capacities::{Capacities, run_limits};
use crate::events::{CommandKind, Events, UndecidedCause, operation};
use crate::service_manager::ServiceManager;
use crate::session_time::{
    BrokerClock, CivilClock, ClockStart, SessionClock, SystemClock, start_reading,
};
use crate::stored_memory::{StorageMode, io_cause};
use mqttiumd_contract::command::{InlineClaim, Recipe, StartupNonce, Target};
use mqttiumd_contract::effects::{Effect, OwnedEffect};
use mqttiumd_contract::ids::{
    ConnectionGeneration, EffectId, OperationId, PublicationId, Revision, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{
    EpochGrant, EpochOpening, OpeningReply, OpeningStage, StoreReply,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptCollection, ReceiptCollectionReply,
};
use mqttiumd_contract::session::{SessionAction, SessionDetachment, SessionExpiry};
use mqttiumd_contract::will::{WillIntent, WillState};
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, DurableStore, ExpiryCursor, Limits, OpenReceipts, OverLimit,
    POLICY_PURGE_PAGE_ROWS, PolicyPurgePage, PurgeScope, ReadBudget, ReadError, ReadPhase,
    RecoveryCursor, RecoveryPage, RecoveryRefused, RunLimits, SessionClockAnchor,
    SessionClockReading, SessionState, WillPage, WorkPage,
};
use mqttiumd_store_sqlite::{OpenError, StateRows};
use mqttiumd_store_volatile::{Contents, LogStore};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, TryRecvError, TrySendError},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod answers;
mod backend;
mod direct;
mod group;
#[cfg(feature = "test-hooks")]
mod held;
mod opening;
pub(crate) mod permits;
#[cfg(test)]
mod planted;
mod records;
mod refusals;

use answers::{
    BusinessState, ResolveCreditRelease, business_response, control_response, effect_response,
    has_targets, move_permits, push_targets_of, targets_of,
};
use backend::StoreBackend;
#[cfg(feature = "test-hooks")]
use backend::log_test_controls;
pub(crate) use direct::{DirectWriter, StoreHandle};
#[cfg(test)]
pub(crate) use direct::{ScriptedReply, TEST_CLOCK, TEST_CLOCK_READING};
#[cfg(not(test))]
use group::writer_step;
#[cfg(test)]
use group::writer_step;
pub(crate) use group::{Member, WriterStep};
use group::{
    SessionCommands, commit_pass, group_of_one_for_test, is_grouped, is_wide_request, joins_a_group,
};
#[cfg(all(test, feature = "test-hooks"))]
use held::recipe_identity_highwater;
#[cfg(feature = "test-hooks")]
use held::{
    consume_file, fail_lifecycle_medium, hold_business_reply, hold_lifecycle_resolve,
    hold_ordinary, identity_text, replay_controls,
};
pub use opening::initialize_secured;
use opening::{ClockWait, bootstrap_bound};
#[cfg(test)]
use opening::{bootstrap, bootstrap_with_clock, database_open_error};
pub use permits::ReplyPermit;
use permits::Stage;
#[cfg(test)]
pub(crate) use planted::{
    BEFORE_GROUP_COMMIT, BEFORE_STARTUP_ANSWER, GROUP_OF_ONE, LIFECYCLE_FAULT, LOST_OPEN_ANSWERS,
    LifecycleFault, STORE_FAULT, STORE_FAULT_FIRED, StartupAnswer, StoreFault, StoreFaultFired,
    WRITER_MUTANT, WRITER_STEPS, WriterMutant,
};
#[cfg(test)]
use planted::{
    COMMIT_TAKES, CONTROL_ANSWERED, STOP_BEFORE_COMMIT, UNWRITABLE, answer_for_test,
    before_startup_answer, control_answer_for_test, lifecycle_answered, lifecycle_withheld,
    lost_open_answer, lost_open_answers, store_fault_answered, store_fault_in,
    store_fault_lifecycle, store_fault_resolution,
};
#[cfg(any(test, feature = "test-hooks"))]
use records::WITHHELD;
pub use records::recipe_kind;
use records::{outcome_name, record_applied, record_result, record_undecided};
use refusals::{Adds, Refusals};
use requests::collection_result_details;
pub use requests::{
    Boot, ControlRequest, ControlResponse, PolicyReconcile, Request, Response, Session,
    collection_details, message_expiry_details, returned_closure_details,
};
#[cfg(feature = "model-trace")]
pub(crate) use trace::POLICY_RELOAD;
#[cfg(all(test, feature = "model-trace"))]
pub(crate) use trace::trace_store_bindings;
#[cfg(feature = "model-trace")]
use trace::{
    TracedLifecycle, trace_group_call, trace_group_formed, trace_group_returned, trace_group_taken,
    trace_is_open, trace_lifecycle_commit, trace_lifecycle_request, trace_lifecycle_served,
    trace_page_run, trace_releases, trace_transfer,
};
#[cfg(all(test, feature = "model-trace"))]
use trace::{trace_receipt, trace_release, trace_store_reply};
pub(crate) use turns::WriterStart;
use turns::{Mirror, OwnerLane};
#[cfg(test)]
pub(crate) use turns::{WriterLoop, WriterTurn};

#[cfg(feature = "test-hooks")]
use mqttiumd_store_volatile::log::LogWritePoint;

pub const QUEUE: usize = 1024;
/// The session commands under way fill half of the lane at most: the rest is
/// for the questions about Wills, the resolutions and the maintenance.
pub const CONTROL_QUEUE: usize = 2 * mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;

/// What an owner sends the worker on: its business lane and its control
/// lane, of `slots` and `control_slots` places. The worker waits on
/// `requests` for either; the owner, refused for want of room, waits on
/// `space`, which the worker's take that frees a place signals: nothing
/// else need wake it for that place.
#[allow(clippy::type_complexity)]
pub(crate) fn owner_request_lanes(
    slots: usize,
    control_slots: usize,
    requests: &crate::wake::Wake,
    space: &crate::wake::Wake,
) -> (
    (
        crate::wake::Signalled<Request>,
        crate::wake::LaneReceiver<Request>,
    ),
    (
        crate::wake::Signalled<ControlRequest>,
        crate::wake::LaneReceiver<ControlRequest>,
    ),
) {
    (
        crate::wake::signalled_with_space(slots, requests, space),
        crate::wake::signalled_with_space(control_slots, requests, space),
    )
}
/// The commands that one commit takes at most.
pub(crate) const GROUP: usize = if QUEUE < mqttiumd_store_volatile::LOG_MAX_GROUP {
    QUEUE
} else {
    mqttiumd_store_volatile::LOG_MAX_GROUP
};

/// The pages of replays that one commit takes at most. Each stores 64 copies:
/// the acknowledgements of the messages in the same group do not wait for those
/// of a crowd that subscribes at once.
const REPLAY_PAGES: usize = 4;

/// The longest that the pages of stored messages take between two commits,
/// beyond the first one, however long the last commit took: a slow one, with its
/// checkpoint, does not make the next wait as long again.
const PAGES_MOST: Duration = Duration::from_millis(15);

pub const MAX_CLIENT: usize = mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES;
pub const MAX_TOPIC: usize = mqttiumd_contract::topic::MAX_TOPIC_BYTES;
pub use mqttiumd_wire::MAX_PAYLOAD;
const _: () = assert!(
    MAX_PAYLOAD <= mqttiumd_store_api::STORED_PAYLOAD_BYTES,
    "a store reads back every message it admits"
);
/// The memory of the stored messages of a writer nobody sized: one of a test
/// or of a tool. A run sizes its own (`stored_memory`).
pub const STORED_BYTES: u64 = 256 * 1024 * 1024;
/// The limits of a run of the default capacities.
pub const fn limits(stored_bytes: u64) -> Limits {
    run_limits(stored_bytes, &Capacities::DEFAULT)
}
#[derive(Clone, Debug)]
pub struct Failure {
    pub code: &'static str,
    pub read: Option<(ReadError, ReadPhase)>,
    /// What the refusal names beside its code.
    pub names: Vec<(&'static str, String)>,
}
impl Failure {
    pub fn plain(code: &'static str) -> Self {
        Self {
            code,
            read: None,
            names: Vec::new(),
        }
    }
    /// The store was made by another version, in the format named; this build
    /// `reads` another one.
    fn other_format(format: String, reads: String) -> Self {
        Self {
            names: vec![("format", format), ("reads", reads)],
            ..Self::plain("store_format_unsupported")
        }
    }

    /// A store that holds more than a limit of this run: it is left as it
    /// was, and opens again once the setting named leaves it room.
    fn over_limit(over: &OverLimit) -> Self {
        let mut names = vec![
            ("limit", over.limit.to_owned()),
            ("held", over.held.to_string()),
            ("allowed", over.allowed.to_string()),
        ];
        if let Some(directive) = crate::capacities::directive(over.limit) {
            names.push(("setting", directive.to_owned()));
        }
        Self {
            names,
            ..Self::plain("store_over_limit")
        }
    }
    /// An owner of the run that was not made: the places the system did not
    /// give, and the setting to lower.
    pub(crate) fn unmade_owner(
        code: &'static str,
        refusal: &mqttiumd_core::owner::OwnerRefusal,
    ) -> Self {
        let mut names = Vec::new();
        if let mqttiumd_core::owner::OwnerRefusal::AllocationFailed {
            bound,
            places,
            bytes,
        } = refusal
        {
            names.extend([
                ("limit", (*bound).to_owned()),
                ("places", places.to_string()),
                ("bytes", bytes.to_string()),
            ]);
            if let Some(directive) = crate::capacities::directive(bound) {
                names.push(("setting", directive.to_owned()));
            }
        }
        Self {
            names,
            ..Self::plain(code)
        }
    }
    pub fn read(error: ReadError, phase: ReadPhase) -> Self {
        Self {
            read: Some((error, phase)),
            ..Self::plain("durable_read")
        }
    }
    /// For a store of `mode` at `db` that is damaged, or whose disk is full or
    /// returned an error, what the operator needs beside the refusal: the file,
    /// what was found, what to do and what it costs.
    #[must_use]
    pub fn what_to_do(&self, db: &Path, mode: StorageMode) -> Option<String> {
        let (cause, phase) = self.read.filter(|_| self.code == "durable_read")?;
        let db = db.display();
        if cause == ReadError::Io {
            return Some(format!(
                "mqttiumd: the disk returned an error while the broker read or wrote the store \
                 {db}. The file may be whole: do not replace it before you have looked at the \
                 disk (free space, cable, system log)."
            ));
        }
        if (cause, phase) == (ReadError::Unavailable, ReadPhase::Maintenance) {
            return Some(format!(
                "mqttiumd: the store {db} took no write, most often because its disk is full. \
                 The file is as it was: free some space, then start the broker again."
            ));
        }
        // What a mode saves comes from its memory: refused, it says nothing of
        // the file.
        let from_memory = phase == ReadPhase::Snapshot;
        if cause != ReadError::InvalidData || from_memory {
            return None;
        }
        let found = (self.names.iter())
            .find(|(name, _)| *name == "found")
            .map_or(String::new(), |(_, found)| format!(": {found}"));
        let last_checkpoint = if matches!(mode, StorageMode::Durable | StorageMode::Log) {
            format!(
                "put {db} back without {db}.mlog and {db}.mlog.next. If it is whole, the broker \
                 starts from its last checkpoint: what was acknowledged since is lost. If not, "
            )
        } else {
            String::new()
        };
        Some(format!(
            "mqttiumd: the store {db} is damaged{found}\n\
             1. Stop the service, so that it is not started again and again.\n\
             2. Move {db} and every file whose name begins with it to another place, and keep \
             them: messages may be nowhere else.\n\
             3. Put a backup in their place. What was stored since is lost, and what was \
             delivered since may be delivered again.\n\
             4. Without a backup, {last_checkpoint}start with an empty store. The retained \
             messages, the messages not yet delivered and the sessions are lost: the clients \
             must subscribe again."
        ))
    }
    pub fn fields(&self) -> serde_json::Value {
        let mut details = json!({ "code": self.code });
        for (name, value) in &self.names {
            details[name] = value.as_str().into();
        }
        match self.read {
            Some((cause, phase)) => {
                json!({"cause":cause.code(),"phase":phase.code(),"details":details})
            }
            None => json!({ "details": details }),
        }
    }
}
#[derive(Clone, Default)]
pub struct Hooks {
    pub directory: Option<PathBuf>,
    pub pause: Vec<String>,
}
impl Hooks {
    fn supports_store(&self, mode: StorageMode) -> bool {
        const IN_MEMORY: &str = "volatile.will.end.before_apply";
        let points = &self.pause;
        self.directory.is_none()
            || match mode {
                StorageMode::Durable | StorageMode::Log => points.iter().all(|p| p != IN_MEMORY),
                StorageMode::Volatile { .. } => {
                    !points.is_empty() && points.iter().all(|p| p == IN_MEMORY)
                }
            }
    }

    #[cfg(feature = "test-hooks")]
    fn before_volatile_apply(
        &self,
        command: &mqttiumd_contract::command::Command,
        events: &Events,
        cancel: &AtomicBool,
    ) {
        if self.directory.is_some()
            && recipe_kind(command.recipe.get()) == "WillEnd"
            && self
                .barrier(
                    "volatile.will.end.before_apply",
                    "WillEnd",
                    command.recipe.operation(),
                    events,
                    cancel,
                )
                .is_err()
        {
            cancel.store(true, Ordering::Relaxed);
        }
    }

    #[cfg(feature = "test-hooks")]
    fn barrier(
        &self,
        point: &'static str,
        kind: &'static str,
        id: OperationId,
        events: &Events,
        cancel: &AtomicBool,
    ) -> Result<(), Failure> {
        self.barrier_fields(
            point,
            json!({"point":point,"command_kind":kind,"operation":operation(id)}),
            events,
            cancel,
        )
    }
    #[cfg(feature = "test-hooks")]
    pub(crate) fn barrier_fields(
        &self,
        point: &'static str,
        fields: serde_json::Value,
        events: &Events,
        cancel: &AtomicBool,
    ) -> Result<(), Failure> {
        if !self.pause.iter().any(|p| p == point) {
            return Ok(());
        }
        let dir = self
            .directory
            .as_ref()
            .ok_or_else(|| Failure::plain("hook_directory"))?;
        events
            .emit("barrier_hit", fields)
            .map_err(|_| Failure::plain("events_unavailable"))?;
        let release = dir.join(format!("release-{point}"));
        let start = Instant::now();
        while !cancel.load(Ordering::Relaxed) {
            if release.exists() {
                std::fs::remove_file(release).map_err(|_| Failure::plain("hook_release"))?;
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(30) {
                return Err(Failure::plain("hook_deadline"));
            }
            thread::sleep(Duration::from_millis(2));
        }
        // Cancellation releases a submitted command. It never means certain rejection.
        Ok(())
    }
}
/// The messages held, in a store or, for `$SYS`, in memory as well.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StoredMessages {
    /// Each once, whatever the number of its receivers, retained or not.
    pub count: u64,
    pub payload_bytes: u64,
    /// Those that are the retained message of a topic.
    pub retained: u64,
}

impl From<Accounts> for StoredMessages {
    fn from(held: Accounts) -> Self {
        Self {
            count: held.payloads,
            payload_bytes: held.payload_bytes.get(),
            retained: held.retained,
        }
    }
}

#[cfg(test)]
pub(crate) type SteppedExit = Arc<std::sync::Mutex<Option<Result<(), Failure>>>>;
pub struct Writer {
    pub sender: crate::wake::Signalled<Request>,
    pub receiver: crate::wake::LaneReceiver<Response>,
    pub control_sender: crate::wake::Signalled<ControlRequest>,
    pub control_receiver: crate::wake::LaneReceiver<ControlResponse>,
    pub boot: Receiver<Result<Boot, Failure>>,
    /// What the opening of the store completed so far.
    pub(crate) opening: Progress,
    /// What the writer completed since it found the run told to stop.
    pub(crate) ending: Progress,
    /// Signalled after each reply the worker publishes.
    pub wake: crate::wake::Wake,
    /// Asks the worker for an image (`StoreHandle::save_now`).
    save: crate::signals::Request,
    /// What the store holds, as the writer's thread left it.
    mirror: Arc<Mirror>,
    /// Number of owner-0 lifecycle `ResolveAndFence` requests currently queued
    /// for or executing inside the writer thread, decremented as soon as the
    /// writer finishes each request (independent of lossy outcome replies).
    lifecycle_resolve_pending: Arc<AtomicUsize>,
    /// Set by the writer's thread once its start-up handed the boot over,
    /// before it reads any lane: a writer that ended with it clear never
    /// took a command (`Self::entered_its_loop`).
    entered: Arc<AtomicBool>,
    handle: Option<JoinHandle<Result<(), Failure>>>,
    /// A stepped writer's exit, recorded where its thread would return it:
    /// such a writer has finished once it is recorded.
    #[cfg(test)]
    stepped: Option<SteppedExit>,
}

#[cfg(test)]
thread_local! {
    /// The per-session queued counts the coordinator of this thread asked
    /// the store for (`StoreHandle::exec_queued_counts`).
    pub(crate) static QUEUED_COUNTS_REQUESTS: std::cell::Cell<u32> =
        const { std::cell::Cell::new(0) };
}

impl Writer {
    pub fn spawn(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
    ) -> Result<Self, Failure> {
        let clock = Arc::new(SystemClock::new().map_err(|error| Failure::plain(error.code()))?);
        Self::spawn_bound(
            path,
            events,
            hooks,
            cancel,
            clock,
            true,
            None,
            false,
            StorageMode::Durable,
        )
    }

    pub fn spawn_with_clock(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
    ) -> Result<Self, Failure> {
        Self::spawn_bound(
            path,
            events,
            hooks,
            cancel,
            clock,
            false,
            None,
            false,
            StorageMode::Durable,
        )
    }

    /// [`Writer::spawn_configured`] whose store serves its retained
    /// replay under `access` from its first command (`None`: allow-all).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_access(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
        access: Option<mqttiumd_contract::access::SharedAccess>,
        limits: RunLimits,
        clock_start: ClockStart,
    ) -> Result<Self, Failure> {
        let clock = Arc::new(SystemClock::new().map_err(|error| Failure::plain(error.code()))?);
        Self::spawn_bound_with(
            path,
            events,
            hooks,
            cancel,
            clock,
            true,
            policy,
            require_existing,
            storage_mode,
            access,
            limits,
            clock_start,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_bound(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
        system_clock: bool,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
    ) -> Result<Self, Failure> {
        Self::spawn_bound_with(
            path,
            events,
            hooks,
            cancel,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            None,
            limits(STORED_BYTES).into(),
            ClockStart::DEFAULT,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_bound_with(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
        system_clock: bool,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
        access: Option<mqttiumd_contract::access::SharedAccess>,
        limits: RunLimits,
        clock_start: ClockStart,
    ) -> Result<Self, Failure> {
        let (mut writer, mut start) = Self::unspawned(
            path,
            events,
            hooks,
            cancel,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
        )?;
        start.access = access;
        start.limits = limits;
        start.clock_start = clock_start;
        let handle = thread::Builder::new()
            .name(match storage_mode {
                StorageMode::Durable | StorageMode::Log => "log-writer".into(),
                StorageMode::Volatile { .. } => "volatile-writer".into(),
            })
            .spawn(move || -> Result<(), Failure> { start.run() })
            .map_err(|_| Failure::plain("writer_spawn"))?;
        writer.handle = Some(handle);
        Ok(writer)
    }

    /// The writer `spawn_bound` builds, without its thread: the caller runs
    /// the thread's start-up (`WriterStart::boot`) and each pass of its loop
    /// (`WriterLoop::turn`) itself, one step at a time.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stepped(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
    ) -> Result<(Self, WriterStart), Failure> {
        let (mut writer, start) = Self::unspawned(
            path,
            events,
            hooks,
            cancel,
            clock,
            false,
            policy,
            require_existing,
            storage_mode,
        )?;
        writer.stepped = Some(Arc::default());
        Ok((writer, start))
    }

    /// Where the caller of a stepped writer records the result of its
    /// last step's `WriterTurn::Exit`, as the thread returns it.
    #[cfg(test)]
    pub(crate) fn stepped_exit_cell(&self) -> SteppedExit {
        Arc::clone(self.stepped.as_ref().expect("a stepped writer"))
    }

    /// The owners' side of the writer and what its thread starts from.
    #[allow(clippy::too_many_arguments)]
    fn unspawned(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
        system_clock: bool,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
    ) -> Result<(Self, WriterStart), Failure> {
        let _ = &hooks;
        if !hooks.supports_store(storage_mode) {
            return Err(Failure::plain("volatile_test_hooks_unsupported"));
        }
        // The worker waits on `requests` when all request lanes are empty,
        // and when an owner's reply lane refused it: the owner's receive
        // that frees a place signals it. An owner whose request lane
        // refused it is signalled on its own wake by the worker's take.
        let requests = crate::wake::Wake::new();
        let wake = crate::wake::Wake::new();
        let save = crate::signals::Request::default();
        save.install(&requests);
        let ((tx, rx), (ctx, crx)) = owner_request_lanes(QUEUE, CONTROL_QUEUE, &requests, &wake);
        let (rtx, rrx) = crate::wake::bounded_with_space(QUEUE * 2, &requests);
        let (btx, brx) = mpsc::sync_channel(1);
        // File-polled test controls have no producer to signal the worker:
        // they are polled every millisecond. Otherwise only the store's
        // own deadline bounds a wait (`StoreBackend::snapshot_due`).
        let idle = hooks
            .directory
            .is_some()
            .then_some(Duration::from_millis(1));
        let (cctx, ccrx) = crate::wake::bounded_with_space(CONTROL_QUEUE, &requests);
        let mirror = Arc::new(Mirror::new());
        let worker_mirror = Arc::clone(&mirror);
        let lifecycle_resolve_pending = Arc::new(AtomicUsize::new(0));
        let worker_resolve_pending = Arc::clone(&lifecycle_resolve_pending);
        let opening = Progress::until(Arc::clone(&cancel));
        let ending = Progress::default();
        let entered = Arc::new(AtomicBool::new(false));
        let worker_entered = Arc::clone(&entered);

        let lane = OwnerLane::new(rx, rtx, crx, cctx, wake.clone());
        Ok((
            Self {
                sender: tx,
                receiver: rrx,
                control_sender: ctx,
                control_receiver: ccrx,
                boot: brx,
                opening: opening.clone(),
                ending: ending.clone(),
                wake,
                save: save.clone(),
                mirror,
                lifecycle_resolve_pending,
                entered,
                handle: None,
                #[cfg(test)]
                stepped: None,
            },
            WriterStart {
                path,
                clock,
                system_clock,
                policy,
                require_existing,
                storage_mode,
                btx,
                opening,
                ending,
                lane,
                requests,
                save,
                events,
                hooks,
                cancel,
                worker_mirror,
                worker_resolve_pending,
                worker_entered,
                idle,
                access: None,
                clock_start: ClockStart::DEFAULT,
                limits: limits(STORED_BYTES).into(),
            },
        ))
    }
    /// Whether the writer's thread left its start-up for its loop, where it
    /// takes commands from its lanes. A writer that ended in its start-up
    /// (its store refused, its thread failed there) accepted none.
    pub(crate) fn entered_its_loop(&self) -> bool {
        self.entered.load(Ordering::Acquire)
    }
    pub fn is_finished(&self) -> bool {
        #[cfg(test)]
        if let Some(exit) = &self.stepped {
            return exit.lock().unwrap().is_some();
        }
        self.handle.as_ref().is_none_or(|h| h.is_finished())
    }
    pub fn join_finished(&mut self) -> Result<(), Failure> {
        #[cfg(test)]
        if let Some(exit) = &self.stepped {
            return exit
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| Err(Failure::plain("writer_not_finished")));
        }
        if self.is_finished() {
            if let Some(h) = self.handle.take() {
                h.join().map_err(|_| Failure::plain("writer_panicked"))??;
            }
            Ok(())
        } else {
            Err(Failure::plain("writer_not_finished"))
        }
    }
}

mod requests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod stepped_tests;
#[cfg(feature = "model-trace")]
mod trace;
mod turns;

impl Writer {
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_configured(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
    ) -> Result<Self, Failure> {
        Self::spawn_with_access(
            path,
            events,
            hooks,
            cancel,
            policy,
            require_existing,
            storage_mode,
            None,
            limits(STORED_BYTES).into(),
            ClockStart::DEFAULT,
        )
    }
}
