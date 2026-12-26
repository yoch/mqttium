//! Exclusive SQLite worker. A closed socket never cancels an accepted command.
use crate::capacities::Capacities;
use crate::events::{Events, UndecidedCause, operation};
use crate::service_manager::ServiceManager;
use crate::session_time::{
    BrokerClock, CivilClock, ClockStart, SessionClock, SystemClock, start_reading,
};
use mqttiumd_contract::capacity::ExchangeSlots;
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
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, Budget, DurableStore, ExpiryCursor, Limits, OpenReceipts,
    OverLimit, POLICY_PURGE_PAGE_ROWS, PolicyPurgePage, PurgeScope, ReadBudget, ReadError,
    ReadPhase, ReceiptLimit, RecoveryCursor, RecoveryPage, RecoveryRefused, RunLimits,
    SessionClockAnchor, SessionClockReading, SessionState, Shares, WillPage, WorkPage,
};
use mqttiumd_store_sqlite::{OpenError, SqliteStore, StateRows};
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

pub(crate) mod permits;
mod refusals;
pub use permits::ReplyPermit;
use permits::Stage;
use refusals::{Adds, Refusals};

/// Storage durability profile chosen explicitly by the operator (ADR 0052,
/// ARC-020, DUR-001, DUR-002). Defaults to `Durable`; never degrades silently.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageMode {
    /// SQLite WAL + `synchronous=FULL` (every commit fsynced before reply).
    #[default]
    Durable,
    /// Log-first durable store: CRC-32C-framed append-only journal (`.mlog`)
    /// with per-group `fdatasync` before reply + indexed in-memory state +
    /// periodic and shutdown atomic Schema-14 / Schema-15 SQLite checkpoints.
    Log,
    /// Indexed in-memory `VolatileStore` with optional periodic atomic SQLite
    /// snapshots. Never implicitly substitutes for `Durable`.
    Volatile {
        /// Periodic atomic snapshot interval; `None` disables snapshots (pure RAM).
        snapshot_interval: Option<Duration>,
    },
}

impl StorageMode {
    #[must_use]
    pub const fn mode_name(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Log => "log",
            Self::Volatile { .. } => "volatile",
        }
    }

    #[must_use]
    pub const fn durability_guarantee(self) -> &'static str {
        match self {
            Self::Durable => "per_commit_fsync_wal_full",
            Self::Log => "per_commit_fdatasync_append_log",
            Self::Volatile {
                snapshot_interval: Some(_),
            } => "periodic_atomic_snapshot",
            Self::Volatile {
                snapshot_interval: None,
            } => "none_in_memory_only",
        }
    }

    #[must_use]
    pub const fn snapshot_interval_secs(self) -> u64 {
        match self {
            Self::Durable | Self::Log => 0,
            Self::Volatile { snapshot_interval } => match snapshot_interval {
                Some(duration) => duration.as_secs(),
                None => 0,
            },
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum StoreBackend {
    Durable(SqliteStore),
    Log(mqttiumd_store_volatile::LogStore),
    Volatile {
        handle: mqttiumd_store_volatile::VolatileHandle,
        snapshot_interval: Option<Duration>,
        last_snapshot: Instant,
        dirty: bool,
    },
}

impl StoreBackend {
    /// Whether the medium of the durable store takes no write.
    #[cfg(test)]
    fn refuse_writes(&mut self, refused: bool) {
        let Self::Durable(store) = self else {
            panic!("the durable store");
        };
        store.set_durability(if refused {
            mqttiumd_store_api::Durability::Failing
        } else {
            mqttiumd_store_api::Durability::Available
        });
    }

    #[inline]
    fn has_expiring_publications(&self) -> bool {
        match self {
            Self::Durable(s) => s.has_expiring_publications(),
            Self::Log(s) => s.store().has_expiring_publications(),
            Self::Volatile { handle, .. } => handle.has_expiring_publications(),
        }
    }

    /// The messages that `usage` counts, from memory.
    #[inline]
    fn held(&self) -> Result<Accounts, ReadError> {
        match self {
            Self::Durable(s) => s.held(),
            Self::Log(s) => Ok(s.store().usage().0),
            Self::Volatile { handle, .. } => Ok(handle.usage().0),
        }
    }

    /// What the store holds of what its limits bound, and these limits.
    fn usage(&self) -> Result<(Accounts, Limits), ReadError> {
        match self {
            Self::Durable(s) => s.usage(),
            Self::Log(s) => Ok(s.store().usage()),
            Self::Volatile { handle, .. } => Ok(handle.usage()),
        }
    }

    #[cfg(feature = "bench-stats")]
    fn log_wal_len(&self) -> Option<u64> {
        match self {
            Self::Log(s) => Some(s.wal_len()),
            _ => None,
        }
    }

    fn session_clock(&mut self) -> Result<Option<SessionClockAnchor>, OpenError> {
        match self {
            Self::Durable(s) => s.read_rows(|rows| Ok(rows.meta().session_clock)),
            Self::Log(s) => Ok(s.rows()?.meta().session_clock),
            Self::Volatile { handle, .. } => Ok(handle.rows()?.meta().session_clock),
        }
    }

    fn has_will_for_client(&self, client: &[u8]) -> Result<bool, ReadError> {
        match self {
            Self::Durable(s) => s.has_will_for_client(client),
            Self::Log(s) => s.has_will_for_client(client),
            Self::Volatile { handle, .. } => handle.has_will_for_client(client),
        }
    }

    #[inline]
    fn apply_owned(
        &mut self,
        command: mqttiumd_contract::command::Command,
    ) -> mqttiumd_store_api::Applied {
        match self {
            Self::Durable(s) => s.apply(&command),
            Self::Log(s) => s.apply(&command),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.apply_owned(command);
                if res.wrote() {
                    *dirty = true;
                }
                res
            }
        }
    }

    fn apply_group(
        &mut self,
        commands: &[&mqttiumd_contract::command::Command],
    ) -> Result<Vec<mqttiumd_store_api::Applied>, mqttiumd_store_sqlite::GroupRefused> {
        match self {
            Self::Durable(s) => s.apply_group(commands),
            Self::Log(s) => s.apply_group(commands),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.apply_group(commands)?;
                if res.iter().any(|r| r.wrote()) {
                    *dirty = true;
                }
                Ok(res)
            }
        }
    }

    /// When a periodic snapshot is owed: a volatile store with an interval
    /// owes one only while dirty, at the end of its last snapshot (or
    /// attempt) plus the interval. `None`: nothing is owed on a timer.
    fn snapshot_due(&self) -> Option<Instant> {
        match self {
            Self::Volatile {
                snapshot_interval: Some(interval),
                last_snapshot,
                dirty: true,
                ..
            } => last_snapshot.checked_add(*interval),
            // The writer thread's deadline for the report of frames refused
            // at the cap during a run of failed images: none without one.
            Self::Log(store) => store.report_due(),
            _ => None,
        }
    }

    /// The last snapshot (or attempt), the interval and whether the store
    /// is dirty, for a volatile store with an interval (tests).
    #[cfg(test)]
    fn snapshot_state(&self) -> Option<(Instant, Duration, bool)> {
        match self {
            Self::Volatile {
                snapshot_interval: Some(interval),
                last_snapshot,
                dirty,
                ..
            } => Some((*last_snapshot, *interval, *dirty)),
            _ => None,
        }
    }

    /// Reports once that a log store stalled: it writes nothing more until
    /// it is reopened. The stall can happen in a checkpoint the store
    /// started by itself, whose error no caller sees. Reports as well,
    /// once each, an episode of writes refused at the cap while the
    /// checkpoint image is written, and the files the open found beside
    /// the database that look like images an earlier binary left.
    fn report_stall(&mut self, events: &Events, now: Instant) {
        if let Self::Log(store) = self {
            report_log_stall(store, events, now);
        }
    }

    /// The image a stop writes, counted in `ending`: nobody asks it to give
    /// up, whoever waits for it looks at its steps. That it begins is one: a
    /// writer that had nothing to do until now is not a stuck one.
    fn last_image(&mut self, events: &Events, ending: &Progress) -> Result<(), Failure> {
        ending.completed();
        ending.watch(|| self.maybe_snapshot(events, true, crate::mono::now()))
    }

    /// Why a store that is `asked` to write its image has none to write:
    /// `None` for one that has.
    fn nothing_to_save(&self) -> Option<&'static str> {
        match self {
            Self::Durable(_) | Self::Log(_) => Some("each_change_is_on_disk"),
            Self::Volatile {
                snapshot_interval: None,
                ..
            } => Some("store_in_memory_only"),
            Self::Volatile { dirty, .. } => (!*dirty).then_some("snapshot_is_current"),
        }
    }

    /// The periodic image, if one is owed at `now` or `asked` for
    /// (SIGUSR1), and when the next is. A store that is asked and has none
    /// to write says why. None once the run is told to `stop`, and the one
    /// under way, watched by `image`, is given up at its next step then: the
    /// last image holds all it would.
    fn periodic_image(
        &mut self,
        events: &Events,
        stop: &Arc<AtomicBool>,
        asked: bool,
        now: Instant,
        image: impl FnOnce() -> Progress,
    ) -> Option<Instant> {
        let over = matches!(self, Self::Volatile { .. }) && stop.load(Ordering::Relaxed);
        if let Some(cause) = self.nothing_to_save().filter(|_| asked) {
            let _ = events.emit("save_without_effect", json!({"details":{"cause":cause}}));
        } else if !over && (asked || self.snapshot_due().is_some_and(|due| due <= now)) {
            let _ = image().watch(|| self.maybe_snapshot(events, asked, now));
        }
        self.report_stall(events, now);
        self.snapshot_due().filter(|_| !over)
    }

    fn maybe_snapshot(
        &mut self,
        events: &Events,
        force: bool,
        now: Instant,
    ) -> Result<(), Failure> {
        self.report_stall(events, now);
        match self {
            Self::Durable(_) => Ok(()),
            Self::Log(store) => {
                if !force {
                    return Ok(());
                }
                match store.compact() {
                    Ok(()) => {
                        let _ =
                            events.emit("log_checkpoint_saved", json!({"details":{"forced":true}}));
                        Ok(())
                    }
                    Err(error) => {
                        let read_err = error.read_error();
                        let _ = events.emit(
                            "log_checkpoint_failed",
                            json!({"details":{"cause":read_err.code(),"forced":true}}),
                        );
                        report_log_stall(store, events, now);
                        Err(Failure::read(read_err, ReadPhase::Snapshot))
                    }
                }
            }
            Self::Volatile {
                handle,
                snapshot_interval: Some(interval),
                last_snapshot,
                dirty,
            } => {
                if !*dirty || (!force && now.saturating_duration_since(*last_snapshot) < *interval)
                {
                    return Ok(());
                }
                // The next is owed an interval after this one ends, failed or
                // not: `now` is the instant the attempt began, and a save
                // slower than the interval would leave the next one due at
                // once.
                let result = handle.save_snapshot();
                *last_snapshot = crate::mono::now();
                match result {
                    Ok(()) => {
                        *dirty = false;
                        let _ = events.emit(
                            "volatile_snapshot_saved",
                            json!({"details":{"forced":force}}),
                        );
                        Ok(())
                    }
                    // The store stays dirty: the last image takes it all.
                    Err(_) if mqttiumd_store_api::progress::given_up() => Ok(()),
                    Err(error) => {
                        let read_err = error.read_error();
                        let _ = events.emit(
                            "volatile_snapshot_failed",
                            json!({"details":{"cause":read_err.code(),"forced":force}}),
                        );
                        Err(Failure::read(read_err, ReadPhase::Snapshot))
                    }
                }
            }
            Self::Volatile {
                snapshot_interval: None,
                ..
            } => Ok(()),
        }
    }

    #[cfg(feature = "test-hooks")]
    fn set_kill_hook(
        &mut self,
        hook: Option<mqttiumd_store_sqlite::kill_points::Hook>,
    ) -> Result<(), mqttiumd_store_sqlite::OpenError> {
        match self {
            Self::Durable(s) => s.set_kill_hook(hook),
            Self::Log(_) | Self::Volatile { .. } => Ok(()),
        }
    }

    #[cfg(feature = "test-hooks")]
    fn set_receipt_hook(&mut self, hook: Option<mqttiumd_store_sqlite::receipt_points::Hook>) {
        if let Self::Durable(s) = self {
            s.set_receipt_hook(hook);
        }
    }
}

/// Tests: a `log` store's checkpoint size read from
/// `<hooks>/log-checkpoint-bytes`, and its image worker held while
/// `<hooks>/hold-log-image` exists (a minute at most).
#[cfg(feature = "test-hooks")]
fn log_test_controls(store: &mut StoreBackend, hooks: &Hooks) {
    let (StoreBackend::Log(log), Some(dir)) = (store, hooks.directory.as_ref()) else {
        return;
    };
    if let Some(bytes) = std::fs::read_to_string(dir.join("log-checkpoint-bytes"))
        .ok()
        .and_then(|text| text.trim().parse().ok())
    {
        log.set_checkpoint_bytes(bytes);
    }
    let hold = dir.join("hold-log-image");
    log.set_image_gate(Some(Arc::new(move || {
        let deadline = Instant::now() + Duration::from_secs(60);
        while hold.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
    })));
}

/// Reports once that `store` stalled, with a reopen as the recovery; once
/// per episode that writes at the cap are refused while the worker writes
/// the checkpoint image, which ends by itself when the image is written;
/// and once the count of files beside the database the open kept although
/// they look like images an earlier binary left (an operator's backup can
/// have that name): theirs to remove.
fn report_log_stall(store: &mut mqttiumd_store_volatile::LogStore, events: &Events, now: Instant) {
    if store.take_stall_notice() {
        let _ = events.emit(
            "log_store_stalled",
            json!({"details":{"cause":"checkpoint_rename_undetermined","recovery":"reopen"}}),
        );
    }
    // Every episode not yet reported: two can end between two passes.
    while store.take_checkpoint_stall_notice() {
        let _ = events.emit(
            "log_checkpoint_stalled",
            json!({"details":{"cause":"image_write_pending","recovery":"automatic"}}),
        );
    }
    if let Some(cause) = store.take_checkpoint_failure_notice() {
        let _ = events.emit(
            "log_checkpoint_failed",
            json!({"details":{"cause":cause,"forced":false}}),
        );
    }
    // Frames refused at the cap during a run of failed images: at its
    // entry, then every 30 s on the writer's clock (`snapshot_due` wakes
    // the writer for it), with the time since the entry.
    if let Some((refusing_since_ms, cause)) = store.take_refusal_notice(now) {
        let _ = events.emit(
            "log_checkpoint_failed",
            json!({"details":{"cause":cause,"forced":false,"refusing_since_ms":refusing_since_ms}}),
        );
    }
    if store.take_recovery_notice() {
        let _ = events.emit("log_checkpoint_saved", json!({"details":{"forced":false}}));
    }
    if let Some(images) = store.take_leftover_notice() {
        let _ = events.emit(
            "log_store_leftovers",
            json!({"details":{"images":images,"cleanup":"operator"}}),
        );
    }
}

impl DurableStore for StoreBackend {
    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        match self {
            Self::Durable(s) => s.read_wills(after, limit, budget),
            Self::Log(s) => s.read_wills(after, limit, budget),
            Self::Volatile { handle, .. } => handle.read_wills(after, limit, budget),
        }
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        match self {
            Self::Durable(s) => s.read_will_of(client),
            Self::Log(s) => s.read_will_of(client),
            Self::Volatile { handle, .. } => handle.read_will_of(client),
        }
    }

    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<mqttiumd_store_api::MessageExpirySweep, ReadError> {
        match self {
            Self::Durable(s) => s.expire_messages(now, after, limit),
            Self::Log(s) => s.expire_messages(now, after, limit),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.expire_messages(now, after, limit)?;
                if !res.removed.is_empty() || res.retained_removed > 0 {
                    *dirty = true;
                }
                Ok(res)
            }
        }
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        match self {
            Self::Durable(s) => s.checkpoint_session_clock(expected, reading),
            Self::Log(s) => s.checkpoint_session_clock(expected, reading),
            Self::Volatile { handle, dirty, .. } => {
                let anchor = handle.checkpoint_session_clock(expected, reading)?;
                *dirty = true;
                Ok(anchor)
            }
        }
    }

    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        match self {
            Self::Durable(s) => s.collect_receipts(collection),
            Self::Log(s) => s.collect_receipts(collection),
            Self::Volatile { handle, dirty, .. } => {
                let reply = handle.collect_receipts(collection)?;
                if matches!(reply, ReceiptCollectionReply::Applied { .. }) {
                    *dirty = true;
                }
                Ok(reply)
            }
        }
    }

    fn receipt_frontier(
        &self,
        origin: mqttiumd_contract::receipts::ReceiptOrigin,
    ) -> Result<Option<mqttiumd_contract::receipts::ReceiptClosure>, ReadError> {
        match self {
            Self::Durable(s) => s.receipt_frontier(origin),
            Self::Log(s) => s.receipt_frontier(origin),
            Self::Volatile { handle, .. } => handle.receipt_frontier(origin),
        }
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        match self {
            Self::Durable(s) => s.collect_closed_receipts(collection),
            Self::Log(s) => s.collect_closed_receipts(collection),
            Self::Volatile { handle, dirty, .. } => {
                let reply = handle.collect_closed_receipts(collection)?;
                if matches!(reply, ClosedReceiptReply::Applied { .. }) {
                    *dirty = true;
                }
                Ok(reply)
            }
        }
    }

    fn ledger(&self) -> Result<mqttiumd_contract::command::EpochLedger, ReadError> {
        match self {
            Self::Durable(s) => s.ledger(),
            Self::Log(s) => s.ledger(),
            Self::Volatile { handle, .. } => handle.ledger(),
        }
    }
    fn limits(&self) -> Result<Limits, ReadError> {
        match self {
            Self::Durable(s) => s.limits(),
            Self::Log(s) => s.limits(),
            Self::Volatile { handle, .. } => handle.limits(),
        }
    }

    fn open_epoch(
        &mut self,
        command: &mqttiumd_contract::command::OpenEpoch,
    ) -> Result<mqttiumd_contract::outcome::OpeningOutcome, ReadError> {
        match self {
            Self::Durable(s) => s.open_epoch(command),
            Self::Log(s) => s.open_epoch(command),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.open_epoch(command)?;
                *dirty = true;
                Ok(res)
            }
        }
    }

    fn apply(
        &mut self,
        command: &mqttiumd_contract::command::Command,
    ) -> mqttiumd_store_api::Applied {
        match self {
            Self::Durable(s) => s.apply(command),
            Self::Log(s) => s.apply(command),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.apply(command);
                if res.wrote() {
                    *dirty = true;
                }
                res
            }
        }
    }

    fn established(
        &self,
        operation: OperationId,
    ) -> Result<Option<mqttiumd_contract::outcome::StoreOutcome>, ReadError> {
        match self {
            Self::Durable(s) => s.established(operation),
            Self::Log(s) => s.established(operation),
            Self::Volatile { handle, .. } => handle.established(operation),
        }
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> mqttiumd_store_api::Resolved {
        match self {
            Self::Durable(s) => s.resolve_and_fence(operation),
            Self::Log(s) => s.resolve_and_fence(operation),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.resolve_and_fence(operation);
                if res.fenced_now {
                    *dirty = true;
                }
                res
            }
        }
    }

    fn admin(
        &mut self,
        command: AdminCommand,
    ) -> Result<AdminDone, mqttiumd_store_api::AdminRefused> {
        match self {
            Self::Durable(s) => s.admin(command),
            Self::Log(s) => s.admin(command),
            Self::Volatile { handle, dirty, .. } => {
                let res = handle.admin(command)?;
                *dirty = true;
                Ok(res)
            }
        }
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        match self {
            Self::Durable(s) => s.recover_with_budget(cursor, limit, budget),
            Self::Log(s) => s.recover_with_budget(cursor, limit, budget),
            Self::Volatile { handle, .. } => handle.recover_with_budget(cursor, limit, budget),
        }
    }

    fn read_work_within(
        &self,
        session: SessionId,
        after: Option<mqttiumd_contract::pubsub::WorkCursor>,
        until: Option<mqttiumd_contract::ids::DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        match self {
            Self::Durable(s) => s.read_work_within(session, after, until, limit, bytes),
            Self::Log(s) => s.read_work_within(session, after, until, limit, bytes),
            Self::Volatile { handle, .. } => {
                handle.read_work_within(session, after, until, limit, bytes)
            }
        }
    }

    fn snapshot_with_budget(
        &self,
        budget: ReadBudget,
    ) -> Result<mqttiumd_store_api::DurableState, ReadError> {
        match self {
            Self::Durable(s) => s.snapshot_with_budget(budget),
            Self::Log(s) => s.snapshot_with_budget(budget),
            Self::Volatile { handle, .. } => handle.snapshot_with_budget(budget),
        }
    }

    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        match self {
            Self::Durable(s) => s.set_access_policy(policy),
            Self::Log(s) => s.set_access_policy(policy),
            Self::Volatile { handle, .. } => handle.set_access_policy(policy),
        }
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        match self {
            Self::Durable(s) => s.queued_counts(),
            Self::Log(s) => s.queued_counts(),
            Self::Volatile { handle, .. } => handle.queued_counts(),
        }
    }

    fn begin_policy_purge(&mut self) {
        match self {
            Self::Durable(s) => s.begin_policy_purge(),
            Self::Log(s) => s.begin_policy_purge(),
            Self::Volatile { handle, .. } => handle.begin_policy_purge(),
        }
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &PurgeScope,
        after: Option<mqttiumd_contract::ids::DeliveryId>,
        limit: usize,
    ) -> Result<PolicyPurgePage, ReadError> {
        match self {
            Self::Durable(s) => s.purge_unreadable(policy, scope, after, limit),
            Self::Log(s) => s.purge_unreadable(policy, scope, after, limit),
            Self::Volatile { handle, dirty, .. } => {
                let page = handle.purge_unreadable(policy, scope, after, limit)?;
                if !page.removed.is_empty() {
                    *dirty = true;
                }
                Ok(page)
            }
        }
    }
}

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
/// Commands one transaction may carry: bounded by both request lane and SQLite group cap.
const GROUP: usize = if QUEUE < mqttiumd_store_sqlite::MAX_GROUP {
    QUEUE
} else {
    mqttiumd_store_sqlite::MAX_GROUP
};

/// The longest that the pages of stored messages take between two commits,
/// beyond the first one, however long the last commit took: a slow one, with its
/// checkpoint, does not make the next wait as long again.
const PAGES_MOST: Duration = Duration::from_millis(15);

/// The commands that one commit of this store takes at most.
pub(crate) fn commit_group(mode: StorageMode) -> usize {
    match mode {
        StorageMode::Durable => GROUP,
        StorageMode::Log | StorageMode::Volatile { .. } => {
            QUEUE.min(mqttiumd_store_volatile::LOG_MAX_GROUP)
        }
    }
}
pub const MAX_CLIENT: usize = mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES;
pub const MAX_TOPIC: usize = mqttiumd_contract::topic::MAX_TOPIC_BYTES;
pub const MAX_PAYLOAD: usize = 1_048_576;
const _: () = assert!(
    MAX_PAYLOAD <= mqttiumd_store_api::STORED_PAYLOAD_BYTES,
    "a store reads back every message it admits"
);
/// The memory of the stored messages of a writer nobody sized: one of a test
/// or of a tool. A run sizes its own (`stored_memory`).
pub const STORED_BYTES: u64 = 256 * 1024 * 1024;
pub fn message_expiry_details(now: MessageTime, after: Option<ExpiryCursor>) -> serde_json::Value {
    let publication = |id: PublicationId| {
        format!(
            "{}/{}/{}/{}",
            id.incarnation().get(),
            id.epoch().get(),
            id.owner().get(),
            id.sequence().get()
        )
    };
    json!({
        "logical": now.logical.to_string(),
        "after": match after {
            None => String::new(),
            Some(ExpiryCursor::AfterPublication(id)) => publication(id),
            Some(ExpiryCursor::WithinPublication(id)) => {
                format!("{}/{}", publication(id.publication), id.index)
            }
        },
    })
}
/// The most receipts of a store.
pub(crate) const MAX_RECEIPTS: u64 = 65_536;

/// The limits of a run of these `capacities`, whose stored messages may take
/// `stored_bytes`.
pub const fn run_limits(stored_bytes: u64, capacities: &Capacities) -> Limits {
    Limits {
        budget: Budget::of(stored_bytes),
        references: Shares::of(capacities.stored_messages as u64),
        exchange_slots: ExchangeSlots::new(capacities.stored_exchange_slots()),
        receipt_slots: ReceiptLimit::of(MAX_RECEIPTS),
        max_targets_per_admission: capacities.receivers as usize,
        max_topic_bytes: MAX_TOPIC,
        max_payload_bytes: MAX_PAYLOAD,
        max_sessions: capacities.sessions(),
        max_subscriptions: capacities.subscriptions as usize,
        max_subscriptions_per_session: capacities.subscriptions_per_client as usize,
        // One more subscriber of a filter than a message has receivers
        // would have every message for that filter refused.
        max_route_targets: capacities.receivers as usize,
        max_retained_topics: capacities.retained_messages as usize,
        max_wills: capacities.wills as usize,
    }
}
/// The limits of a run of the default capacities.
pub const fn limits(stored_bytes: u64) -> Limits {
    run_limits(stored_bytes, &Capacities::DEFAULT)
}
/// The kind of a command, as the event records name it: a finite set.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum CommandKind {
    WillAdmission,
    SessionOpen,
    WillEnd,
    SessionDetach,
    SessionExpire,
    SessionClose,
    Admission,
    RetainedQos0,
    Subscriptions,
    DeliveryPubrelReady,
    MessageExpire,
    Release,
    Claim,
    Finish,
    Consume,
    /// A `ResolveAndFence` of an operation, which carries no recipe.
    Resolve,
}

impl CommandKind {
    /// The kind of `recipe`.
    #[must_use]
    pub fn of(recipe: &Recipe) -> Self {
        match recipe {
            Recipe::AnnotatedPublication(_) | Recipe::WithClaims(_) => {
                Self::of(recipe.inner_publication())
            }
            Recipe::WillPublication(_) | Recipe::WideWill(_) => Self::WillAdmission,
            Recipe::SessionLifecycle(change) => match change.action {
                SessionAction::Open { .. }
                | SessionAction::OpenAt { .. }
                | SessionAction::OpenWillAt { .. } => Self::SessionOpen,
                SessionAction::EndWill { .. } => Self::WillEnd,
                SessionAction::Detach { .. } => Self::SessionDetach,
                SessionAction::Expire { .. } => Self::SessionExpire,
                SessionAction::Close { .. } => Self::SessionClose,
            },
            Recipe::ExpiringPublication(value) => match value.admission {
                mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(_)
                | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(_) => {
                    Self::Admission
                }
                mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(_)
                | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(_) => {
                    Self::RetainedQos0
                }
            },
            Recipe::TimedReplaySubscriptions(_) => Self::Subscriptions,
            Recipe::PreparePubrel(_) => Self::DeliveryPubrelReady,
            Recipe::ExpireDelivery(_) => Self::MessageExpire,
            Recipe::RetainedPublication(_)
            | Recipe::AdmitPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_)
            | Recipe::WideAdmit(_) => Self::Admission,
            Recipe::RetainedQos0(_) | Recipe::WideRetainedQos0(_) => Self::RetainedQos0,
            Recipe::ReplaySubscriptions(_) | Recipe::ReplayPage(_) => Self::Subscriptions,
            Recipe::ReleaseInbound(_) => Self::Release,
            Recipe::ChangeSubscriptions(_) => Self::Subscriptions,
            Recipe::ClaimDelivery(_) => Self::Claim,
            Recipe::FinishDelivery(_) => Self::Finish,
            Recipe::ConsumeDelivery(_) => Self::Consume,
            Recipe::UpdateSubscriptions(_) => Self::Subscriptions,
        }
    }

    /// The name the event records give the kind.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::WillAdmission => "WillAdmission",
            Self::SessionOpen => "SessionOpen",
            Self::WillEnd => "WillEnd",
            Self::SessionDetach => "SessionDetach",
            Self::SessionExpire => "SessionExpire",
            Self::SessionClose => "SessionClose",
            Self::Admission => "Admission",
            Self::RetainedQos0 => "RetainedQoS0",
            Self::Subscriptions => "Subscriptions",
            Self::DeliveryPubrelReady => "DeliveryPubrelReady",
            Self::MessageExpire => "MessageExpire",
            Self::Release => "Release",
            Self::Claim => "Claim",
            Self::Finish => "Finish",
            Self::Consume => "Consume",
            Self::Resolve => "Resolve",
        }
    }
}

pub fn recipe_kind(recipe: &Recipe) -> &'static str {
    CommandKind::of(recipe).name()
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
    /// For a store of `mode` at `db` that is damaged, or whose disk returned an
    /// error, what the operator needs beside the refusal: the file, what was
    /// found, what to do and what it costs.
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
        // What the other modes save comes from their memory: refused, it says
        // nothing of the file.
        let from_memory = phase == ReadPhase::Snapshot && mode != StorageMode::Durable;
        if cause != ReadError::InvalidData || from_memory {
            return None;
        }
        let found = (self.names.iter())
            .find(|(name, _)| *name == "found")
            .map_or(String::new(), |(_, found)| format!(": {found}"));
        let last_checkpoint = if mode == StorageMode::Log {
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
#[derive(Clone, Debug)]
pub struct Session {
    pub id: SessionId,
    pub revision: Revision,
    pub client: SharedBytes,
    pub present: bool,
    pub expiry: SessionExpiry,
    pub opened_by: Option<OperationId>,
    pub detached: Option<Box<SessionDetachment>>,
}
pub struct Boot {
    pub grant: EpochGrant,
    pub sessions: BTreeMap<SharedBytes, Session>,
    pub collect_closed: bool,
    pub sqlite: Option<mqttiumd_store_sqlite::Settings>,
    pub storage_mode: StorageMode,
    pub clock: Arc<BrokerClock>,
    pub civil: CivilClock,
    pub(crate) system_clock: bool,
    pub clock_anchor: SessionClockAnchor,
    /// The shares of its budget the store is over: that of this run is
    /// calculated from the machine, and lower than before, or this version
    /// counts more for each message.
    pub over_budget: Vec<OverLimit>,
}
pub enum Request {
    Recovery(Option<RecoveryCursor>),
    /// Per session, its durable QoS 1/2 obligations: the per-session queue
    /// bound's counts, read once after recovery.
    QueuedCounts,
    Session {
        request: u64,
        client: SharedBytes,
    },
    Effect(OwnedEffect),
    /// The reconcile event of a policy reload or of start-up. It travels
    /// on this ordinary lane, never on the control lane (which overtakes):
    /// every admission sent before it commits first.
    PolicyReconcile(Box<PolicyReconcile>),
    Stop,
}

/// One page of the reconcile event. The writer installs `policy` (its one
/// swap entry point, `swap_access`), then purges.
pub struct PolicyReconcile {
    /// The policy generation the event installs.
    pub generation: u64,
    /// The new snapshot.
    pub policy: mqttiumd_contract::access::SharedAccess,
    /// Whose queued, never-started deliveries are checked against
    /// `policy`: the narrowed principals, or every session at start-up.
    pub scope: PurgeScope,
    /// The cursor of the purge.
    pub after: Option<mqttiumd_contract::ids::DeliveryId>,
    /// Tests: this page answers `ReadError::Unavailable` after the swap and
    /// the purge's begin, before the store runs it (a deferred page).
    #[cfg(test)]
    pub defer: bool,
    /// Tests: the page's size in place of `POLICY_PURGE_PAGE_ROWS`.
    #[cfg(test)]
    pub page_rows: Option<usize>,
}

/// The writer's one entry point that replaces its access policy.
fn swap_access(store: &mut StoreBackend, policy: &mqttiumd_contract::access::SharedAccess) {
    store.set_access_policy(policy.clone());
}
/// A reserved lane: maintenance never waits for a network/business slot.
pub enum ControlRequest {
    WillBarrier {
        connection: ConnectionGeneration,
        client: SharedBytes,
    },
    MessageExpiry {
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    },
    ClockCheckpoint {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    },
    /// A lifecycle command or resolution, with the permit
    /// reserved for its answer, which the answer carries.
    Lifecycle(OwnedEffect, ReplyPermit),
    /// Answered in the order of the control lane and touching no store:
    /// its answer follows every answer to a request queued before it.
    Barrier,
    Collect {
        effect: EffectId,
        collection: ReceiptCollection,
        /// Reserved for the answer, which carries it.
        permit: ReplyPermit,
    },
    Closed(ClosedReceiptCollection),
}
#[derive(Clone)]
pub enum ControlResponse {
    WillBarrier {
        connection: ConnectionGeneration,
        result: Result<bool, Failure>,
    },
    MessageExpiryUnknown {
        now: MessageTime,
        after: Option<ExpiryCursor>,
    },
    /// The store refused the page for now (`ReadError::Unavailable`): a
    /// `log` store at the cap of its second segment while its checkpoint
    /// image is written, no room, or a file another connection holds. Nothing
    /// of the page is left; it is sent again later.
    MessageExpiryDeferred {
        now: MessageTime,
        after: Option<ExpiryCursor>,
    },
    /// The same for a clock checkpoint.
    ClockCheckpointDeferred {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    },
    MessageExpiry {
        now: MessageTime,
        after: Option<ExpiryCursor>,
        result: Result<Arc<mqttiumd_store_api::MessageExpirySweep>, Failure>,
    },
    ClockCheckpoint {
        expected: SessionClockAnchor,
        reading: SessionClockReading,
        result: Result<SessionClockAnchor, Failure>,
    },
    Lifecycle {
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
        /// The request's permit: a copy of the answer carries none.
        permit: ReplyPermit,
    },
    Failed(Failure),
    Barrier,
    Collected {
        effect: EffectId,
        collection: ReceiptCollection,
        result: Result<ReceiptCollectionReply, Failure>,
        /// The request's permit: a copy of the answer carries none.
        permit: ReplyPermit,
    },
    Closed {
        collection: ClosedReceiptCollection,
        result: Result<ClosedReceiptReply, Failure>,
    },
}
pub enum Response {
    Wills {
        effect: EffectId,
        result: Result<WillPage, ReadError>,
    },
    Recovery(Result<RecoveryPage, RecoveryRefused>),
    QueuedCounts(Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError>),
    Session {
        request: u64,
        result: Result<Session, Failure>,
    },
    Store {
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
        targets: Vec<SessionId>,
    },
    Work {
        effect: EffectId,
        session: SessionId,
        result: Result<WorkPage, ReadError>,
    },
    /// The answer to `Request::PolicyReconcile`: the evicted deliveries
    /// (the coordinator evicts them, releases their reservations and
    /// forwards them as expired) and the totals.
    PolicyReconcileDone {
        generation: u64,
        closed_sessions: u32,
        result: Result<PolicyPurgePage, ReadError>,
    },
    Stopped,
}
pub fn collection_details(collection: ReceiptCollection) -> serde_json::Value {
    let closure = collection.closure;
    json!({
        "incarnation": closure.origin.incarnation.get().to_string(),
        "epoch": closure.origin.epoch.get().to_string(),
        "owner": closure.origin.owner.get().to_string(),
        "through": closure.through.get().to_string(),
        "publication_through": closure.publication_through.get().to_string(),
        "payload_through": closure.payload_through.get().to_string(),
        "limit": collection.limit,
    })
}

pub fn returned_closure_details(
    details: &mut serde_json::Value,
    closure: mqttiumd_contract::receipts::ReceiptClosure,
) {
    details["returned_incarnation"] = json!(closure.origin.incarnation.get().to_string());
    details["returned_epoch"] = json!(closure.origin.epoch.get().to_string());
    details["returned_owner"] = json!(closure.origin.owner.get().to_string());
    details["returned_through"] = json!(closure.through.get().to_string());
    details["returned_publication_through"] = json!(closure.publication_through.get().to_string());
    details["returned_payload_through"] = json!(closure.payload_through.get().to_string());
}
#[derive(Clone, Default)]
pub struct Hooks {
    pub directory: Option<PathBuf>,
    pub pause: Vec<String>,
}
impl Hooks {
    fn supports_store(&self, mode: StorageMode) -> bool {
        if self.directory.is_none() || mode == StorageMode::Durable {
            return true;
        }
        !self.pause.is_empty()
            && self.pause.iter().all(|point| match mode {
                StorageMode::Log => matches!(
                    point.as_str(),
                    "log.will.end.before_append"
                        | "log.will.end.before_sync"
                        | "log.will.end.after_sync"
                ),
                StorageMode::Volatile { .. } => point == "volatile.will.end.before_apply",
                StorageMode::Durable => true,
            })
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
/// The messages a store holds.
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

/// What the store holds, as the writer's thread left it: the coordinator reads
/// it without a request.
struct Mirror {
    /// `StoreBackend::has_expiring_publications()`: without one, the empty
    /// sweeps of `MessageExpiry` neither wake the writer's thread nor take a
    /// place of the control lane.
    expiring: AtomicBool,
    messages: AtomicU64,
    payload_bytes: AtomicU64,
    retained: AtomicU64,
}

impl Mirror {
    fn new() -> Self {
        Self {
            expiring: AtomicBool::new(true),
            messages: AtomicU64::new(0),
            payload_bytes: AtomicU64::new(0),
            retained: AtomicU64::new(0),
        }
    }

    /// The writer's thread changed `store`. A store that cannot be read leaves
    /// the numbers of the messages as they were.
    #[inline]
    fn follow(&self, store: &StoreBackend) {
        if let Ok(held) = store.held().map(StoredMessages::from) {
            self.messages.store(held.count, Ordering::Relaxed);
            (self.payload_bytes).store(held.payload_bytes, Ordering::Relaxed);
            self.retained.store(held.retained, Ordering::Relaxed);
        }
        self.expiring
            .store(store.has_expiring_publications(), Ordering::Release);
    }

    fn messages(&self) -> StoredMessages {
        StoredMessages {
            count: self.messages.load(Ordering::Relaxed),
            payload_bytes: self.payload_bytes.load(Ordering::Relaxed),
            retained: self.retained.load(Ordering::Relaxed),
        }
    }
}

/// Dedicated SPSC request/reply store handle for one `DeliveryShard` owner
/// (`LogicalOwnerId(1 + shard_index)`). Shares the writer thread's single
/// request `Wake` so commands from all owners coalesce into one group commit
/// while replies return on each owner's independent bounded channel.
pub struct ShardStoreHandle {
    pub sender: crate::wake::Signalled<Request>,
    pub receiver: crate::wake::LaneReceiver<Response>,
    pub control_sender: crate::wake::Signalled<ControlRequest>,
    pub control_receiver: crate::wake::LaneReceiver<ControlResponse>,
    pub wake: crate::wake::Wake,
}

struct OwnerLane {
    rx: crate::wake::LaneReceiver<Request>,
    rtx: crate::wake::LaneSender<Response>,
    crx: crate::wake::LaneReceiver<ControlRequest>,
    cctx: crate::wake::LaneSender<ControlResponse>,
    wake: crate::wake::Wake,
    pending: VecDeque<Response>,
    pending_control: VecDeque<ControlResponse>,
    staged_control: Option<ControlRequest>,
    closed: bool,
}

impl OwnerLane {
    fn new(
        rx: crate::wake::LaneReceiver<Request>,
        rtx: crate::wake::LaneSender<Response>,
        crx: crate::wake::LaneReceiver<ControlRequest>,
        cctx: crate::wake::LaneSender<ControlResponse>,
        wake: crate::wake::Wake,
    ) -> Self {
        Self {
            rx,
            rtx,
            crx,
            cctx,
            wake,
            pending: VecDeque::new(),
            pending_control: VecDeque::new(),
            staged_control: None,
            closed: false,
        }
    }
}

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
    shard_handles: Vec<ShardStoreHandle>,
    /// Close the request and control lanes of every delivery shard
    /// (`Self::close_shard_lanes`).
    shard_closers: Vec<ShardLaneCloser>,
    handle: Option<JoinHandle<Result<(), Failure>>>,
    /// A stepped writer's exit, recorded where its thread would return it:
    /// such a writer has finished once it is recorded.
    #[cfg(test)]
    stepped: Option<crate::delivery_shard::SteppedExit>,
}

#[cfg(test)]
thread_local! {
    /// What a test does in `Writer::close_shard_lanes` of its thread once
    /// the lanes of the shard of the given index are closed, before the
    /// next shard's.
    pub(crate) static BETWEEN_SHARD_LANE_CLOSES: std::cell::RefCell<Option<LaneCloseSeam>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// What a SUBSCRIBE serves itself of its retained replay in the SQLite
    /// stores opened by the writers this thread makes.
    pub(crate) static INLINE_REPLAYS: std::cell::Cell<mqttiumd_contract::replay_page::InlineBounds> =
        const {
            std::cell::Cell::new(
                mqttiumd_contract::replay_page::InlineBounds::UNTIL_THE_CORE_ASKS_FOR_PAGES,
            )
        };
}

#[cfg(test)]
thread_local! {
    /// The per-session queued counts the coordinator of this thread asked
    /// the store for (`StoreHandle::exec_queued_counts`).
    pub(crate) static QUEUED_COUNTS_REQUESTS: std::cell::Cell<u32> =
        const { std::cell::Cell::new(0) };
}

/// What a test does between two shard lane closes
/// (`BETWEEN_SHARD_LANE_CLOSES`), given the index of the shard just closed.
#[cfg(test)]
pub(crate) type LaneCloseSeam = Box<dyn FnMut(usize)>;

/// Runs the seam of `BETWEEN_SHARD_LANE_CLOSES`, if a test set one.
#[cfg(test)]
fn between_shard_lane_closes(index: usize) {
    BETWEEN_SHARD_LANE_CLOSES.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(index);
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn between_shard_lane_closes(_index: usize) {}

/// The two lanes a delivery shard submits on, closable by the coordinator.
struct ShardLaneCloser {
    requests: crate::wake::LaneCloser<Request>,
    controls: crate::wake::LaneCloser<ControlRequest>,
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
            0,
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
            0,
        )
    }

    /// `spawn_with_clock` with `extra_owners` delivery shards (tests).
    #[cfg(test)]
    pub(crate) fn spawn_sharded_with_clock(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        clock: Arc<dyn SessionClock>,
        extra_owners: usize,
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
            extra_owners,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_configured_sharded(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
        extra_owners: usize,
    ) -> Result<Self, Failure> {
        Self::spawn_with_access(
            path,
            events,
            hooks,
            cancel,
            policy,
            require_existing,
            storage_mode,
            extra_owners,
            None,
            mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES,
            limits(STORED_BYTES).into(),
            ClockStart::DEFAULT,
        )
    }

    /// [`Writer::spawn_configured_sharded`] whose store serves its retained
    /// replay under `access` from its first command (`None`: allow-all),
    /// a `log` store checkpointing at `log_checkpoint_bytes`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_access(
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
        extra_owners: usize,
        access: Option<mqttiumd_contract::access::SharedAccess>,
        log_checkpoint_bytes: u64,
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
            extra_owners,
            access,
            log_checkpoint_bytes,
            limits,
            clock_start,
        )
    }

    /// Closes every delivery shard's request and control lane to the shard:
    /// from here on a shard, even one left running past its deadline, can
    /// submit nothing to this writer. What the lanes already hold is still
    /// the writer's to read.
    pub(crate) fn close_shard_lanes(&self) {
        for (index, lanes) in self.shard_closers.iter().enumerate() {
            lanes.requests.close();
            self.trace_close(index, "request");
            lanes.controls.close();
            self.trace_close(index, "control");
            between_shard_lane_closes(index);
        }
    }

    /// The coordinator's record of the close of the lane of `kind` of the
    /// shard at `index`, whose owner is `index + 1` (the owner lane 0 is the
    /// coordinator's), with the closed shard lanes counted on the lanes.
    fn trace_close(&self, index: usize, kind: &'static str) {
        crate::model_trace::emit(|| {
            Some(
                crate::model_trace::Record::new(
                    crate::model_trace::Actor::Coord,
                    "CloseLane",
                    serde_json::json!({ "closed": self.closed_shard_lanes() }),
                )
                .shard(index as u64 + 1)
                .kind(kind),
            )
        });
    }

    /// The shard lanes that refuse their senders, read on the lanes, as
    /// (owner, kind): the shard at `index` is the owner `index + 1`
    /// (`model-trace` records).
    pub(crate) fn closed_shard_lanes(&self) -> Vec<(u64, &'static str)> {
        let mut closed = Vec::new();
        for (index, lanes) in self.shard_closers.iter().enumerate() {
            let owner = index as u64 + 1;
            if lanes.requests.is_closed() {
                closed.push((owner, "request"));
            }
            if lanes.controls.is_closed() {
                closed.push((owner, "control"));
            }
        }
        closed
    }

    /// Takes the dedicated `ShardStoreHandle`s created for `extra_owners`.
    pub(crate) fn take_shard_handles(&mut self) -> Vec<ShardStoreHandle> {
        std::mem::take(&mut self.shard_handles)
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
        extra_owners: usize,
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
            extra_owners,
            None,
            mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES,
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
        extra_owners: usize,
        access: Option<mqttiumd_contract::access::SharedAccess>,
        log_checkpoint_bytes: u64,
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
            extra_owners,
        )?;
        start.access = access;
        start.log_checkpoint_bytes = log_checkpoint_bytes;
        start.limits = limits;
        start.clock_start = clock_start;
        let handle = thread::Builder::new()
            .name(match storage_mode {
                StorageMode::Durable => "sqlite-writer".into(),
                StorageMode::Log => "log-writer".into(),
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
        extra_owners: usize,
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
            extra_owners,
        )?;
        writer.stepped = Some(Arc::default());
        Ok((writer, start))
    }

    /// Where the caller of a stepped writer records the result of its
    /// last step's `WriterTurn::Exit`, as the thread returns it.
    #[cfg(test)]
    pub(crate) fn stepped_exit_cell(&self) -> crate::delivery_shard::SteppedExit {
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
        extra_owners: usize,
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

        let mut lanes = Vec::with_capacity(1 + extra_owners);
        lanes.push(OwnerLane::new(rx, rtx, crx, cctx, wake.clone()));
        let mut shard_handles = Vec::with_capacity(extra_owners);
        let mut shard_closers = Vec::with_capacity(extra_owners);
        for _ in 0..extra_owners {
            let swake = crate::wake::Wake::new();
            let (stx, srx) = crate::wake::signalled_with_space(QUEUE, &requests, &swake);
            let (srtx, srrx) = crate::wake::bounded_with_space(QUEUE * 2, &requests);
            let (sctx, scrx) = crate::wake::signalled_with_space(CONTROL_QUEUE, &requests, &swake);
            shard_closers.push(ShardLaneCloser {
                requests: srx.closer(),
                controls: scrx.closer(),
            });
            let (scctx, sccrx) = crate::wake::bounded_with_space(CONTROL_QUEUE, &requests);
            lanes.push(OwnerLane::new(srx, srtx, scrx, scctx, swake.clone()));
            shard_handles.push(ShardStoreHandle {
                sender: stx,
                receiver: srrx,
                control_sender: sctx,
                control_receiver: sccrx,
                wake: swake,
            });
        }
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
                shard_handles,
                shard_closers,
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
                lanes,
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
                log_checkpoint_bytes: mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES,
                clock_start: ClockStart::DEFAULT,
                limits: limits(STORED_BYTES).into(),
                #[cfg(test)]
                inline_replays: INLINE_REPLAYS.get(),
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

/// What the writer thread starts from: its start-up parameters and the
/// writer's side of every lane.
pub(crate) struct WriterStart {
    path: PathBuf,
    clock: Arc<dyn SessionClock>,
    system_clock: bool,
    policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    require_existing: bool,
    storage_mode: StorageMode,
    btx: mpsc::SyncSender<Result<Boot, Failure>>,
    /// Counts what the opening of the store completes (`Writer::opening`).
    opening: Progress,
    /// Counts what the writer completes at the stop (`Writer::ending`).
    ending: Progress,
    lanes: Vec<OwnerLane>,
    requests: crate::wake::Wake,
    save: crate::signals::Request,
    events: Events,
    hooks: Hooks,
    cancel: Arc<AtomicBool>,
    worker_mirror: Arc<Mirror>,
    worker_resolve_pending: Arc<AtomicUsize>,
    worker_entered: Arc<AtomicBool>,
    idle: Option<Duration>,
    /// The access policy the store's retained replay serves under from its
    /// first command (`None`: allow-all until a reconcile installs one).
    access: Option<mqttiumd_contract::access::SharedAccess>,
    /// A `log` store's checkpoint threshold (`mqttiumd_log_checkpoint_bytes`).
    log_checkpoint_bytes: u64,
    /// The limits the store opens under.
    limits: RunLimits,
    /// What the start does about the civil clock of the machine.
    clock_start: ClockStart,
    /// `INLINE_REPLAYS`.
    #[cfg(test)]
    inline_replays: mqttiumd_contract::replay_page::InlineBounds,
}

impl WriterStart {
    /// This start-up, its `log` store checkpointing at `bytes`.
    #[cfg(test)]
    pub(crate) fn with_log_checkpoint_bytes(mut self, bytes: u64) -> Self {
        self.log_checkpoint_bytes = bytes;
        self
    }

    /// The writer thread's body.
    fn run(self) -> Result<(), Failure> {
        let Some(mut writer) = self.boot() else {
            return Ok(());
        };
        loop {
            let turn = writer.turn();
            writer.announce_cancel();
            match turn {
                WriterTurn::Again => {}
                WriterTurn::Wait { timeout, .. } => {
                    #[cfg(feature = "bench-stats")]
                    {
                        writer.bench_stats.wait_returns += 1;
                    }
                    writer.requests.wait_for(timeout);
                }
                WriterTurn::Exit(result) => {
                    #[cfg(feature = "bench-stats")]
                    writer.bench_stats.emit();
                    return result;
                }
            }
        }
    }

    /// The thread's start-up: opens the store and offers the boot to the
    /// owner. `None` where the thread ends there, its result `Ok(())`.
    pub(crate) fn boot(self) -> Option<WriterLoop> {
        let WriterStart {
            path,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            btx,
            opening,
            ending,
            lanes,
            requests,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            worker_entered,
            idle,
            access,
            log_checkpoint_bytes,
            limits,
            clock_start,
            #[cfg(test)]
            inline_replays,
        } = self;
        let opened = bootstrap_bound(
            &opening,
            &path,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            limits,
            ClockWait {
                given: clock_start,
                events: Some(&events),
            },
        );
        let (store, boot) = match opened {
            Ok(value) => value,
            Err(error) => {
                let _ = btx.send(Err(error));
                return None;
            }
        };
        let mut store = store;
        if let Some(access) = access {
            store.set_access_policy(access);
        }
        if log_checkpoint_bytes != mqttiumd_store_volatile::log::DEFAULT_CHECKPOINT_BYTES
            && let StoreBackend::Log(log) = &mut store
        {
            log.set_checkpoint_bytes(log_checkpoint_bytes);
        }
        #[cfg(test)]
        if let StoreBackend::Durable(sqlite) = &mut store {
            sqlite.set_inline_replays(inline_replays);
        }
        #[cfg(feature = "test-hooks")]
        log_test_controls(&mut store, &hooks);
        worker_mirror.follow(&store);
        if btx.send(Ok(boot)).is_err() {
            return None;
        }
        worker_entered.store(true, Ordering::Release);
        // Barriers and one-shot controls of a test run address one
        // command at a time: no group is formed while they exist.
        let group = if hooks.directory.is_some() || group_of_one_for_test() {
            1
        } else {
            commit_group(storage_mode)
        };
        Some(WriterLoop {
            store,
            lanes,
            requests,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            idle,
            group,
            stopping: false,
            stop_result: Ok(()),
            state: BusinessState::default(),
            members: Vec::with_capacity(group),
            deferred_reads: VecDeque::new(),
            pages_time: Duration::ZERO,
            rx_buf: VecDeque::new(),
            shard_rr: 0,
            cancel_announced: false,
            ending,
            #[cfg(feature = "test-hooks")]
            duplicate_control: None,
            #[cfg(feature = "bench-stats")]
            bench_stats: BenchWriterStats::new(),
        })
    }
}

#[cfg(feature = "bench-stats")]
struct BenchWriterStats {
    started: Instant,
    turns: u64,
    wait_returns: u64,
    groups: u64,
    members: u64,
    /// Buckets: 1, 2, 3..4, 5..8, 9..16, 17..32, 33..64, 65..128, 129+
    group_buckets: [u64; 9],
    apply_group_ns_total: u64,
    apply_group_ns_max: u64,
    /// `(elapsed_ms, wal_len_before, pause_us)` whenever `LogStore` compacts inline.
    checkpoints: Vec<(u64, u64, u64)>,
}

#[cfg(feature = "bench-stats")]
impl BenchWriterStats {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            turns: 0,
            wait_returns: 0,
            groups: 0,
            members: 0,
            group_buckets: [0; 9],
            apply_group_ns_total: 0,
            apply_group_ns_max: 0,
            checkpoints: Vec::new(),
        }
    }

    fn record_group(
        &mut self,
        len: usize,
        dur: Duration,
        wal_before: Option<u64>,
        wal_after: Option<u64>,
    ) {
        self.groups += 1;
        self.members += len as u64;
        let b = match len {
            0 | 1 => 0,
            2 => 1,
            3..=4 => 2,
            5..=8 => 3,
            9..=16 => 4,
            17..=32 => 5,
            33..=64 => 6,
            65..=128 => 7,
            _ => 8,
        };
        self.group_buckets[b] += 1;
        let ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
        self.apply_group_ns_total = self.apply_group_ns_total.saturating_add(ns);
        self.apply_group_ns_max = self.apply_group_ns_max.max(ns);
        if let (Some(before), Some(after)) = (wal_before, wal_after)
            && after < before
        {
            let elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.checkpoints.push((elapsed_ms, before, ns / 1_000));
        }
    }

    fn emit(&self) {
        let payload = json!({
            "turns": self.turns,
            "wait_returns": self.wait_returns,
            "groups": self.groups,
            "members": self.members,
            "mean_group": if self.groups == 0 { 0.0 } else { self.members as f64 / self.groups as f64 },
            "wakes_per_member": if self.members == 0 { 0.0 } else { self.wait_returns as f64 / self.members as f64 },
            "group_buckets_1_2_4_8_16_32_64_128_256": self.group_buckets,
            "mean_group_us": if self.groups == 0 { 0.0 } else { self.apply_group_ns_total as f64 / 1e3 / self.groups as f64 },
            "max_group_us": self.apply_group_ns_max as f64 / 1e3,
            "checkpoints_ms_wal_us": self.checkpoints,
        });
        let line = format!("BENCH_WRITER_STATS {payload}\n");
        if let Ok(path) = std::env::var("MQTTIUMD_BENCH_STATS_PATH") {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .and_then(|mut f| std::io::Write::write_all(&mut f, line.as_bytes()));
        } else {
            eprint!("{line}");
        }
    }
}

/// What one pass of the writer's loop asks of whoever runs it.
pub(crate) enum WriterTurn {
    /// Run the next pass at once.
    Again,
    /// Wait on `WriterLoop::requests` for a signal or `timeout`, if it has
    /// one, then run the next pass. `stalled`: an owner's reply lane is
    /// full; the owner's receive that frees a place signals the writer.
    Wait {
        timeout: Option<Duration>,
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "the thread waits the same way either way")
        )]
        stalled: bool,
    },
    /// The writer stopped with this result; no pass follows.
    Exit(Result<(), Failure>),
}

#[cfg(test)]
impl WriterTurn {
    /// The wait this pass asks for: `None` for none, `Some(None)` for a
    /// wait only a signal ends, `Some(Some(bound))` for one also bounded.
    pub(crate) fn wait_bound(&self) -> Option<Option<Duration>> {
        match self {
            Self::Wait { timeout, .. } => Some(*timeout),
            _ => None,
        }
    }
}

/// The writer thread's state from one pass of its loop to the next: what the
/// thread owned once its store was open.
pub(crate) struct WriterLoop {
    store: StoreBackend,
    lanes: Vec<OwnerLane>,
    /// Signalled by every request lane; the writer waits on it.
    requests: crate::wake::Wake,
    /// Raised for an image now (`Writer::save`).
    save: crate::signals::Request,
    events: Events,
    hooks: Hooks,
    cancel: Arc<AtomicBool>,
    worker_mirror: Arc<Mirror>,
    worker_resolve_pending: Arc<AtomicUsize>,
    /// The bound of a wait with no store deadline: the hooks directory's
    /// 1 ms poll, or none.
    idle: Option<Duration>,
    group: usize,
    stopping: bool,
    stop_result: Result<(), Failure>,
    state: BusinessState,
    members: Vec<Member>,
    /// The pages asked for and not read yet, in order. The core has one page
    /// at most on its way for each session (`permits::Pool::Page`).
    deferred_reads: VecDeque<(usize, EffectId, Effect)>,
    /// How long the pages may take between two commits: as long as the last
    /// commit, `PAGES_MOST` at most.
    pages_time: Duration,
    rx_buf: VecDeque<Request>,
    shard_rr: usize,
    /// The coordinator was signalled for the cancel flag (`announce_cancel`).
    cancel_announced: bool,
    /// What the stop completed (`Writer::ending`).
    ending: Progress,
    #[cfg(feature = "test-hooks")]
    duplicate_control: Option<ControlResponse>,
    #[cfg(feature = "bench-stats")]
    bench_stats: BenchWriterStats,
}

impl WriterLoop {
    /// The wake every request lane signals, on which the writer waits.
    #[cfg(test)]
    pub(crate) fn requests(&self) -> &crate::wake::Wake {
        &self.requests
    }

    /// The replies published to the coordinator that it has not read.
    #[cfg(test)]
    pub(crate) fn coordinator_replies_queued(&self) -> usize {
        self.lanes[0].rtx.queued()
    }

    /// Whether the writer has taken `Request::Stop`.
    #[cfg(test)]
    pub(crate) fn stopping(&self) -> bool {
        self.stopping
    }

    /// The checkpoint threshold of the writer's store when it is a log store.
    #[cfg(test)]
    pub(crate) fn log_checkpoint_bytes_for_test(&self) -> Option<u64> {
        match &self.store {
            StoreBackend::Log(log) => Some(log.checkpoint_bytes()),
            _ => None,
        }
    }

    /// The writer's store when it is a log store, as a test instruments it.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn log_store_for_test(&mut self) -> Option<&mut mqttiumd_store_volatile::LogStore> {
        match &mut self.store {
            StoreBackend::Log(log) => Some(log),
            _ => None,
        }
    }

    /// Whether the medium of the durable store takes no write.
    #[cfg(test)]
    pub(crate) fn refuse_writes(&mut self, refused: bool) {
        self.store.refuse_writes(refused);
    }

    /// An administrative command applied to the writer's store between two
    /// passes, as a test prepares a store's state.
    #[cfg(test)]
    pub(crate) fn admin_for_test(
        &mut self,
        command: mqttiumd_store_api::AdminCommand,
    ) -> Result<mqttiumd_store_api::AdminDone, mqttiumd_store_api::AdminRefused> {
        self.store.admin(command)
    }

    /// After a pass: a cancel flag this writer finds set for the first
    /// time, which a failure of its own may have set, signals the
    /// coordinator, which reads the flag only once awake. A flag the
    /// coordinator set costs it one spurious wake-up.
    pub(crate) fn announce_cancel(&mut self) {
        if !self.cancel_announced && self.cancel.load(Ordering::Relaxed) {
            self.cancel_announced = true;
            self.lanes[0].wake.wake();
        }
    }

    /// One pass of the writer's loop. It never blocks on its lanes: where
    /// the loop waited, the pass returns `Wait` and the caller waits.
    pub(crate) fn turn(&mut self) -> WriterTurn {
        let WriterLoop {
            store,
            lanes,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            idle,
            group,
            stopping,
            stop_result,
            state,
            members,
            deferred_reads,
            pages_time,
            rx_buf,
            shard_rr,
            ending,
            #[cfg(feature = "test-hooks")]
            duplicate_control,
            #[cfg(feature = "bench-stats")]
            bench_stats,
            ..
        } = self;
        #[cfg(feature = "bench-stats")]
        {
            bench_stats.turns += 1;
        }
        let (idle, group) = (*idle, *group);
        #[cfg(feature = "test-hooks")]
        if replay_controls(store, state, hooks, events).is_err() {
            cancel.store(true, Ordering::Relaxed);
        }
        // A reply lane an owner has not drained is retried once the
        // owner frees a place (the lane signals `requests`); a dirty
        // volatile store's snapshot bounds the wait; nothing else here
        // waits on a timer.
        let mut stalled = false;
        let mut bound = idle;
        let mut any_control_pending = false;
        // A budget of this pass ended with work perhaps still queued:
        // its signal may be spent, so another pass follows, never a wait.
        let mut more = false;
        // An answer left: from the stop on, a step of the store, whether it
        // is a commit or a refusal (`Writer::ending`).
        let mut answered = false;
        for (idx, lane) in lanes.iter_mut().enumerate() {
            // Tests: the effects whose answers this flush transferred.
            #[cfg(test)]
            let mut answers: Vec<_> = lane
                .pending_control
                .iter()
                .map(control_answer_for_test)
                .collect();
            let mut woke = match hand_over_control(idx, lane) {
                Ok(woke) => woke,
                Err(OwnerGone) if idx == 0 => {
                    return WriterTurn::Exit(if *stopping {
                        std::mem::replace(stop_result, Ok(()))
                    } else {
                        store.last_image(events, ending)
                    });
                }
                Err(OwnerGone) => {
                    lane.closed = true;
                    lane.pending_control.clear();
                    false
                }
            };
            stalled |= !lane.pending_control.is_empty();
            #[cfg(test)]
            let mut answers: Vec<_> = {
                answers.truncate(answers.len() - lane.pending_control.len());
                answers.into_iter().flatten().collect()
            };
            // Replies leave in the order of their owner's requests,
            // transferred in one batch lock per owner.
            if !lane.pending.is_empty() {
                #[cfg(feature = "model-trace")]
                let traced = trace_releases(idx, &lane.pending);
                #[cfg(test)]
                let answering: Vec<_> = lane.pending.iter().map(answer_for_test).collect();
                match lane.rtx.try_send_drain(&mut lane.pending) {
                    Some(moved) => {
                        #[cfg(feature = "model-trace")]
                        for traced in traced.into_iter().take(moved) {
                            crate::model_trace::emit(|| traced);
                        }
                        #[cfg(test)]
                        answers.extend(answering.into_iter().take(moved).flatten());
                        if moved > 0 {
                            woke = true;
                        }
                        if !lane.pending.is_empty() {
                            stalled = true;
                        }
                    }
                    None => {
                        if idx == 0 {
                            return WriterTurn::Exit(if *stopping {
                                std::mem::replace(stop_result, Ok(()))
                            } else {
                                store.last_image(events, ending)
                            });
                        }
                        lane.closed = true;
                        lane.pending.clear();
                    }
                }
            }
            answered |= woke;
            if woke {
                #[cfg(test)]
                crate::wake::announce_answers_for_test(answers);
                lane.wake.wake();
            }
            if !lane.pending_control.is_empty() {
                any_control_pending = true;
            }
        }
        if std::mem::take(&mut answered) && cancel.load(Ordering::Relaxed) {
            ending.completed();
        }
        if *stopping && lanes[0].pending.is_empty() {
            return WriterTurn::Exit(std::mem::replace(stop_result, Ok(())));
        }
        // Even a completely unread ordinary result lane cannot prevent
        // a reserved receipt closure from committing and replying.
        #[cfg(feature = "test-hooks")]
        if lanes[0].pending_control.is_empty()
            && let Some(dup) = duplicate_control.take()
        {
            lanes[0].pending_control.push_back(dup);
        }
        // The reserved lane does not wait for the business lane:
        // every control request queued now is served in this pass
        // and its answer handed over at once. The session commands that
        // follow each other on owner 0 are committed together, with the
        // ordinary commands of the pass (`commit_pass`); the requests
        // behind them are served in the next pass. An answer the owner
        // has no room for waits in `pending_control` and stops the
        // lane until the next pass. A lane that spends its budget asks
        // for another pass: what it left queued may have spent its
        // signal before this pass.
        let mut session = SessionCommands::default();
        for (idx, lane) in lanes.iter_mut().enumerate() {
            let mut budget = CONTROL_QUEUE;
            loop {
                if lane.closed || !lane.pending_control.is_empty() {
                    break;
                }
                if budget == 0 {
                    any_control_pending = true;
                    more = true;
                    break;
                }
                budget -= 1;
                let next_req = if let Some(staged) = lane.staged_control.take() {
                    Ok(staged)
                } else {
                    lane.crx.try_recv()
                };
                match next_req {
                    Ok(ControlRequest::Lifecycle(effect, permit))
                        if idx == 0 && group > 1 && joins_a_group(effect.effect()) =>
                    {
                        // The ordinary commands keep half of each commit.
                        more |= session.take(effect, permit, lane, group / 2);
                        break;
                    }
                    Ok(request) => {
                        let _resolve_done = (idx == 0
                            && matches!(
                                &request,
                                ControlRequest::Lifecycle(e, _)
                                    if matches!(
                                        e.effect(),
                                        Effect::ResolveAndFence { .. }
                                    )
                            ))
                        .then(|| ResolveCreditRelease {
                            pending: worker_resolve_pending,
                            wake: &lane.wake,
                        });
                        let reply = control_response(store, request, events, hooks, cancel, state);
                        drop(_resolve_done);
                        worker_mirror.follow(store);
                        #[cfg(feature = "test-hooks")]
                        if idx == 0 {
                            if let ControlResponse::Collected {
                                collection,
                                result: Ok(ReceiptCollectionReply::Applied { .. }),
                                ..
                            } = &reply
                                && hooks.directory.as_ref().is_some_and(|d| {
                                    consume_file(&d.join("duplicate-close-result"))
                                })
                            {
                                let _ = events.emit(
                                    "receipt_collection_result_duplicated",
                                    json!({
                                        "command_kind": "ReceiptCollection",
                                        "details": collection_details(*collection),
                                    }),
                                );
                                *duplicate_control = Some(reply.clone());
                            }
                            if let ControlResponse::MessageExpiry {
                                now,
                                after,
                                result: Ok(_),
                                ..
                            } = &reply
                                && hooks.directory.as_ref().is_some_and(|d| {
                                    consume_file(&d.join("duplicate-next-message-expire-result"))
                                })
                            {
                                let _ = events.emit(
                                    "message_expiry_result_duplicated",
                                    json!({
                                        "details": message_expiry_details(*now,*after),
                                    }),
                                );
                                *duplicate_control = Some(reply.clone());
                            }
                        }
                        #[cfg(feature = "model-trace")]
                        let traced = trace_transfer(idx, &reply);
                        match lane.cctx.try_send(reply) {
                            Ok(()) => {
                                #[cfg(feature = "model-trace")]
                                crate::model_trace::emit(|| traced);
                                lane.wake.wake();
                                answered = true;
                                control_answered();
                            }
                            Err(TrySendError::Full(reply)) => {
                                lane.pending_control.push_back(reply);
                                any_control_pending = true;
                            }
                            Err(TrySendError::Disconnected(_)) => {
                                if idx == 0 {
                                    return WriterTurn::Exit(if *stopping {
                                        std::mem::replace(stop_result, Ok(()))
                                    } else {
                                        store.last_image(events, ending)
                                    });
                                }
                                lane.closed = true;
                            }
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        if idx == 0 {
                            return WriterTurn::Exit(if *stopping {
                                std::mem::replace(stop_result, Ok(()))
                            } else {
                                store.last_image(events, ending)
                            });
                        }
                        lane.closed = true;
                    }
                }
            }
            if lane.staged_control.is_some() {
                any_control_pending = true;
            }
        }
        if answered && cancel.load(Ordering::Relaxed) {
            ending.completed();
        }
        members.clear();
        type NonGroupItem = (usize, Result<(EffectId, Effect), Request>);
        let mut other: Option<NonGroupItem> = None;
        let mut wide = None;
        let mut coord_closed = false;
        let mut waits = false;
        // Answers that the coordinator does not read, and a stop, hold the
        // ordinary commands only.
        let ordinary = !*stopping && (lanes.len() > 1 || lanes[0].pending.is_empty());
        if ordinary {
            // Consecutive Persist commands across all owners commit
            // as one group transaction, behind the session commands of the
            // pass. Read-only LoadWork requests
            // run immediately after the group commit so they see all
            // newly committed rows without shattering the batch.
            let room = group - session.commands.len();
            let lane_count = lanes.len();
            if lanes[0].pending.is_empty()
                && let Some(Request::Effect(effect)) =
                    rx_buf.pop_front_if(|request| is_wide_request(request))
            {
                // Found behind others in the last pass, whose answers have
                // left since. It is the commit of this pass, behind that of the
                // session commands, as a group is of another: the pages not
                // read yet come after it.
                wide = Some(effect.into_parts());
            } else if lane_count == 1 {
                if rx_buf.len() < room {
                    let want = room - rx_buf.len();
                    let (_, disconnected) = lanes[0].rx.drain_into_deque(rx_buf, want);
                    if disconnected && rx_buf.is_empty() {
                        coord_closed = true;
                    }
                }
                while members.len() < room && deferred_reads.len() < QUEUE {
                    let Some(request) = rx_buf.pop_front() else {
                        let (taken, disconnected) =
                            lanes[0].rx.drain_into_deque(rx_buf, room - members.len());
                        if taken == 0 {
                            if disconnected {
                                coord_closed = true;
                            }
                            break;
                        }
                        continue;
                    };
                    if is_wide_request(&request)
                        && !(members.is_empty() && deferred_reads.is_empty())
                    {
                        rx_buf.push_front(request);
                        break;
                    }
                    match request {
                        Request::Effect(effect) => match effect.into_parts() {
                            (effect, Effect::Persist { command })
                                if group > 1 && !command.recipe.get().is_wide() =>
                            {
                                members.push(Member {
                                    owner_idx: 0,
                                    effect,
                                    command,
                                });
                            }
                            (effect, work @ Effect::LoadWork { .. }) if group > 1 => {
                                deferred_reads.push_back((0, effect, work));
                            }
                            (effect, work) => {
                                other = Some((0, Ok((effect, work))));
                                break;
                            }
                        },
                        request => {
                            other = Some((0, Err(request)));
                            break;
                        }
                    }
                }
            } else {
                // Drain-first multi-owner scheduling: delivery shards
                // (`1..lane_count`) release store references and
                // Receive Maximum slots (`FinishDelivery`), whereas
                // Coordinator (`0`) allocates `1..N` references per
                // admission. Drain shards first up to `shard_budget`,
                // reserve `coord_reserve` slots for Coordinator so
                // publishers never starve, then backfill any unused
                // slots from shards.
                let shard_count = lane_count - 1;
                let coord_reserve = (room / 8).clamp(8, 64).min(room);
                let shard_budget = room - coord_reserve;
                let drain_shards = |lanes: &mut [OwnerLane],
                                    members: &mut Vec<Member>,
                                    deferred_reads: &mut VecDeque<(usize, EffectId, Effect)>,
                                    other: &mut Option<NonGroupItem>,
                                    limit: usize,
                                    start: usize| {
                    while members.len() < limit && deferred_reads.len() < QUEUE && other.is_none() {
                        let mut made_progress = false;
                        for step in 0..shard_count {
                            if members.len() >= limit
                                || deferred_reads.len() >= QUEUE
                                || other.is_some()
                            {
                                break;
                            }
                            let idx = 1 + ((start + step) % shard_count);
                            if lanes[idx].closed || !lanes[idx].pending.is_empty() {
                                continue;
                            }
                            match lanes[idx].rx.try_recv() {
                                Ok(Request::Effect(effect)) => {
                                    made_progress = true;
                                    match effect.into_parts() {
                                        (effect, Effect::Persist { command }) if group > 1 => {
                                            members.push(Member {
                                                owner_idx: idx,
                                                effect,
                                                command,
                                            });
                                        }
                                        (effect, work @ Effect::LoadWork { .. }) if group > 1 => {
                                            deferred_reads.push_back((idx, effect, work));
                                        }
                                        (effect, work) => {
                                            *other = Some((idx, Ok((effect, work))));
                                            break;
                                        }
                                    }
                                }
                                Ok(request) => {
                                    made_progress = true;
                                    *other = Some((idx, Err(request)));
                                    break;
                                }
                                Err(TryRecvError::Empty) => {}
                                Err(TryRecvError::Disconnected) => {
                                    lanes[idx].closed = true;
                                }
                            }
                        }
                        if !made_progress {
                            break;
                        }
                    }
                };
                drain_shards(
                    lanes,
                    members,
                    deferred_reads,
                    &mut other,
                    shard_budget,
                    *shard_rr,
                );
                while lanes[0].pending.is_empty()
                    && members.len() < room
                    && deferred_reads.len() < QUEUE
                    && other.is_none()
                {
                    match lanes[0].rx.try_recv() {
                        Ok(request)
                            if is_wide_request(&request)
                                && !(members.is_empty() && deferred_reads.is_empty()) =>
                        {
                            rx_buf.push_front(request);
                            break;
                        }
                        Ok(Request::Effect(effect)) => match effect.into_parts() {
                            (effect, Effect::Persist { command })
                                if group > 1 && !command.recipe.get().is_wide() =>
                            {
                                members.push(Member {
                                    owner_idx: 0,
                                    effect,
                                    command,
                                });
                            }
                            (effect, work @ Effect::LoadWork { .. }) if group > 1 => {
                                deferred_reads.push_back((0, effect, work));
                            }
                            (effect, work) => {
                                other = Some((0, Ok((effect, work))));
                                break;
                            }
                        },
                        Ok(request) => {
                            other = Some((0, Err(request)));
                            break;
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            coord_closed = true;
                            break;
                        }
                    }
                }
                if !coord_closed && members.len() < room && other.is_none() {
                    drain_shards(lanes, members, deferred_reads, &mut other, room, *shard_rr);
                }
                *shard_rr = (*shard_rr + 1) % shard_count;
            }
            #[cfg(feature = "test-hooks")]
            if !members.is_empty()
                || !deferred_reads.is_empty()
                || wide.is_some()
                || other.is_some()
            {
                hold_ordinary(hooks);
            }
            #[cfg(test)]
            if STOP_BEFORE_COMMIT.with(std::cell::Cell::get)
                && !members.is_empty()
                && matches!(other, Some((0, Err(Request::Stop))))
            {
                // The planted defect: the coordinator's Stop is handled
                // before the commit of the group formed in the same pass.
                other = None;
                *stop_result = store.last_image(events, ending);
                lanes[0].pending.push_back(Response::Stopped);
                *stopping = true;
                crate::model_trace::emit(|| Some(trace_stop_taken()));
                writer_step(WriterStep::StopTaken);
            }
        }
        // The answers of the session commands leave in this pass.
        let idle_turn = !ordinary
            || members.is_empty() && deferred_reads.is_empty() && wide.is_none() && other.is_none();
        let to_group = !session.commands.is_empty() || !members.is_empty();
        let commit_start = (to_group || wide.is_some()).then(crate::mono::now);
        if to_group {
            #[cfg(feature = "bench-stats")]
            let (bench_len, bench_wal_before) =
                (session.commands.len() + members.len(), store.log_wal_len());
            commit_pass(
                store,
                &mut state.refusals,
                &mut session,
                members,
                events,
                cancel,
                lanes,
            );
            #[cfg(feature = "bench-stats")]
            bench_stats.record_group(
                bench_len,
                commit_start.map_or(Duration::ZERO, crate::mono::since),
                bench_wal_before,
                store.log_wal_len(),
            );
            members.clear();
            for question in session.questions.drain(..) {
                let answer = control_response(store, question, events, hooks, cancel, state);
                lanes[0].pending_control.push_back(answer);
            }
            worker_mirror.follow(store);
            // The answers of the session commands do not wait for the reads
            // behind the group.
            match hand_over_control(0, &mut lanes[0]) {
                Ok(woke) => {
                    if woke {
                        lanes[0].wake.wake();
                        if cancel.load(Ordering::Relaxed) {
                            ending.completed();
                        }
                    }
                    any_control_pending |= !lanes[0].pending_control.is_empty();
                }
                Err(OwnerGone) => {
                    return WriterTurn::Exit(if *stopping {
                        std::mem::replace(stop_result, Ok(()))
                    } else {
                        store.last_image(events, ending)
                    });
                }
            }
        }
        if let Some((effect, work)) = wide {
            let resp = effect_response(store, effect, work, events, hooks, cancel, state);
            lanes[0].pending.push_back(resp);
            worker_mirror.follow(store);
        }
        if let Some(start) = commit_start {
            let took = crate::mono::since(start);
            #[cfg(test)]
            let took = COMMIT_TAKES.with(std::cell::Cell::get).unwrap_or(took);
            *pages_time = took.min(PAGES_MOST);
        }
        if ordinary {
            // One page at least, then others for as long as the last commit
            // took: the commands that came meanwhile wait no longer. A request
            // that no group takes comes after the pages asked for before it.
            if !deferred_reads.is_empty() {
                let pages_start = crate::mono::now();
                while let Some((owner_idx, effect, work)) = deferred_reads.pop_front() {
                    let resp = effect_response(store, effect, work, events, hooks, cancel, state);
                    lanes[owner_idx].pending.push_back(resp);
                    if other.is_none() && crate::mono::since(pages_start) >= *pages_time {
                        break;
                    }
                }
            }
            match other {
                Some((owner_idx, Err(Request::Stop))) => {
                    if owner_idx == 0 {
                        *stop_result = store.last_image(events, ending);
                        lanes[0].pending.push_back(Response::Stopped);
                        *stopping = true;
                        crate::model_trace::emit(|| Some(trace_stop_taken()));
                        writer_step(WriterStep::StopTaken);
                    } else {
                        lanes[owner_idx].pending.push_back(Response::Stopped);
                    }
                }
                Some((owner_idx, Err(request))) => {
                    let resp = business_response(store, request, events, hooks, cancel, state);
                    lanes[owner_idx].pending.push_back(resp);
                    worker_mirror.follow(store);
                }
                Some((owner_idx, Ok((effect, work)))) => {
                    let resp = effect_response(store, effect, work, events, hooks, cancel, state);
                    lanes[owner_idx].pending.push_back(resp);
                    worker_mirror.follow(store);
                }
                None => {}
            }
            if coord_closed && lanes[0].pending.is_empty() {
                return WriterTurn::Exit(store.last_image(events, ending));
            }
            // All request lanes signal `requests`. Any reply produced
            // in this turn is published on the next loop pass before waiting.
            waits = idle_turn && !more && !coord_closed && !any_control_pending && !stalled;
        }
        // The snapshot is scheduled whether or not the ordinary lanes
        // were served: a parked answer does not postpone it.
        if !*stopping {
            // Owed later, if at all: this pass took what was due.
            let now = crate::mono::now();
            state.refusals.look(store, events, cancel, now);
            let owed = store
                .periodic_image(events, cancel, save.take(), now, || {
                    Progress::until(Arc::clone(cancel))
                })
                .into_iter()
                .chain(state.refusals.due())
                .min()
                .map(|due| due.saturating_duration_since(crate::mono::now()));
            bound = match (bound, owed) {
                (Some(bound), Some(owed)) => Some(bound.min(owed)),
                (bound, owed) => bound.or(owed),
            };
        }
        if waits {
            return WriterTurn::Wait {
                timeout: bound,
                stalled: false,
            };
        }
        if stalled && idle_turn && !more {
            // A request of another, unblocked owner wakes the writer at
            // once (D8), and so does the place the stalled owner frees.
            return WriterTurn::Wait {
                timeout: bound,
                stalled: true,
            };
        }
        WriterTurn::Again
    }
}

/// Whether `effect` is committed with those around it. A command that names
/// its receivers in the packed form is long: it is committed alone, once the
/// answers to what came before it have left.
fn joins_a_group(effect: &Effect) -> bool {
    matches!(effect, Effect::Persist { command } if !command.recipe.get().is_wide())
}

/// Whether `request` is a command that [`joins_a_group`] keeps alone.
fn is_wide_request(request: &Request) -> bool {
    matches!(request, Request::Effect(effect)
        if matches!(effect.effect(), Effect::Persist { command } if command.recipe.get().is_wide()))
}

/// Single-threaded synchronous store engine for `--storage-mode volatile`
/// (when test-hooks are inactive), eliminating cross-thread channels, mutex
/// handoffs, Condvar wakeups, and `Arc` cache-line bouncing on every durable
/// command while preserving the exact `VolatileStore`, `DurableStore`, and
/// atomic SQLite snapshot semantics.
pub(crate) struct DirectWriter {
    store: StoreBackend,
    events: Events,
    hooks: Hooks,
    cancel: Arc<AtomicBool>,
    state: BusinessState,
    /// An image is asked for, whatever the interval (`save_now`).
    save_asked: bool,
    responses: VecDeque<Response>,
    control_responses: VecDeque<ControlResponse>,
    /// Told that the run is alive during a periodic image.
    pub(crate) manager: ServiceManager,
    /// Scripted store answers of the runtime tests (`ScriptedReply`).
    #[cfg(test)]
    pub(crate) script: Option<StoreScript>,
    /// Every operation the store executed or refused without executing, in order.
    #[cfg(test)]
    pub(crate) executions: Vec<(OperationId, bool)>,
}

/// The script of a direct store in the runtime tests.
#[cfg(test)]
pub(crate) type StoreScript = Box<dyn FnMut(&Recipe) -> ScriptedReply>;

/// What a scripted direct store does with one `Persist` (runtime tests).
#[cfg(test)]
pub(crate) enum ScriptedReply {
    /// Executes the command and answers with its outcome.
    Execute,
    /// Executes the command and answers `PendingOrUnknown`: the answer of
    /// a committed command is lost; a resolution reads it back.
    LoseAnswer,
    /// Answers with this outcome without executing the command.
    Answer(StoreReply),
}

#[cfg(test)]
thread_local! {
    /// The fixed session clock a direct store of this thread boots with.
    pub(crate) static TEST_CLOCK_READING: std::cell::Cell<Option<SessionClockReading>> =
        const { std::cell::Cell::new(None) };
    /// The fixed clock the last direct store of this thread booted with,
    /// for a test that moves it.
    pub(crate) static TEST_CLOCK: std::cell::RefCell<
        Option<Arc<crate::session_time::testing::FakeClock>>,
    > = const { std::cell::RefCell::new(None) };
}

impl DirectWriter {
    /// Installs the access policy its store's retained replay serves under,
    /// before the first command.
    pub(crate) fn set_access(&mut self, access: mqttiumd_contract::access::SharedAccess) {
        self.store.set_access_policy(access);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open(
        opening: &Progress,
        path: PathBuf,
        events: Events,
        hooks: Hooks,
        cancel: Arc<AtomicBool>,
        policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
        require_existing: bool,
        storage_mode: StorageMode,
        limits: RunLimits,
        clock_start: ClockStart,
    ) -> Result<(Self, Boot), Failure> {
        if !hooks.supports_store(storage_mode) {
            return Err(Failure::plain("volatile_test_hooks_unsupported"));
        }
        let clock: Arc<dyn SessionClock> =
            Arc::new(SystemClock::new().map_err(|error| Failure::plain(error.code()))?);
        #[cfg(test)]
        let (clock, system_clock) = match TEST_CLOCK_READING.with(std::cell::Cell::get) {
            Some(reading) => {
                let fake = Arc::new(crate::session_time::testing::FakeClock::new(reading));
                TEST_CLOCK.with(|slot| *slot.borrow_mut() = Some(fake.clone()));
                (fake as Arc<dyn SessionClock>, false)
            }
            None => (clock, true),
        };
        #[cfg(not(test))]
        let system_clock = true;
        let (store, boot) = bootstrap_bound(
            opening,
            &path,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            limits,
            ClockWait {
                given: clock_start,
                events: Some(&events),
            },
        )?;
        Ok((
            Self {
                store,
                events,
                hooks,
                cancel,
                state: BusinessState::default(),
                save_asked: false,
                responses: VecDeque::new(),
                control_responses: VecDeque::new(),
                manager: ServiceManager::default(),
                #[cfg(test)]
                script: None,
                #[cfg(test)]
                executions: Vec::new(),
            },
            boot,
        ))
    }

    /// Applies the command of `operation` on this thread. `operation` is
    /// the identity the caller already read from the command, kept for the
    /// record of an undecided answer once the store took the command.
    #[inline]
    pub(crate) fn apply_persist_inline(
        &mut self,
        command: mqttiumd_contract::command::Command,
        operation: OperationId,
        out_targets: &mut Vec<SessionId>,
    ) -> StoreReply {
        use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
        #[cfg(test)]
        let lose_answer = {
            let recipe = command.recipe.get();
            match self.script.as_mut().map(|script| script(recipe)) {
                Some(ScriptedReply::Answer(reply)) => {
                    self.executions.push((operation, false));
                    if matches!(reply, StoreReply::Outcome(StoreOutcome::PendingOrUnknown)) {
                        record_undecided(
                            &self.events,
                            &self.cancel,
                            operation,
                            Some(CommandKind::of(recipe)),
                            WITHHELD,
                            false,
                        );
                    }
                    return reply;
                }
                Some(ScriptedReply::LoseAnswer) => {
                    self.executions.push((operation, true));
                    true
                }
                Some(ScriptedReply::Execute) | None => {
                    self.executions.push((operation, true));
                    false
                }
            }
        };
        let command_kind = CommandKind::of(command.recipe.get());
        let adds = Adds::of(command.recipe.get());
        let is_will = command.recipe.get().is_will();
        let needs_result_record = is_will
            || matches!(command.recipe.get(), Recipe::SessionLifecycle(_))
            || self.events.records("store_result");
        let pushes_targets = has_targets(command.recipe.get());
        let recipe_for_post = if is_will || needs_result_record || pushes_targets {
            Some(command.recipe.clone())
        } else {
            None
        };
        #[cfg(feature = "test-hooks")]
        self.hooks
            .before_volatile_apply(&command, &self.events, &self.cancel);
        let applied = self.store.apply_owned(command);
        self.state
            .refusals
            .count(|| adds, &applied, &self.store, &self.events, &self.cancel);
        if let Some(cause) = applied.unknown_cause() {
            record_undecided(
                &self.events,
                &self.cancel,
                operation,
                Some(command_kind),
                UndecidedCause::Store(cause),
                false,
            );
        }
        if let Some(frozen) = recipe_for_post {
            let recipe = frozen.get();
            if is_will {
                record_applied(recipe, &applied, &self.events, &self.cancel);
            }
            if needs_result_record {
                record_result(recipe, &applied, &self.events, &self.cancel);
            }
            if pushes_targets
                && matches!(
                    applied.reply(),
                    StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::PublicationAdmitted { .. }
                            | CommitFacts::RetainedQos0Stored { .. }
                            | CommitFacts::SubscriptionsChanged { .. }
                    ))
                )
            {
                push_targets_of(recipe, out_targets);
            }
        }
        #[cfg(test)]
        if lose_answer {
            if applied.unknown_cause().is_none() {
                record_undecided(
                    &self.events,
                    &self.cancel,
                    operation,
                    Some(command_kind),
                    WITHHELD,
                    false,
                );
            }
            return StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
        }
        applied.reply()
    }

    pub(crate) fn exec_request(&mut self, request: Request) {
        let reply = business_response(
            &mut self.store,
            request,
            &self.events,
            &self.hooks,
            &self.cancel,
            &mut self.state,
        );
        self.responses.push_back(reply);
    }

    pub(crate) fn exec_control(&mut self, request: ControlRequest) {
        let reply = control_response(
            &mut self.store,
            request,
            &self.events,
            &self.hooks,
            &self.cancel,
            &mut self.state,
        );
        self.control_responses.push_back(reply);
    }

    pub(crate) fn try_recv_control(&mut self) -> Result<ControlResponse, TryRecvError> {
        self.control_responses
            .pop_front()
            .ok_or(TryRecvError::Empty)
    }

    /// Places an answer in the control lane, as the store does. Tests.
    #[cfg(test)]
    pub(crate) fn push_control_response_for_test(&mut self, response: ControlResponse) {
        self.control_responses.push_back(response);
    }

    /// Takes the periodic snapshot owed at `now`, the clock reading of the
    /// coordinator's pass: the instant `StoreBackend::snapshot_due` names,
    /// for which the coordinator's wait ends.
    pub(crate) fn maybe_periodic_snapshot(&mut self, now: Instant) {
        let asked = std::mem::take(&mut self.save_asked);
        // The coordinator's own thread writes it, for as long as the store
        // is large: each step says that the broker is alive.
        self.store
            .periodic_image(&self.events, &self.cancel, asked, now, || {
                self.manager.working(Arc::clone(&self.cancel))
            });
    }

    /// What the store owes at `now` without a command: the periodic snapshot,
    /// and the look at the limits that refuse messages.
    pub(crate) fn on_timer(&mut self, now: Instant) {
        self.maybe_periodic_snapshot(now);
        self.state
            .refusals
            .look(&self.store, &self.events, &self.cancel, now);
    }

    /// The first instant at which `on_timer` has something to do.
    pub(crate) fn timer_due(&self) -> Option<Instant> {
        let looks = self.state.refusals.due();
        self.store.snapshot_due().into_iter().chain(looks).min()
    }

    /// As if the store had refused a message now (tests).
    #[cfg(test)]
    pub(crate) fn refuse_a_message(&mut self) {
        let adds = Adds::Message { retained: false };
        self.state.refusals.refused(
            adds,
            None,
            &self.store,
            &self.events,
            &self.cancel,
            crate::mono::now(),
        );
    }

    /// An administration command given to the store outside of the runtime.
    #[cfg(test)]
    pub(crate) fn admin_for_test(
        &mut self,
        command: AdminCommand,
    ) -> Result<AdminDone, mqttiumd_store_api::AdminRefused> {
        self.store.admin(command)
    }

    /// The end of the store, its last image counted in `ending`.
    pub(crate) fn finish(mut self, ending: &Progress) -> Result<(), Failure> {
        self.store.last_image(&self.events, ending)
    }

    /// The messages the store holds.
    pub(crate) fn stored(&self) -> StoredMessages {
        self.store.held().map(Into::into).unwrap_or_default()
    }

    /// Whether the medium of the durable store takes no write (tests).
    #[cfg(test)]
    pub(crate) fn refuse_writes(&mut self, refused: bool) {
        self.store.refuse_writes(refused);
    }

    /// The whole in-memory store, for differential runtime tests.
    #[cfg(test)]
    pub(crate) fn store_debug(&self) -> String {
        match &self.store {
            StoreBackend::Volatile { handle, dirty, .. } => format!("{:?} dirty={dirty}", **handle),
            _ => String::from("not volatile"),
        }
    }
}

/// Abstracts the exclusive store worker between the threaded writer (SQLite
/// durable, `.mlog` log-first, and test-hook runs) and the zero-hop in-thread
/// `DirectWriter` used for `--storage-mode volatile`.
pub(crate) enum StoreHandle<'a> {
    Threaded(&'a mut Writer),
    Direct(&'a mut DirectWriter),
}

#[expect(
    clippy::result_large_err,
    reason = "the refused request is handed back by value"
)]
impl StoreHandle<'_> {
    #[cfg(test)]
    pub(crate) fn threaded_mut(&mut self) -> &mut Writer {
        match self {
            Self::Threaded(writer) => writer,
            Self::Direct(_) => panic!("expected threaded writer"),
        }
    }

    #[cfg(test)]
    pub(crate) fn direct_mut(&mut self) -> &mut DirectWriter {
        match self {
            Self::Direct(direct) => direct,
            Self::Threaded(_) => panic!("expected direct writer"),
        }
    }

    #[inline]
    pub(crate) fn is_direct(&self) -> bool {
        matches!(self, Self::Direct(_))
    }

    #[inline]
    pub(crate) fn skip_empty_message_expiry_sweep(&self) -> bool {
        match self {
            Self::Threaded(writer) => !writer.mirror.expiring.load(Ordering::Acquire),
            Self::Direct(direct) => !direct.store.has_expiring_publications(),
        }
    }

    /// The messages the store holds, as its writer left them.
    pub(crate) fn stored(&self) -> StoredMessages {
        match self {
            Self::Threaded(writer) => writer.mirror.messages(),
            Self::Direct(direct) => direct.stored(),
        }
    }

    pub(crate) fn try_send(&mut self, request: Request) -> Result<(), TrySendError<Request>> {
        match self {
            Self::Threaded(writer) => {
                let maybe_expiring = matches!(
                    &request,
                    Request::Effect(effect)
                        if matches!(
                            effect.effect(),
                            Effect::Persist { command }
                                if matches!(
                                    command.recipe.get().inner_publication(),
                                    Recipe::ExpiringPublication(_)
                                )
                        )
                );
                let res = writer.sender.try_send(request);
                if res.is_ok() && maybe_expiring {
                    writer.mirror.expiring.store(true, Ordering::Release);
                }
                res
            }
            Self::Direct(direct) => {
                direct.exec_request(request);
                Ok(())
            }
        }
    }

    /// Drains up to `max` ordinary store replies in a single lock acquisition
    /// on the threaded writer lane (or directly from the in-thread queue).
    pub(crate) fn drain_responses(
        &mut self,
        out: &mut Vec<Response>,
        max: usize,
    ) -> Result<(), TryRecvError> {
        if max == 0 {
            return Ok(());
        }
        match self {
            Self::Threaded(writer) => {
                let (_, disconnected) = writer.receiver.drain_into(out, max);
                if disconnected {
                    Err(TryRecvError::Disconnected)
                } else {
                    Ok(())
                }
            }
            Self::Direct(direct) => {
                let take = direct.responses.len().min(max);
                out.extend(direct.responses.drain(..take));
                Ok(())
            }
        }
    }

    pub(crate) fn lifecycle_resolve_pending(&self) -> usize {
        match self {
            Self::Threaded(writer) => writer.lifecycle_resolve_pending.load(Ordering::Acquire),
            Self::Direct(_) => 0,
        }
    }

    pub(crate) fn try_send_control(
        &mut self,
        request: ControlRequest,
    ) -> Result<(), TrySendError<ControlRequest>> {
        match self {
            Self::Threaded(writer) => {
                let is_resolve = matches!(
                    &request,
                    ControlRequest::Lifecycle(e, _) if matches!(e.effect(), Effect::ResolveAndFence { .. })
                );
                if is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_add(1, Ordering::AcqRel);
                }
                let res = writer.control_sender.try_send(request);
                if res.is_err() && is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_sub(1, Ordering::AcqRel);
                }
                res
            }
            Self::Direct(direct) => {
                direct.exec_control(request);
                Ok(())
            }
        }
    }

    pub(crate) fn try_send_control_quiet(
        &mut self,
        request: ControlRequest,
    ) -> Result<(), TrySendError<ControlRequest>> {
        match self {
            Self::Threaded(writer) => {
                let is_resolve = matches!(
                    &request,
                    ControlRequest::Lifecycle(e, _) if matches!(e.effect(), Effect::ResolveAndFence { .. })
                );
                if is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_add(1, Ordering::AcqRel);
                }
                let res = writer.control_sender.try_send_quiet(request);
                if res.is_err() && is_resolve {
                    writer
                        .lifecycle_resolve_pending
                        .fetch_sub(1, Ordering::AcqRel);
                }
                res
            }
            Self::Direct(direct) => {
                direct.exec_control(request);
                Ok(())
            }
        }
    }

    pub(crate) fn wake_control(&self) {
        if let Self::Threaded(writer) = self {
            writer.control_sender.wake();
        }
    }

    /// Whether a store answer may be waiting that no wake-up announces: the
    /// direct store answers into local queues, without a signal. A
    /// threaded writer is reported as pending: its lanes are drained under
    /// a budget, and only another pass sees what a budget left.
    pub(crate) fn results_pending(&self) -> bool {
        match self {
            Self::Threaded(_) => true,
            Self::Direct(direct) => {
                !direct.responses.is_empty() || !direct.control_responses.is_empty()
            }
        }
    }

    /// Whether a reply of the store is readable now in the writer's lanes
    /// (tests).
    #[cfg(test)]
    pub(crate) fn replies_queued(&self) -> bool {
        match self {
            Self::Threaded(writer) => {
                writer.receiver.has_items() || writer.control_receiver.has_items()
            }
            Self::Direct(direct) => {
                !direct.responses.is_empty() || !direct.control_responses.is_empty()
            }
        }
    }

    pub(crate) fn try_recv_control(&mut self) -> Result<ControlResponse, TryRecvError> {
        match self {
            Self::Threaded(writer) => writer.control_receiver.try_recv(),
            Self::Direct(direct) => direct.try_recv_control(),
        }
    }

    #[inline]
    pub(crate) fn apply_persist_direct(
        &mut self,
        command: mqttiumd_contract::command::Command,
        operation: OperationId,
        out_targets: &mut Vec<SessionId>,
    ) -> StoreReply {
        match self {
            Self::Threaded(_) => unreachable!("apply_persist_direct requires Direct writer"),
            Self::Direct(direct) => direct.apply_persist_inline(command, operation, out_targets),
        }
    }

    #[inline]
    pub(crate) fn on_timer(&mut self, now: Instant) {
        if let Self::Direct(direct) = self {
            direct.on_timer(now);
        }
    }

    /// SIGUSR1: the store writes an image of what it has not written yet, at
    /// the end of this pass or on the writer's own thread.
    pub(crate) fn save_now(&mut self) {
        match self {
            Self::Threaded(writer) => writer.save.raise(),
            Self::Direct(direct) => direct.save_asked = true,
        }
    }

    /// When the coordinator owes a direct store its snapshot or its look at
    /// the limits that refuse (`DirectWriter::timer_due`): a threaded writer
    /// owns its own.
    #[inline]
    pub(crate) fn timer_due(&self) -> Option<Instant> {
        match self {
            Self::Direct(direct) => direct.timer_due(),
            Self::Threaded(_) => None,
        }
    }

    /// When a direct store looks at the limits that refuse (tests).
    #[cfg(test)]
    pub(crate) fn refusals_due(&self) -> Option<Instant> {
        match self {
            Self::Direct(direct) => direct.state.refusals.due(),
            Self::Threaded(_) => None,
        }
    }

    /// `StoreBackend::snapshot_state` of a direct store (tests).
    #[cfg(test)]
    pub(crate) fn snapshot_state(&self) -> Option<(Instant, Duration, bool)> {
        match self {
            Self::Direct(direct) => direct.store.snapshot_state(),
            Self::Threaded(_) => None,
        }
    }

    pub(crate) fn exec_recovery(
        &mut self,
        cursor: Option<RecoveryCursor>,
    ) -> Result<Option<Response>, Failure> {
        match self {
            Self::Threaded(writer) => {
                writer
                    .sender
                    .send(Request::Recovery(cursor))
                    .map_err(|_| Failure::plain("writer_closed"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_request(Request::Recovery(cursor));
                Ok(direct.responses.pop_front())
            }
        }
    }

    /// Asks the store for the per-session counts of the queue bound.
    pub(crate) fn exec_queued_counts(&mut self) -> Result<Option<Response>, Failure> {
        #[cfg(test)]
        QUEUED_COUNTS_REQUESTS.with(|n| n.set(n.get() + 1));
        match self {
            Self::Threaded(writer) => {
                writer
                    .sender
                    .send(Request::QueuedCounts)
                    .map_err(|_| Failure::plain("writer_closed"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_request(Request::QueuedCounts);
                Ok(direct.responses.pop_front())
            }
        }
    }

    pub(crate) fn exec_closed_collection(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<Option<ControlResponse>, Failure> {
        match self {
            Self::Threaded(writer) => {
                writer
                    .control_sender
                    .send(ControlRequest::Closed(collection))
                    .map_err(|_| Failure::plain("writer_control_disconnected"))?;
                Ok(None)
            }
            Self::Direct(direct) => {
                direct.exec_control(ControlRequest::Closed(collection));
                Ok(direct.control_responses.pop_front())
            }
        }
    }
}
#[derive(Default)]
struct BusinessState {
    refusals: Refusals,
    #[cfg(feature = "test-hooks")]
    held_will_admission: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_will_end: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_session_open: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_session_close: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_session_detach: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_session_expire: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_admission: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_claim: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_finish: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    held_pubrel_ready: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    captured: Option<mqttiumd_contract::command::Command>,
}
fn business_response(
    store: &mut StoreBackend,
    request: Request,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> Response {
    let _ = (hooks, cancel, &state);
    match request {
        Request::Stop => Response::Stopped,
        Request::Recovery(cursor) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::Recovery);
            Response::Recovery(store.recover(cursor, 64))
        }
        Request::QueuedCounts => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::QueuedCounts);
            Response::QueuedCounts(store.queued_counts())
        }
        Request::Session { request, client } => Response::Session {
            request,
            result: session(store, client),
        },
        Request::Effect(effect) => {
            let (effect, work) = effect.into_parts();
            effect_response(store, effect, work, events, hooks, cancel, state)
        }
        Request::PolicyReconcile(reconcile) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::PolicyReconcile);
            swap_access(store, &reconcile.policy);
            let purges = !matches!(
                &reconcile.scope,
                PurgeScope::Principals(principals) if principals.is_empty()
            );
            // The fence goes up before the page runs: a page deferred or
            // failed leaves it up until the last page is answered.
            #[cfg(test)]
            let purges_fenced = purges
                && !(reconcile.defer
                    && WRITER_MUTANT.with(std::cell::Cell::get)
                        == Some(WriterMutant::NoFenceOnDeferral));
            #[cfg(not(test))]
            let purges_fenced = purges;
            if purges_fenced {
                store.begin_policy_purge();
            }
            #[cfg(test)]
            if reconcile.defer {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| {
                    trace_page_run(store, &reconcile, Err(ReadError::Unavailable).as_ref())
                });
                return Response::PolicyReconcileDone {
                    generation: reconcile.generation,
                    closed_sessions: 0,
                    result: Err(ReadError::Unavailable),
                };
            }
            #[cfg(test)]
            let page_rows = reconcile.page_rows.unwrap_or(POLICY_PURGE_PAGE_ROWS);
            #[cfg(not(test))]
            let page_rows = POLICY_PURGE_PAGE_ROWS;
            let result = if purges {
                store.purge_unreadable(
                    reconcile.policy.as_ref(),
                    &reconcile.scope,
                    reconcile.after,
                    page_rows,
                )
            } else {
                Ok(PolicyPurgePage::default())
            };
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_page_run(store, &reconcile, result.as_ref()));
            Response::PolicyReconcileDone {
                generation: reconcile.generation,
                closed_sessions: 0,
                result,
            }
        }
    }
}

/// The targets of a publication, one by one: none for another command, nor for
/// one to more receivers (`Recipe::wide`).
fn publication_targets(recipe: &Recipe) -> &[Target] {
    match recipe.inner_publication() {
        Recipe::WillPublication(a) => a.targets.as_slice(),
        recipe => match (recipe.admission(), recipe.retained_qos0()) {
            (Some(a), _) => a.targets.as_slice(),
            (None, Some(a)) => a.targets.as_slice(),
            (None, None) => &[],
        },
    }
}

/// Whether [`push_targets_of`] can push a session for `recipe`: one that names
/// no target, or claims for all of them, needs no clone of its recipe after the
/// store took it.
fn has_targets(recipe: &Recipe) -> bool {
    recipe.wide().is_some()
        || recipe.claims().len() < publication_targets(recipe).len()
        || recipe.replay_subscriptions().is_some()
}

/// The sessions a committed command may have given work to.
#[inline]
fn push_targets_of(recipe: &Recipe, out: &mut Vec<SessionId>) {
    if let Some(wide) = recipe.wide() {
        out.extend(wide.message().targets.iter().map(|target| target.session));
        return;
    }
    if let Some(a) = recipe.replay_subscriptions() {
        out.push(a.update.session);
        return;
    }
    // The claims are in the order of the targets.
    let mut claims = recipe.claims().iter().peekable();
    for (index, target) in publication_targets(recipe).iter().enumerate() {
        let claimed = |claim: &&InlineClaim| usize::from(claim.target_index) == index;
        if claims.next_if(claimed).is_none() {
            out.push(target.session);
        }
    }
}

fn targets_of(recipe: &Recipe) -> Vec<SessionId> {
    let mut out = Vec::new();
    push_targets_of(recipe, &mut out);
    out
}

/// The records of one applied command. They are written after its commit
/// returned, for a command applied alone and for a member of a group.
fn record_applied(
    recipe: &Recipe,
    applied: &mqttiumd_store_api::Applied,
    events: &Events,
    cancel: &AtomicBool,
) {
    let id = recipe.operation();
    let kind = recipe_kind(recipe);
    if kind == "WillAdmission"
        && applied.committed_now()
        && matches!(
            applied.reply(),
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(
                mqttiumd_contract::outcome::CommitFacts::WillPublished { .. }
            ))
        )
        && let Some(ns) = crate::events::monotonic_ns()
        && events
            .emit_with("will_commit_observed", || {
                json!({"operation":operation(id),
            "details":{"monotonic_ns":ns.to_string(),"authority":"sqlite_commit_return"}})
            })
            .is_err()
    {
        cancel.store(true, Ordering::Relaxed);
    }
}

/// The lifecycle records and the result record of one applied command.
fn record_result(
    recipe: &Recipe,
    applied: &mqttiumd_store_api::Applied,
    events: &Events,
    cancel: &AtomicBool,
) {
    let id = recipe.operation();
    let kind = recipe_kind(recipe);
    if applied.committed_now() {
        use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
        // Each record is built only when its kind is written.
        let written = match (recipe.inner_publication(), applied.reply()) {
            (
                Recipe::SessionLifecycle(change),
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(_))),
            ) => match &change.action {
                SessionAction::OpenWillAt {
                    will: Some(spec), ..
                } => events.emit_with("will_installed", || {
                    json!({
                        "operation": operation(id),
                        "will": operation(id),
                        "details": {
                            "topic_bytes": spec.topic.len(),
                            "payload_bytes": spec.payload.len(),
                            "authority": "durable_open_commit",
                        },
                    })
                }),
                SessionAction::EndWill { guard, publish, .. } => {
                    events.emit_with("will_decided", || {
                        json!({
                            "operation": operation(id),
                            "will": guard.opened_by.map(operation),
                            "details": {
                                "publish": publish,
                                "session": guard.session.get().to_string(),
                                "authority": "durable_end_commit",
                            },
                        })
                    })
                }
                _ => Ok(()),
            },
            (
                recipe @ (Recipe::WillPublication(_) | Recipe::WideWill(_)),
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {
                    will,
                    publication,
                })),
            ) => {
                let (targets, retained) = match recipe {
                    Recipe::WillPublication(value) => {
                        (value.targets.len(), value.live_retain.is_some())
                    }
                    Recipe::WideWill(value) => (value.message.targets.len(), value.retain),
                    _ => (0, false),
                };
                events.emit_with("will_admitted", || {
                    json!({
                        "operation": operation(id),
                        "will": operation(will),
                        "details": {
                            "publication": format!("{}/{}/{}/{}",publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                            "targets": targets,
                            "retained": retained,
                            "authority": "durable_admission_commit",
                        },
                    })
                })
            }
            _ => Ok(()),
        };
        if written.is_err() {
            cancel.store(true, Ordering::Relaxed);
        }
    }
    if events
        .emit_with("store_result", || {
            json!({
                "operation": operation(id),
                "command_kind": kind,
                "details": {
                    "committed_now": applied.committed_now(),
                    "wrote": applied.wrote(),
                    "outcome": outcome_name(applied.reply()),
                },
            })
        })
        .is_err()
    {
        cancel.store(true, Ordering::Relaxed);
    }
}

/// The cause a test hook gives when it withholds the store's answer and
/// answers `PendingOrUnknown` in its place.
#[cfg(any(test, feature = "test-hooks"))]
const WITHHELD: UndecidedCause = UndecidedCause::Withheld;

/// The ops-level record of an undecided answer: its operation, the kind of
/// its command when it is still at hand (`Resolve` for a resolution), why
/// it is undecided and whether that attempt may have committed. The
/// answers of one cause and one kind are bounded together
/// (`Events::emit_undecided`).
#[cold]
#[inline(never)]
fn record_undecided(
    events: &Events,
    cancel: &AtomicBool,
    id: OperationId,
    kind: Option<CommandKind>,
    cause: UndecidedCause,
    group: bool,
) {
    let fields = |suppressed: u64| {
        json!({
            "operation": operation(id),
            "command_kind": kind.map(CommandKind::name),
            "details": {
                "cause": cause.code(),
                "attempt_may_have_committed": cause.attempt_may_have_committed(),
                "group": group,
                "suppressed": suppressed.to_string(),
            },
        })
    };
    if events
        .emit_undecided(cause, kind, crate::mono::now(), fields)
        .is_err()
    {
        cancel.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
thread_local! {
    /// What a test does in `commit_pass` of its thread at the last
    /// point before the group's store call, given the group's members.
    pub(crate) static BEFORE_GROUP_COMMIT: std::cell::RefCell<Option<GroupCommitSeam>> =
        const { std::cell::RefCell::new(None) };
    /// How long a commit of the writer of its thread takes, for the pages that
    /// follow it, instead of the time it took.
    pub(crate) static COMMIT_TAKES: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
    /// A command that the medium of this thread's durable store never takes:
    /// no commit that holds it succeeds.
    pub(crate) static UNWRITABLE: std::cell::Cell<Option<OperationId>> =
        const { std::cell::Cell::new(None) };
    /// A defect a test plants in the writer of its thread.
    pub(crate) static WRITER_MUTANT: std::cell::Cell<Option<WriterMutant>> =
        const { std::cell::Cell::new(None) };
}

/// What a test does before a group commit (`BEFORE_GROUP_COMMIT`).
#[cfg(test)]
pub(crate) type GroupCommitSeam = Box<dyn FnMut(&[Member])>;

/// Defects a test plants in its thread's writer (`WRITER_MUTANT`).
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WriterMutant {
    /// Publishes an answer for the group's first member before the commit.
    AnswerBeforeCommit,
    /// Runs a page of a policy reconcile the store defers without raising
    /// the claim fence first.
    NoFenceOnDeferral,
}

/// Runs the planted defect, then the seam of `BEFORE_GROUP_COMMIT`, if a
/// test set them: the seam comes after every chance the defect had to
/// publish.
#[cfg(test)]
fn before_group_commit(members: &[Member], lanes: &mut [OwnerLane]) {
    if WRITER_MUTANT.with(std::cell::Cell::get) == Some(WriterMutant::AnswerBeforeCommit)
        && let Some(member) = members.first()
    {
        let lane = &lanes[member.owner_idx];
        let early = Response::Store {
            effect: member.effect,
            operation: member.command.recipe.get().operation(),
            reply: StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown),
            targets: Vec::new(),
        };
        #[cfg(feature = "model-trace")]
        let traced = trace_release(member.owner_idx, &early);
        if lane.rtx.try_send(early).is_ok() {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| traced);
            lane.wake.wake();
        }
    }
    BEFORE_GROUP_COMMIT.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(members);
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn before_group_commit(_members: &[Member], _lanes: &mut [OwnerLane]) {}

/// The writer's record of its taking of the coordinator's `Stop`: it
/// receives `writer-stop` and sends `writer-stopped` (queued for the
/// coordinator in the same step).
fn trace_stop_taken() -> crate::model_trace::Record {
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        "WriterConsumeStop",
        serde_json::json!({}),
    )
    .recv(crate::model_trace::Cause::Named("writer-stop".into()))
    .send(crate::model_trace::Cause::Named("writer-stopped".into()))
}

/// What a writer pass did, in the order it did it, for a test's seam
/// (`WRITER_STEPS`).
#[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
pub(crate) enum WriterStep<'a> {
    /// The store call of a group returned success: its commit is done.
    Committed(&'a [Member]),
    /// The coordinator's `Stop` was taken: `Stopped` is queued.
    StopTaken,
}

#[cfg(test)]
thread_local! {
    /// What a test does at each step of `WriterStep` of its thread's
    /// writer, all in one sequence.
    pub(crate) static WRITER_STEPS: std::cell::RefCell<Option<WriterStepSeam>> =
        const { std::cell::RefCell::new(None) };
    /// A defect a test plants in its thread's writer: a pass that forms a
    /// group and takes the coordinator's `Stop` handles `Stop` first.
    pub(crate) static STOP_BEFORE_COMMIT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A test's writer on this thread forms no group: every command is
    /// persisted alone, as with a hooks directory.
    pub(crate) static GROUP_OF_ONE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// What a test does each time a pass hands one control answer to its
    /// owner: the owner reads its answers while the pass goes on.
    pub(crate) static CONTROL_ANSWERED: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// A request the coordinator's start-up waits for the answer of, within its
/// start-up bound (`BEFORE_STARTUP_ANSWER`).
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StartupAnswer {
    /// A page of the recovery.
    Recovery,
    /// The queued messages of each session.
    QueuedCounts,
    /// A page of the access policy's reconciliation.
    PolicyReconcile,
    /// The collection of the receipts of closed epochs.
    ClosedCollection,
    /// A collection of the run's own receipts: the first registers their
    /// empty prefix at start-up.
    ReceiptRegistration,
}

/// What a test does before a start-up answer (`BEFORE_STARTUP_ANSWER`).
#[cfg(test)]
pub(crate) type StartupAnswerSeam = Box<dyn FnMut(StartupAnswer)>;

#[cfg(test)]
thread_local! {
    /// What a test does on its thread's writer right before the writer
    /// answers a `StartupAnswer` request: it may hold the answer.
    pub(crate) static BEFORE_STARTUP_ANSWER: std::cell::RefCell<Option<StartupAnswerSeam>> =
        const { std::cell::RefCell::new(None) };
}

/// The writer is about to answer `answer` (`BEFORE_STARTUP_ANSWER`).
#[cfg(test)]
fn before_startup_answer(answer: StartupAnswer) {
    BEFORE_STARTUP_ANSWER.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(answer);
        }
    });
}

/// A control answer was handed to its owner (`CONTROL_ANSWERED`).
#[cfg(test)]
fn control_answered() {
    CONTROL_ANSWERED.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam();
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn control_answered() {}

/// Whether a test asked this thread's writer for groups of one command.
#[inline(always)]
fn group_of_one_for_test() -> bool {
    #[cfg(test)]
    return GROUP_OF_ONE.with(std::cell::Cell::get);
    #[cfg(not(test))]
    false
}

/// What a test does at each writer step (`WRITER_STEPS`).
#[cfg(test)]
pub(crate) type WriterStepSeam = Box<dyn FnMut(WriterStep<'_>)>;

#[cfg(test)]
fn writer_step(step: WriterStep<'_>) {
    WRITER_STEPS.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam(step);
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn writer_step(_step: WriterStep<'_>) {}

/// A fault a test plants in the lifecycle group of its thread's writer.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum LifecycleFault {
    /// The group commits the open and its answer is lost before it is
    /// published: the owner reads `PendingOrUnknown`.
    LoseAnswer,
    /// The open is taken out of the group and not executed: the owner
    /// reads `PendingOrUnknown`.
    Withhold,
}

#[cfg(test)]
thread_local! {
    /// The fault of the next lifecycle group of more than one open of this
    /// thread's writer that holds the open of this client id.
    pub(crate) static LIFECYCLE_FAULT: std::cell::RefCell<Option<(LifecycleFault, Vec<u8>)>> =
        const { std::cell::RefCell::new(None) };
}

/// The client ids whose next session open a test has the store answer
/// `PendingOrUnknown` after executing it, whichever writer, thread or
/// path serves it: the answer is lost, a resolution reads it back.
#[cfg(test)]
pub(crate) static LOST_OPEN_ANSWERS: std::sync::Mutex<Vec<Vec<u8>>> =
    std::sync::Mutex::new(Vec::new());

/// Whether the answer of `recipe` is one a test has lost
/// (`LOST_OPEN_ANSWERS`), the mark taken.
#[cfg(test)]
fn lost_open_answer(recipe: &Recipe) -> bool {
    let Some(client) = opened_client(recipe) else {
        return false;
    };
    let mut lost = LOST_OPEN_ANSWERS.lock().unwrap_or_else(|e| e.into_inner());
    match lost.iter().position(|marked| marked.as_slice() == client) {
        Some(index) => {
            lost.swap_remove(index);
            true
        }
        None => false,
    }
}

/// The answers of a lifecycle group's members a test has lost
/// (`LOST_OPEN_ANSWERS`): `PendingOrUnknown`.
#[cfg(test)]
fn lost_open_answers(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    out: &mut VecDeque<ControlResponse>,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let Some(first) = out.len().checked_sub(batch.len()) else {
        return;
    };
    for (index, (_, command)) in batch.iter().enumerate() {
        if lost_open_answer(command.recipe.get())
            && let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index)
        {
            *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
        }
    }
}

/// A fault a test plants on the next store command of one kind of its
/// thread's writer (`STORE_FAULT`): its answer is lost after the commit
/// (`LoseAnswer`) or it is not executed (`Withhold`); either way the owner
/// reads `PendingOrUnknown`, and the next `late` resolutions of its
/// operation are answered `PendingOrUnknown` too, the store's own
/// resolution done.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct StoreFault {
    /// The kind of the command, as `store_fault_label` names it.
    pub(crate) label: String,
    pub(crate) fault: LifecycleFault,
    pub(crate) late: usize,
}

/// What a planted `StoreFault` did: the label of the command it took, its
/// operation, the fault, and each answer of a resolution of it.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct StoreFaultFired {
    pub(crate) label: &'static str,
    pub(crate) operation: OperationId,
    pub(crate) fault: LifecycleFault,
    pub(crate) resolutions: Vec<&'static str>,
    /// For a retained QoS 0 command, its topic and payload length: what
    /// ties the fault to its publication.
    pub(crate) retained0: Option<(Vec<u8>, u64)>,
}

#[cfg(test)]
thread_local! {
    /// The fault of the next store command of a kind of this thread's
    /// writer, in a business group, a lifecycle group or alone.
    pub(crate) static STORE_FAULT: std::cell::RefCell<Option<StoreFault>> =
        const { std::cell::RefCell::new(None) };
    /// The faults of `STORE_FAULT` that fired, with the resolutions of
    /// their operations, and how many resolutions are still to be lost.
    pub(crate) static STORE_FAULT_FIRED: std::cell::RefCell<Vec<(StoreFaultFired, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The kind of a store command as a `StoreFault` names it.
#[cfg(test)]
pub(crate) fn store_fault_label(recipe: &Recipe) -> &'static str {
    match recipe.inner_publication() {
        Recipe::ExpiringPublication(value) => match value.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(_)
            | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(_) => "admission",
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(_)
            | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(_) => "retained0",
        },
        other => store_fault_label_plain(other),
    }
}

/// The topic and payload length of a retained QoS 0 command.
#[cfg(test)]
fn store_fault_retained0(recipe: &Recipe) -> Option<(Vec<u8>, u64)> {
    let value = match recipe.inner_publication() {
        Recipe::RetainedQos0(value) => value,
        Recipe::ExpiringPublication(expiring) => match &expiring.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(value) => value,
            _ => return None,
        },
        _ => return None,
    };
    Some((value.topic.as_slice().to_vec(), value.payload.length.get()))
}

#[cfg(test)]
fn store_fault_label_plain(recipe: &Recipe) -> &'static str {
    match recipe {
        Recipe::AdmitPublication(_) => "admission",
        Recipe::ClaimedPublication(_) | Recipe::MultiClaimedPublication(_) => "admission-claimed",
        Recipe::RetainedPublication(_) => "retained",
        Recipe::WithClaims(_) => "with-claims",
        Recipe::RetainedQos0(_) => "retained0",
        Recipe::WillPublication(_) => "will",
        Recipe::SessionLifecycle(change) => match change.action {
            SessionAction::Open { .. }
            | SessionAction::OpenAt { .. }
            | SessionAction::OpenWillAt { .. } => "open",
            SessionAction::EndWill { .. } => "will-end",
            SessionAction::Detach { .. } => "detach",
            SessionAction::Expire { .. } => "expire",
            SessionAction::Close { .. } => "close",
        },
        Recipe::ReplaySubscriptions(_) | Recipe::TimedReplaySubscriptions(_) => "subscribe-replay",
        Recipe::ChangeSubscriptions(_) | Recipe::UpdateSubscriptions(_) => "subscriptions",
        Recipe::PreparePubrel(_) => "pubrel-ready",
        Recipe::ExpireDelivery(_) => "message-expire",
        Recipe::ReleaseInbound(_) => "release",
        Recipe::ClaimDelivery(_) => "claim",
        Recipe::FinishDelivery(_) => "finish",
        Recipe::ConsumeDelivery(_) => "consume",
        _ => "other",
    }
}

/// The index of the first command of `recipes` the planted `StoreFault`
/// names, the fault taken and recorded as fired.
#[cfg(test)]
fn store_fault_in<'r>(
    recipes: impl Iterator<Item = &'r Recipe>,
) -> Option<(usize, LifecycleFault)> {
    STORE_FAULT.with(|planted| {
        let mut planted = planted.borrow_mut();
        let wanted = planted.as_ref()?.label.clone();
        let (index, recipe) = recipes
            .enumerate()
            .find(|(_, recipe)| store_fault_label(recipe) == wanted)?;
        let fault = planted.take()?;
        STORE_FAULT_FIRED.with(|fired| {
            fired.borrow_mut().push((
                StoreFaultFired {
                    label: store_fault_label(recipe),
                    operation: recipe.operation(),
                    fault: fault.fault,
                    resolutions: Vec::new(),
                    retained0: store_fault_retained0(recipe),
                },
                fault.late,
            ));
        });
        Some((index, fault.fault))
    })
}

/// The answer of a resolution of `operation`: lost while its planted
/// fault has resolutions left to lose, recorded either way.
#[cfg(test)]
fn store_fault_resolution(operation: OperationId, reply: StoreReply) -> StoreReply {
    STORE_FAULT_FIRED.with(|fired| {
        let mut fired = fired.borrow_mut();
        let Some((record, late)) = fired.iter_mut().find(|(r, _)| r.operation == operation) else {
            return reply;
        };
        record.resolutions.push(outcome_name(reply));
        if *late > 0 {
            *late -= 1;
            record.resolutions.push("lost");
            return StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
        }
        reply
    })
}

/// A lifecycle batch's member a planted `StoreFault` withholds, taken out
/// of the batch, or the index of the one whose answer it loses.
#[cfg(test)]
fn store_fault_lifecycle(
    batch: &mut Vec<(EffectId, mqttiumd_contract::command::Command)>,
) -> (Option<Withheld>, Option<usize>) {
    match store_fault_in(batch.iter().map(|(_, command)| command.recipe.get())) {
        Some((index, LifecycleFault::Withhold)) => {
            let (effect, command) = batch.remove(index);
            (Some((index, effect, command)), None)
        }
        Some((index, LifecycleFault::LoseAnswer)) => (None, Some(index)),
        None => (None, None),
    }
}

/// After a lifecycle batch's answers: the answer of the member a planted
/// `StoreFault` loses is `PendingOrUnknown`, and a member it withheld is
/// answered so in its place; both are recorded undecided.
#[cfg(test)]
fn store_fault_answered(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    withheld: Option<Withheld>,
    lost: Option<usize>,
    out: &mut VecDeque<ControlResponse>,
    events: &Events,
    cancel: &AtomicBool,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let first = out.len() - batch.len();
    if let Some((index, effect, command)) = withheld {
        let recipe = command.recipe.get();
        let kind = Some(CommandKind::of(recipe));
        record_undecided(events, cancel, recipe.operation(), kind, WITHHELD, true);
        out.insert(
            first + index,
            ControlResponse::Lifecycle {
                effect,
                operation: recipe.operation(),
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                permit: ReplyPermit::none(),
            },
        );
    }
    if let Some(index) = lost {
        let recipe = batch[index].1.recipe.get();
        let kind = Some(CommandKind::of(recipe));
        record_undecided(events, cancel, recipe.operation(), kind, WITHHELD, true);
        if let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index) {
            *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
        }
    }
}

/// The client id of a session open, if `recipe` is one.
#[cfg(test)]
fn opened_client(recipe: &Recipe) -> Option<&[u8]> {
    match recipe {
        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
            SessionAction::Open { client_id, .. }
            | SessionAction::OpenAt { client_id, .. }
            | SessionAction::OpenWillAt { client_id, .. } => Some(client_id.as_slice()),
            _ => None,
        },
        _ => None,
    }
}

/// The member of a lifecycle group of more than one that a planted fault
/// names, the fault taken.
#[cfg(test)]
fn lifecycle_fault_in(
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    fault: LifecycleFault,
) -> Option<usize> {
    if batch.len() < 2 {
        return None;
    }
    LIFECYCLE_FAULT.with(|planted| {
        let mut planted = planted.borrow_mut();
        let (planted_fault, client) = planted.as_ref()?;
        if *planted_fault != fault {
            return None;
        }
        let index = batch
            .iter()
            .position(|(_, command)| opened_client(command.recipe.get()) == Some(client))?;
        *planted = None;
        Some(index)
    })
}

/// A member a `Withhold` fault takes out of the group before its store
/// call, with where it stood: it is not executed.
#[cfg(test)]
type Withheld = (usize, EffectId, mqttiumd_contract::command::Command);

#[cfg(test)]
fn lifecycle_withheld(
    batch: &mut Vec<(EffectId, mqttiumd_contract::command::Command)>,
) -> Option<Withheld> {
    let index = lifecycle_fault_in(batch, LifecycleFault::Withhold)?;
    let (effect, command) = batch.remove(index);
    Some((index, effect, command))
}

/// Between a lifecycle group's answers and their publication: the answer
/// of the member a `LoseAnswer` fault names is lost, and a withheld member
/// is answered in its place in the group; both read `PendingOrUnknown`
/// and are recorded undecided, as the direct writer's lost answers are.
/// A withheld member's answer is a trace record of its own (`Withheld`),
/// with the receipt the store holds of it: none.
#[cfg(test)]
fn lifecycle_answered(
    store: &StoreBackend,
    batch: &[(EffectId, mqttiumd_contract::command::Command)],
    withheld: Option<Withheld>,
    out: &mut VecDeque<ControlResponse>,
    events: &Events,
    cancel: &AtomicBool,
) {
    use mqttiumd_contract::outcome::StoreOutcome;
    let first = out.len() - batch.len();
    if let Some((index, effect, command)) = withheld {
        let recipe = command.recipe.get();
        record_undecided(
            events,
            cancel,
            recipe.operation(),
            Some(CommandKind::of(recipe)),
            WITHHELD,
            true,
        );
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| {
            let obs = json!({
                "op": crate::model_trace::operation(recipe.operation()),
                "receipt": trace_receipt(store, recipe.operation()),
            });
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Writer,
                "Withheld",
                obs,
            ))
        });
        #[cfg(not(feature = "model-trace"))]
        let _ = store;
        out.insert(
            first + index,
            ControlResponse::Lifecycle {
                effect,
                operation: recipe.operation(),
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                permit: ReplyPermit::none(),
            },
        );
        return;
    }
    let Some(index) = lifecycle_fault_in(batch, LifecycleFault::LoseAnswer) else {
        return;
    };
    let recipe = batch[index].1.recipe.get();
    record_undecided(
        events,
        cancel,
        recipe.operation(),
        Some(CommandKind::of(recipe)),
        WITHHELD,
        true,
    );
    if let Some(ControlResponse::Lifecycle { reply, .. }) = out.get_mut(first + index) {
        *reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
    }
}

/// The session commands of one pass, taken from the coordinator's control
/// lane: they are committed first in the group of the pass.
#[derive(Default)]
struct SessionCommands {
    commands: Vec<(EffectId, mqttiumd_contract::command::Command)>,
    /// Each command's permit, moved into its own answer.
    permits: Vec<(EffectId, ReplyPermit)>,
    /// Whether a client still has a Will, asked by each CONNECT, behind a
    /// command that may install or remove that Will: answered after the
    /// commit. The answer may be newer than the question: a command behind
    /// it may have removed the Will. None can install one, because an open
    /// of the client waits for the answer.
    questions: Vec<ControlRequest>,
}

impl SessionCommands {
    /// Takes `effect`, a session command, and what follows it in its lane
    /// until another kind of request, which stays staged there. Whether the
    /// lane was not seen empty.
    fn take(
        &mut self,
        effect: OwnedEffect,
        permit: ReplyPermit,
        lane: &mut OwnerLane,
        limit: usize,
    ) -> bool {
        let mut left = false;
        let mut next = Some(ControlRequest::Lifecycle(effect, permit));
        while let Some(request) = next {
            match request {
                question @ ControlRequest::WillBarrier { .. } => self.questions.push(question),
                ControlRequest::Lifecycle(effect, permit) if joins_a_group(effect.effect()) => {
                    if let (effect, Effect::Persist { command }) = effect.into_parts() {
                        self.commands.push((effect, command));
                        self.permits.push((effect, permit));
                    }
                }
                other => {
                    lane.staged_control = Some(other);
                    left = true;
                    break;
                }
            }
            if self.commands.len() == limit || self.questions.len() == CONTROL_QUEUE {
                left = true;
                break;
            }
            next = match lane.crx.try_recv() {
                Ok(request) => Some(request),
                Err(ended) => {
                    left = matches!(ended, TryRecvError::Disconnected);
                    None
                }
            };
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| {
            Some(trace_group_taken(self.commands.iter().map(
                |(_, command)| {
                    let recipe = command.recipe.get();
                    (recipe.operation(), trace_is_open(recipe))
                },
            )))
        });
        left
    }
}

/// The owner no longer reads its answers.
struct OwnerGone;

/// Hands its control answers to the owner of lane `idx`, as many as the lane
/// has room for; the others stay in `pending_control`. Whether one left.
#[cfg_attr(not(feature = "model-trace"), allow(unused_variables))]
fn hand_over_control(idx: usize, lane: &mut OwnerLane) -> Result<bool, OwnerGone> {
    let mut left = false;
    while let Some(reply) = lane.pending_control.pop_front() {
        #[cfg(feature = "model-trace")]
        let traced = trace_transfer(idx, &reply);
        match lane.cctx.try_send(reply) {
            Ok(()) => {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| traced);
                left = true;
            }
            Err(TrySendError::Full(reply)) => {
                lane.pending_control.push_front(reply);
                break;
            }
            Err(TrySendError::Disconnected(_)) => return Err(OwnerGone),
        }
    }
    Ok(left)
}

/// One command of a group, the owner lane that submitted it, and the effect
/// carrying it.
pub(crate) struct Member {
    owner_idx: usize,
    effect: EffectId,
    command: mqttiumd_contract::command::Command,
}

#[cfg(all(test, feature = "test-hooks"))]
impl Member {
    /// The index of the owner lane that submitted it: 0 for the
    /// coordinator, `1 + i` for delivery shard `i`.
    pub(crate) fn owner_lane(&self) -> usize {
        self.owner_idx
    }
}

#[cfg(test)]
impl Member {
    /// Its command's operation.
    pub(crate) fn operation(&self) -> OperationId {
        self.command.recipe.get().operation()
    }

    /// Its command.
    pub(crate) fn command(&self) -> &mqttiumd_contract::command::Command {
        &self.command
    }
}

/// Applies `commands` in one commit (record 0045), and whether it did: the
/// caller bounds a group, and an oversized one is applied one by one.
fn apply_together(
    store: &mut StoreBackend,
    commands: &[&mqttiumd_contract::command::Command],
) -> (Vec<mqttiumd_store_api::Applied>, bool) {
    if commands.is_empty() {
        return (Vec::new(), true);
    }
    #[cfg(test)]
    let unwritable = UNWRITABLE.with(std::cell::Cell::get).is_some_and(|wanted| {
        commands
            .iter()
            .any(|command| command.recipe.get().operation() == wanted)
    });
    #[cfg(test)]
    if unwritable {
        store.refuse_writes(true);
    }
    let applied = match store.apply_group(commands) {
        Ok(applied) => (applied, true),
        Err(_) => (
            commands
                .iter()
                .map(|command| store.apply(command))
                .collect(),
            false,
        ),
    };
    #[cfg(test)]
    if unwritable {
        store.refuse_writes(false);
    }
    applied
}

/// Commits the session commands of a pass and its ordinary commands together,
/// the session commands first, and queues each answer for its owner. No
/// answer exists before the commit returned.
///
/// A group that is not committed is presented again at once, the session
/// commands alone and then the others: a message that the store cannot write
/// does not hold the end of a session, which gives room back. A command that
/// was committed all the same is recognised by its identity.
fn commit_pass(
    store: &mut StoreBackend,
    refusals: &mut Refusals,
    session: &mut SessionCommands,
    members: &[Member],
    events: &Events,
    cancel: &AtomicBool,
    lanes: &mut [OwnerLane],
) {
    #[cfg(test)]
    let withheld = lifecycle_withheld(&mut session.commands);
    #[cfg(test)]
    let (fault_withheld, fault_lost) = store_fault_lifecycle(&mut session.commands);
    // A test's planted fault: the member it withholds is not executed, the
    // one whose answer it loses is, both answered `PendingOrUnknown`.
    #[cfg(test)]
    let fault = store_fault_in(members.iter().map(|member| member.command.recipe.get()));
    let of_sessions = session.commands.len();
    #[cfg_attr(not(test), allow(unused_mut))]
    let mut commands: Vec<_> = session
        .commands
        .iter()
        .map(|(_, command)| command)
        .chain(members.iter().map(|member| &member.command))
        .collect();
    #[cfg(test)]
    if let Some((index, LifecycleFault::Withhold)) = fault {
        commands.remove(of_sessions + index);
    }
    let count = commands.len();
    if (count > 1 || !members.is_empty())
        && events
            .emit_with("store_group", || json!({"details":{"commands":count}}))
            .is_err()
    {
        cancel.store(true, Ordering::Relaxed);
    }
    if !members.is_empty() {
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_group_formed(members));
        before_group_commit(members, lanes);
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_group_call("StoreCall"));
    }
    let (mut applied, mut together) = apply_together(store, &commands);
    // Whether others shared the commit of a session command, and of an
    // ordinary one.
    let mut shared = (together && count > 1, together && count > 1);
    if of_sessions > 0
        && count > of_sessions
        && applied
            .iter()
            .all(|applied| applied.unknown_cause().is_some())
    {
        let (alone, others) = commands.split_at(of_sessions);
        let (first, first_together) = apply_together(store, alone);
        let (second, second_together) = apply_together(store, others);
        applied = first;
        applied.extend(second);
        together = first_together && second_together;
        shared = (
            first_together && alone.len() > 1,
            second_together && others.len() > 1,
        );
    }
    let ordinary = applied.split_off(of_sessions);
    if !members.is_empty() {
        if together {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_group_returned(store, members, &ordinary));
            writer_step(WriterStep::Committed(members));
        } else {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_group_call("GroupAppliedApart"));
        }
    }

    let out = &mut lanes[0].pending_control;
    let first = out.len();
    for ((effect, command), applied) in session.commands.iter().zip(&applied) {
        let recipe = command.recipe.get();
        out.push_back(ControlResponse::Lifecycle {
            effect: *effect,
            operation: recipe.operation(),
            reply: record_member(store, refusals, recipe, applied, shared.0, events, cancel),
            // `move_permits` moves the command's own permit in.
            permit: ReplyPermit::none(),
        });
    }
    #[cfg(feature = "model-trace")]
    if of_sessions > 0 {
        crate::model_trace::emit(|| {
            Some(trace_lifecycle_commit(
                store,
                session.commands.iter().map(|(_, command)| {
                    let recipe = command.recipe.get();
                    (recipe.operation(), trace_is_open(recipe))
                }),
                together,
            ))
        });
    }
    #[cfg(test)]
    {
        lifecycle_answered(store, &session.commands, withheld, out, events, cancel);
        store_fault_answered(
            &session.commands,
            fault_withheld,
            fault_lost,
            out,
            events,
            cancel,
        );
        lost_open_answers(&session.commands, out);
    }
    move_permits(&mut session.permits, out, first);

    let mut ordinary = ordinary.iter();
    #[cfg(test)]
    let fault = fault.map(|(index, fault)| (members[index].effect, fault));
    for member in members {
        let recipe = member.command.recipe.get();
        #[cfg(test)]
        if let Some((effect, fault)) = fault
            && effect == member.effect
        {
            let operation = recipe.operation();
            let kind = Some(CommandKind::of(recipe));
            if fault == LifecycleFault::LoseAnswer {
                let _ = ordinary.next();
            }
            record_undecided(events, cancel, operation, kind, WITHHELD, shared.1);
            lanes[member.owner_idx].pending.push_back(Response::Store {
                effect: member.effect,
                operation,
                reply: StoreReply::Outcome(
                    mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                ),
                targets: targets_of(recipe),
            });
            continue;
        }
        let Some(applied) = ordinary.next() else {
            break;
        };
        lanes[member.owner_idx].pending.push_back(Response::Store {
            effect: member.effect,
            operation: recipe.operation(),
            reply: record_member(store, refusals, recipe, applied, shared.1, events, cancel),
            targets: targets_of(recipe),
        });
    }
}

/// Records what the store answered to one command of a group, and returns
/// that answer.
fn record_member(
    store: &StoreBackend,
    refusals: &mut Refusals,
    recipe: &Recipe,
    applied: &mqttiumd_store_api::Applied,
    group: bool,
    events: &Events,
    cancel: &AtomicBool,
) -> StoreReply {
    record_applied(recipe, applied, events, cancel);
    record_result(recipe, applied, events, cancel);
    refusals.count(|| Adds::of(recipe), applied, store, events, cancel);
    if let Some(cause) = applied.unknown_cause() {
        record_undecided(
            events,
            cancel,
            recipe.operation(),
            Some(CommandKind::of(recipe)),
            UndecidedCause::Store(cause),
            group,
        );
    }
    applied.reply()
}

/// What the store holds of `operation`, read and nothing written
/// (`DurableStore::established`), for a trace record: `none` (absent, it
/// can still execute), `committed`, `refused`, `fenced`, or what the
/// trace check does not support.
#[cfg(feature = "model-trace")]
fn trace_receipt(store: &StoreBackend, operation: OperationId) -> &'static str {
    use mqttiumd_contract::outcome::{RejectReason, StoreOutcome};
    match store.established(operation) {
        Ok(None) => "none",
        Ok(Some(StoreOutcome::Committed(_))) => "committed",
        Ok(Some(StoreOutcome::RejectedCertain(RejectReason::Fenced))) => "fenced",
        Ok(Some(StoreOutcome::RejectedCertain(_))) => "refused",
        Ok(Some(_)) => "other",
        Err(_) => "unreadable",
    }
}

/// The sessions the store holds, read from its durable state: each its
/// client, its id and the operation that opened it, sorted by client.
#[cfg(feature = "model-trace")]
pub(crate) fn trace_store_bindings(state: &mqttiumd_store_api::DurableState) -> serde_json::Value {
    let mut bindings: Vec<serde_json::Value> = state
        .sessions
        .iter()
        .map(|(id, session)| {
            crate::model_trace::binding(&session.client_id, *id, session.opened_by)
        })
        .collect();
    bindings.sort_by(|a, b| a[0].as_str().cmp(&b[0].as_str()));
    json!(bindings)
}

#[cfg(feature = "model-trace")]
fn trace_store_clients(store: &StoreBackend) -> serde_json::Value {
    match store.snapshot() {
        Ok(state) => trace_store_bindings(&state),
        Err(error) => json!(error.code()),
    }
}

/// The session open the recipe is, if it is one.
#[cfg(feature = "model-trace")]
fn trace_is_open(recipe: &Recipe) -> bool {
    matches!(
        recipe,
        Recipe::SessionLifecycle(lifecycle) if matches!(
            lifecycle.action,
            SessionAction::Open { .. }
                | SessionAction::OpenAt { .. }
                | SessionAction::OpenWillAt { .. }
        )
    )
}

/// The record of a lifecycle commit the store answered, for the trace
/// check of `models/session-open-batch` (ADR 0072 §4): its members in lane
/// order, each one's durable receipt read from the store after the commit,
/// and the sessions the store holds. `GroupCommit` when the members are
/// session opens committed in one transaction; otherwise
/// `GroupCommitOther`, which that check does not support.
#[cfg(feature = "model-trace")]
fn trace_lifecycle_commit(
    store: &StoreBackend,
    members_of: impl Iterator<Item = (OperationId, bool)>,
    atomic: bool,
) -> crate::model_trace::Record {
    let mut opens = atomic;
    let mut members = Vec::new();
    let mut receipts = Vec::new();
    for (operation, open) in members_of {
        opens &= open;
        members.push(crate::model_trace::operation(operation));
        receipts.push(trace_receipt(store, operation));
    }
    let obs = json!({
        "members": members,
        "receipts": receipts,
        "store": trace_store_clients(store),
    });
    let label = if opens {
        "GroupCommit"
    } else {
        "GroupCommitOther"
    };
    crate::model_trace::Record::new(crate::model_trace::Actor::Writer, label, obs)
}

/// What the writer was asked on the coordinator's control lane, before the
/// store call, for a trace record: a lifecycle command (its operation and
/// whether it is a session open), or a resolution with the receipt the
/// store held before it.
#[cfg(feature = "model-trace")]
#[derive(Clone, Copy)]
enum TracedLifecycle {
    Persist(OperationId, bool),
    Resolve(OperationId, &'static str),
}

#[cfg(feature = "model-trace")]
fn trace_lifecycle_request(store: &StoreBackend, effect: &Effect) -> Option<TracedLifecycle> {
    match effect {
        Effect::Persist { command } => {
            let recipe = command.recipe.get();
            Some(TracedLifecycle::Persist(
                recipe.operation(),
                trace_is_open(recipe),
            ))
        }
        Effect::ResolveAndFence { operation } => Some(TracedLifecycle::Resolve(
            *operation,
            trace_receipt(store, *operation),
        )),
        _ => None,
    }
}

/// The record of the lifecycle commands the writer took from the
/// coordinator's control lane for one store call (`GroupTaken`), in lane
/// order, before any test fault takes one out: `GroupTakenOther` unless
/// they are session opens.
#[cfg(feature = "model-trace")]
fn trace_group_taken(
    members_of: impl Iterator<Item = (OperationId, bool)>,
) -> crate::model_trace::Record {
    let mut opens = true;
    let mut members = Vec::new();
    for (operation, open) in members_of {
        opens &= open;
        members.push(crate::model_trace::operation(operation));
    }
    let label = if opens {
        "GroupTaken"
    } else {
        "GroupTakenOther"
    };
    crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        label,
        json!({"members": members}),
    )
}

/// The record of an answer the coordinator's control lane took from the
/// writer, when it is one of a lifecycle command: emitted once the lane
/// accepted it, on its first try or a later one.
#[cfg(feature = "model-trace")]
fn trace_transfer(idx: usize, reply: &ControlResponse) -> Option<crate::model_trace::Record> {
    match reply {
        ControlResponse::Lifecycle {
            operation, reply, ..
        } if idx == 0 => Some(trace_answer(*operation, reply)),
        _ => None,
    }
}

/// The record of an answer of a lifecycle command the writer hands to the
/// owner's lane (`Answer`), as it hands it: a lost answer reads unknown.
#[cfg(feature = "model-trace")]
fn trace_answer(operation: OperationId, reply: &StoreReply) -> crate::model_trace::Record {
    use mqttiumd_contract::outcome::StoreOutcome;
    let reply = match reply {
        StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "refused",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    };
    let obs = json!({"op": crate::model_trace::operation(operation), "reply": reply});
    crate::model_trace::Record::new(crate::model_trace::Actor::Writer, "Answer", obs)
}

/// Tests: the effect a business reply answers, if it answers one.
#[cfg(test)]
fn answer_for_test(response: &Response) -> Option<EffectId> {
    match response {
        Response::Wills { effect, .. }
        | Response::Store { effect, .. }
        | Response::Work { effect, .. } => Some(*effect),
        Response::Recovery(_)
        | Response::QueuedCounts(_)
        | Response::Session { .. }
        | Response::PolicyReconcileDone { .. }
        | Response::Stopped => None,
    }
}

/// Tests: the effect a control reply answers, if it answers one.
#[cfg(test)]
fn control_answer_for_test(reply: &ControlResponse) -> Option<EffectId> {
    match reply {
        ControlResponse::Lifecycle { effect, .. } => Some(*effect),
        _ => None,
    }
}

/// The family of the group commit of the business lanes (MGroupCommit): its
/// sites record only in its own recordings, since every replay's writer
/// takes these paths.
#[cfg(feature = "model-trace")]
const GROUP_COMMIT: &str = "group-commit";

/// A store answer as the group-commit records name it.
#[cfg(feature = "model-trace")]
fn trace_store_reply(reply: &StoreReply) -> &'static str {
    use mqttiumd_contract::outcome::StoreOutcome;
    match reply {
        StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "rejected",
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
        _ => "other",
    }
}

/// The group the writer formed from its owner lanes (`GroupFormed`): each
/// member's owner lane, effect and operation, in member order.
#[cfg(feature = "model-trace")]
fn trace_group_formed(members: &[Member]) -> Option<crate::model_trace::Record> {
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let members: Vec<serde_json::Value> = members
        .iter()
        .map(|member| {
            json!([
                member.owner_idx,
                crate::model_trace::effect(member.effect),
                crate::model_trace::operation(member.command.recipe.get().operation()),
            ])
        })
        .collect();
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        "GroupFormed",
        json!({ "members": members }),
    ))
}

/// The store call of a group (`StoreCall`), or its refusal, after which the
/// members are applied one by one (`GroupAppliedApart`).
#[cfg(feature = "model-trace")]
fn trace_group_call(label: &'static str) -> Option<crate::model_trace::Record> {
    crate::model_trace::recording(GROUP_COMMIT).then(|| {
        crate::model_trace::Record::new(crate::model_trace::Actor::Writer, label, json!({}))
    })
}

/// What `apply_group` returned (`StoreReturned`): each member's answer and
/// whether it wrote, and its operation's receipt read back from the store.
#[cfg(feature = "model-trace")]
fn trace_group_returned(
    store: &StoreBackend,
    members: &[Member],
    applied: &[mqttiumd_store_api::Applied],
) -> Option<crate::model_trace::Record> {
    use mqttiumd_contract::outcome::StoreOutcome;
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let answers: Vec<&str> = applied
        .iter()
        .map(|applied| trace_store_reply(&applied.reply()))
        .collect();
    let wrote: Vec<bool> = applied
        .iter()
        .map(mqttiumd_store_api::Applied::wrote)
        .collect();
    let receipts: Vec<&str> = members
        .iter()
        .map(
            |member| match store.established(member.command.recipe.get().operation()) {
                Ok(Some(StoreOutcome::Committed(_))) => "committed",
                Ok(Some(StoreOutcome::RejectedCertain(_))) => "rejected",
                Ok(None) => "none",
                Ok(Some(_)) => "other",
                Err(_) => "unreadable",
            },
        )
        .collect();
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        "StoreReturned",
        json!({"answers": answers, "wrote": wrote, "receipts": receipts}),
    ))
}

/// The record of a reply the writer hands to owner lane `lane`
/// (`Release`); a reply that is not a store answer is `ReleaseOther`.
#[cfg(feature = "model-trace")]
fn trace_release(lane: usize, response: &Response) -> Option<crate::model_trace::Record> {
    if !crate::model_trace::recording(GROUP_COMMIT) {
        return None;
    }
    let (label, obs) = match response {
        Response::Store {
            effect,
            operation,
            reply,
            ..
        } => (
            "Release",
            json!({
                "lane": lane,
                "effect": crate::model_trace::effect(*effect),
                "op": crate::model_trace::operation(*operation),
                "reply": trace_store_reply(reply),
            }),
        ),
        _ => ("ReleaseOther", json!({ "lane": lane })),
    };
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Writer,
        label,
        obs,
    ))
}

/// The records of the replies waiting for owner lane `lane`, in order:
/// those the lane takes are emitted once it took them. In a recording of
/// a policy reload, the answers to its pages (`Deliver`).
#[cfg(feature = "model-trace")]
fn trace_releases(
    lane: usize,
    pending: &VecDeque<Response>,
) -> Vec<Option<crate::model_trace::Record>> {
    if crate::model_trace::recording(GROUP_COMMIT) {
        return pending
            .iter()
            .map(|response| trace_release(lane, response))
            .collect();
    }
    if !crate::model_trace::recording(crate::runtime::reload::trace::FAMILY) {
        return Vec::new();
    }
    pending
        .iter()
        .map(|response| match response {
            Response::PolicyReconcileDone { generation, .. } => {
                crate::runtime::reload::trace::deliver(*generation)
            }
            _ => None,
        })
        .collect()
}

/// The writer's run of a page of a policy reconcile, with the store's
/// claim fence after it (`Exec`).
#[cfg(feature = "model-trace")]
fn trace_page_run(
    store: &StoreBackend,
    reconcile: &PolicyReconcile,
    result: Result<&PolicyPurgePage, &ReadError>,
) -> Option<crate::model_trace::Record> {
    let purging = match store {
        StoreBackend::Durable(sqlite) => Some(sqlite.policy_purging()),
        _ => None,
    };
    crate::runtime::reload::trace::exec(
        reconcile.generation,
        reconcile.after.is_some(),
        result
            .map(|page| (page.more, page.removed.len()))
            .map_err(drop),
        purging,
    )
}

/// The record of a lifecycle request the writer served alone: a commit of
/// one, or a resolution (`Resolve`) with the receipt before and after it,
/// the outcome replied and the sessions the store holds.
#[cfg(feature = "model-trace")]
fn trace_lifecycle_served(
    store: &StoreBackend,
    traced: Option<TracedLifecycle>,
    response: &Response,
) -> Option<crate::model_trace::Record> {
    use mqttiumd_contract::outcome::{RejectReason, StoreOutcome};
    match traced? {
        TracedLifecycle::Persist(operation, open) => Some(trace_lifecycle_commit(
            store,
            std::iter::once((operation, open)),
            true,
        )),
        TracedLifecycle::Resolve(operation, before) => {
            let outcome = match response {
                Response::Store { reply, .. } => match reply {
                    StoreReply::Outcome(StoreOutcome::Committed(_)) => "committed",
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)) => {
                        "fenced"
                    }
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(_)) => "refused",
                    StoreReply::Outcome(StoreOutcome::PendingOrUnknown) => "unknown",
                    _ => "other",
                },
                _ => "other",
            };
            let obs = json!({
                "op": crate::model_trace::operation(operation),
                "before": before,
                "outcome": outcome,
                "after": trace_receipt(store, operation),
                "store": trace_store_clients(store),
            });
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Writer,
                "Resolve",
                obs,
            ))
        }
    }
}

fn effect_response(
    store: &mut StoreBackend,
    effect: EffectId,
    work: Effect,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> Response {
    let _ = (hooks, cancel, &state);
    match work {
        Effect::Persist { command } => {
            let id = command.recipe.operation();
            #[cfg(feature = "test-hooks")]
            let kind = recipe_kind(command.recipe.get());
            let recipe = command.recipe.get();
            let targets = targets_of(recipe);
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                let point = match kind {
                    "SessionOpen" => "session.open.prepared",
                    "WillAdmission" => "will.admission.prepared",
                    "WillEnd" => "will.end.prepared",
                    "SessionClose" => "session.close.prepared",
                    "SessionDetach" => "session.detach.prepared",
                    "SessionExpire" => "session.expire.prepared",
                    "Admission" => "admission.prepared",
                    "RetainedQoS0" => "retained.prepared",
                    "Release" => "release.prepared",
                    "Subscriptions" => "subscription.prepared",
                    "Claim" => "claim.prepared",
                    "Consume" => "consume.prepared",
                    "MessageExpire" => "message.delivery.expire.prepared",
                    _ => "finish.prepared",
                };
                let hook = Box::new(move |p| {
                    use mqttiumd_store_sqlite::kill_points::KillPoint;
                    let point = match p {
                        KillPoint::CommitPrepared => point,
                        // SQLite invokes its WAL hook inside COMMIT after the WAL commit.
                        KillPoint::CommitLogged if kind == "WillEnd" => "will.end.logged",
                        KillPoint::CommitLogged => return,
                    };
                    if hc.barrier(point, kind, id, &ev, &stop).is_err() {
                        stop.store(true, Ordering::Relaxed);
                    }
                });
                if store.set_kill_hook(Some(hook)).is_err() {
                    cancel.store(true, Ordering::Relaxed);
                }
            }
            #[cfg(feature = "test-hooks")]
            if kind == "Admission"
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| consume_file(&d.join("capture-next-admission")))
            {
                state.captured = Some(command.clone());
                if let Some(a) = command.recipe.get().admission() {
                    let _ = events.emit("receipt_replay_captured",json!({
                        "command_kind": "Admission",
                        "operation": operation(id),
                        "details": {
                            "publication": identity_text(a.publication.incarnation().get(),a.publication.epoch().get(),a.publication.owner().get(),a.publication.sequence().get()),
                            "payload": identity_text(a.payload.id.incarnation().get(),a.payload.id.epoch().get(),a.payload.id.owner().get(),a.payload.id.sequence().get()),
                        },
                    }));
                }
            }
            #[cfg(feature = "test-hooks")]
            if let StoreBackend::Log(log) = store
                && kind == "WillEnd"
                && hooks.directory.is_some()
            {
                let (hooks, events, cancel) = (hooks.clone(), events.clone(), cancel.clone());
                log.set_write_hook(Some(Box::new(move |point| {
                    use mqttiumd_store_volatile::log::LogWritePoint;
                    let name = match point {
                        LogWritePoint::BeforeAppend => "log.will.end.before_append",
                        LogWritePoint::BeforeSync => "log.will.end.before_sync",
                        LogWritePoint::AfterSync => "log.will.end.after_sync",
                    };
                    if hooks.barrier(name, kind, id, &events, &cancel).is_err() {
                        cancel.store(true, Ordering::Relaxed);
                    }
                })));
            }
            #[cfg(feature = "test-hooks")]
            if matches!(store, StoreBackend::Volatile { .. }) {
                hooks.before_volatile_apply(&command, events, cancel);
            }
            let applied = store.apply(&command);
            #[cfg(feature = "test-hooks")]
            if let StoreBackend::Log(log) = store {
                log.set_write_hook(None);
            }
            record_applied(recipe, &applied, events, cancel);
            #[cfg(feature = "test-hooks")]
            {
                let _ = store.set_kill_hook(None);
                let point = match kind {
                    "SessionOpen" => Some("session.open.committed"),
                    "WillAdmission" => Some("will.admission.committed"),
                    "WillEnd" => Some("will.end.committed"),
                    "SessionClose" => Some("session.close.committed"),
                    "SessionDetach" => Some("session.detach.committed"),
                    "SessionExpire" => Some("session.expire.committed"),
                    "Admission" => Some("admission.committed"),
                    "RetainedQoS0" => Some("retained.committed"),
                    "Subscriptions" => Some("subscription.committed"),
                    "Claim" => Some("claim.committed"),
                    "Finish" => Some("finish.committed"),
                    "Consume" => Some("consume.committed"),
                    "MessageExpire" => Some("message.delivery.expire.committed"),
                    _ => None,
                };
                if applied.committed_now()
                    && let Some(point) = point
                    && hooks.barrier(point, kind, id, events, cancel).is_err()
                {
                    cancel.store(true, Ordering::Relaxed);
                }
            }
            record_result(recipe, &applied, events, cancel);
            let adds = || Adds::of(recipe);
            state.refusals.count(adds, &applied, store, events, cancel);
            if let Some(cause) = applied.unknown_cause() {
                record_undecided(
                    events,
                    cancel,
                    id,
                    Some(CommandKind::of(recipe)),
                    UndecidedCause::Store(cause),
                    false,
                );
            }
            #[cfg(not(feature = "test-hooks"))]
            let reply = applied.reply();
            #[cfg(feature = "test-hooks")]
            let mut reply = applied.reply();
            #[cfg(feature = "test-hooks")]
            if applied.committed_now()
                && matches!(
                    kind,
                    "WillAdmission"
                        | "WillEnd"
                        | "Claim"
                        | "Admission"
                        | "RetainedQoS0"
                        | "Subscriptions"
                        | "Finish"
                        | "Consume"
                        | "SessionOpen"
                        | "SessionClose"
                        | "SessionDetach"
                        | "SessionExpire"
                        | "MessageExpire"
                )
                && let Some(dir) = &hooks.directory
            {
                let file_name = match kind {
                    "WillAdmission" => "drop-next-will-admission-result".to_owned(),
                    "WillEnd" => "drop-next-will-end-result".to_owned(),
                    "SessionOpen" => "drop-next-session-open-result".to_owned(),
                    "SessionClose" => "drop-next-session-close-result".to_owned(),
                    "SessionDetach" => "drop-next-session-detach-result".to_owned(),
                    "SessionExpire" => "drop-next-session-expire-result".to_owned(),
                    "MessageExpire" => "drop-next-message-expire-delivery-result".to_owned(),
                    _ => format!("drop-next-{}-result", kind.to_ascii_lowercase()),
                };
                let file = dir.join(file_name);
                if file.exists() && std::fs::remove_file(file).is_ok() {
                    let _ = events.emit(
                        "store_result_dropped",
                        json!({"operation":operation(id),"command_kind":kind}),
                    );
                    reply = StoreReply::Outcome(
                        mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                    );
                }
            }
            #[cfg(feature = "test-hooks")]
            let reply = hold_business_reply(state, hooks, id, kind, reply, events);
            #[cfg(feature = "test-hooks")]
            if applied.unknown_cause().is_none()
                && matches!(
                    reply,
                    StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown)
                )
            {
                record_undecided(
                    events,
                    cancel,
                    id,
                    Some(CommandKind::of(recipe)),
                    WITHHELD,
                    false,
                );
            }
            Response::Store {
                effect,
                operation: id,
                reply,
                targets,
            }
        }
        Effect::ResolveAndFence { operation: id } => {
            let reply = StoreReply::Outcome(store.resolve_and_fence(id).outcome);
            #[cfg(test)]
            let reply = store_fault_resolution(id, reply);
            let undecided =
                StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
            if reply == undecided {
                let cause = UndecidedCause::Unresolved;
                record_undecided(events, cancel, id, Some(CommandKind::Resolve), cause, false);
            }
            #[cfg(feature = "test-hooks")]
            let reply = {
                let decided = reply != undecided;
                let reply = hold_business_reply(state, hooks, id, "Resolution", reply, events);
                if decided && reply == undecided {
                    let kind = Some(CommandKind::Resolve);
                    record_undecided(events, cancel, id, kind, WITHHELD, false);
                }
                reply
            };
            if events
                .emit(
                    "store_resolved",
                    json!({
                        "operation": operation(id),
                        "details": {"outcome": outcome_name(reply).to_ascii_lowercase()},
                    }),
                )
                .is_err()
            {
                cancel.store(true, Ordering::Relaxed);
            }
            Response::Store {
                effect,
                operation: id,
                reply,
                targets: Vec::new(),
            }
        }
        Effect::LoadWills { after, limit } => Response::Wills {
            effect,
            result: store.read_wills(after, limit as usize, ReadBudget::WILLS),
        },
        Effect::LoadWork {
            session,
            after,
            until,
            limit,
            bytes,
        } => {
            // A one-shot corruption-control barrier, before any read
            // transaction. The exclusive writer is idle here: an
            // external test mutation cannot race maintenance's BEGIN.
            #[cfg(feature = "test-hooks")]
            {
                let armed = hooks
                    .directory
                    .as_ref()
                    .is_some_and(|directory| consume_file(&directory.join("arm-work-read")));
                if armed
                            && hooks
                                .barrier_fields(
                                    "work.read.before",
                                    json!({
                                        "point": "work.read.before",
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": format!("{}/{}/{}",effect.epoch.get(),effect.owner.get(),effect.sequence.get()),
                                        },
                                    }),
                                    events,
                                    cancel,
                                )
                                .is_err()
                        {
                            cancel.store(true, Ordering::Relaxed);
                            return Response::Work {
                                effect,
                                session,
                                result: Err(ReadError::Unavailable),
                            };
                        }
            }
            // A test can count the reads of the work of sessions.
            #[cfg(feature = "test-hooks")]
            if hooks
                .directory
                .as_ref()
                .is_some_and(|directory| directory.join("journal-work-reads").exists())
            {
                let _ = events.emit(
                    "work_read",
                    json!({"details": {"session": session.get().to_string()}}),
                );
            }
            Response::Work {
                effect,
                session,
                result: store.read_work_within(session, after, until, limit as usize, bytes),
            }
        }
        _ => {
            cancel.store(true, Ordering::Relaxed);
            Response::Stopped
        }
    }
}

#[cfg(feature = "test-hooks")]
fn hold_business_reply(
    state: &mut BusinessState,
    hooks: &Hooks,
    id: OperationId,
    kind: &str,
    reply: StoreReply,
    events: &Events,
) -> StoreReply {
    let reply = hold_admission_reply(state, hooks, id, kind, reply, events);
    for (name, file, held) in [
        (
            "WillAdmission",
            "hold-will-admission-result",
            &mut state.held_will_admission,
        ),
        ("WillEnd", "hold-will-end-result", &mut state.held_will_end),
        (
            "SessionOpen",
            "hold-session-open-result",
            &mut state.held_session_open,
        ),
        (
            "SessionClose",
            "hold-session-close-result",
            &mut state.held_session_close,
        ),
        (
            "SessionDetach",
            "hold-session-detach-result",
            &mut state.held_session_detach,
        ),
        (
            "SessionExpire",
            "hold-session-expire-result",
            &mut state.held_session_expire,
        ),
        ("Claim", "hold-claim-result", &mut state.held_claim),
        ("Finish", "hold-finish-result", &mut state.held_finish),
        (
            "DeliveryPubrelReady",
            "hold-pubrel-ready-result",
            &mut state.held_pubrel_ready,
        ),
    ] {
        let active = hooks
            .directory
            .as_ref()
            .is_some_and(|dir| dir.join(file).exists());
        if !active {
            *held = None;
            continue;
        }
        if kind == name
            && held.is_none()
            && matches!(
                reply,
                StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(_))
            )
        {
            *held = Some(id);
        }
        if *held == Some(id) {
            let _ = events.emit(
                "store_result_held",
                json!({
                    "operation": operation(id),
                    "command_kind": name,
                    "details": {"outcome": outcome_name(reply), "source": kind},
                }),
            );
            return StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
        }
    }
    reply
}
#[cfg(feature = "test-hooks")]
fn hold_admission_reply(
    state: &mut BusinessState,
    hooks: &Hooks,
    id: OperationId,
    kind: &str,
    reply: StoreReply,
    events: &Events,
) -> StoreReply {
    let hold = hooks
        .directory
        .as_ref()
        .is_some_and(|d| d.join("hold-admission-result").exists());
    if !hold {
        state.held_admission = None;
        return reply;
    }
    if kind == "Admission"
        && state.held_admission.is_none()
        && matches!(
            reply,
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(_))
        )
    {
        state.held_admission = Some(id);
    }
    if state.held_admission == Some(id) {
        let _ = events.emit(
            "store_result_held",
            json!({
                "operation": operation(id),
                "command_kind": "Admission",
                "details": {"outcome": outcome_name(reply), "source": kind},
            }),
        );
        StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown)
    } else {
        reply
    }
}
#[cfg(feature = "test-hooks")]
fn identity_text(incarnation: u64, epoch: u64, owner: u64, sequence: u64) -> String {
    format!("{incarnation}/{epoch}/{owner}/{sequence}")
}

#[cfg(feature = "test-hooks")]
fn replay_controls(
    store: &mut StoreBackend,
    state: &BusinessState,
    hooks: &Hooks,
    events: &Events,
) -> Result<(), Failure> {
    use mqttiumd_contract::command::{Command, FrozenRecipe, LAST_KIND};
    use mqttiumd_contract::ids::{
        ExchangeGeneration, OperationSeq, PayloadId, PayloadSeq, PublicationId, PublicationSeq,
        RequestId, RequestSeq,
    };
    use mqttiumd_contract::retained::MAX_RETAIN_MASK_TARGETS;
    let Some(directory) = &hooks.directory else {
        return Ok(());
    };
    for mode in ["same", "different", "publication", "payload"] {
        if !consume_file(&directory.join(format!("replay-retired-{mode}"))) {
            continue;
        }
        let captured = state
            .captured
            .as_ref()
            .ok_or_else(|| Failure::plain("receipt_replay_capture_missing"))?;
        let before = store
            .snapshot()
            .map_err(|e| Failure::read(e, ReadPhase::Snapshot))?;
        let mut bytes = Vec::new();
        captured
            .recipe
            .get()
            .encode_canonical(&mut bytes)
            .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        let mut recipe =
            Recipe::decode_up_to(LAST_KIND, &bytes, MAX_RETAIN_MASK_TARGETS, MAX_TOPIC)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        let publication = match &mut recipe {
            Recipe::WithClaims(value) => value.inner.as_mut(),
            other => other,
        };
        let admission = match publication {
            Recipe::AdmitPublication(a) => a,
            Recipe::ClaimedPublication(a) => &mut a.admission,
            Recipe::MultiClaimedPublication(a) => &mut a.admission,
            Recipe::RetainedPublication(a) => &mut a.admission,
            _ => return Err(Failure::plain("receipt_replay_kind")),
        };
        let old = admission.operation;
        let origin = mqttiumd_contract::receipts::ReceiptOrigin::of(old);
        let frontier = before
            .receipt_frontiers
            .get(&origin)
            .ok_or_else(|| Failure::plain("receipt_replay_origin_missing"))?;
        // These probes target retired identities, never a remaining live key or
        // an unrelated stale routing/session guard. They run at the end of an
        // isolated reception: no later owner command may use these new IDs.
        if frontier.through < old.sequence()
            || before.operations.contains_key(&old)
            || before.publications.contains_key(&admission.publication)
            || before.payloads.contains_key(&admission.payload.id)
        {
            return Err(Failure::plain("receipt_replay_not_retired"));
        }
        if mode == "different" {
            admission.topic = SharedBytes::copy_from(b"replay/different", MAX_TOPIC)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        } else if matches!(mode, "publication" | "payload") {
            let next_op = before
                .operations
                .keys()
                .chain(before.fences.iter())
                .filter(|id| mqttiumd_contract::receipts::ReceiptOrigin::of(**id) == origin)
                .map(|id| id.sequence().get())
                .chain([frontier.through.get()])
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            let mut next_publication = frontier.publication_through.get();
            let mut next_payload = frontier.payload_through.get();
            // The recent recipes above the closed prefix also own identities.
            // Refresh the unrelated identity above both the compact guard and
            // every retained recipe, even when its business object was freed.
            for record in before.operations.values() {
                let known = Recipe::decode_up_to(
                    LAST_KIND,
                    &record.recipe,
                    MAX_RETAIN_MASK_TARGETS,
                    MAX_TOPIC,
                )
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
                if mqttiumd_contract::receipts::ReceiptOrigin::of(known.operation()) != origin {
                    continue;
                }
                let (publication, payload) = recipe_identity_highwater(&known)?;
                next_publication = next_publication.max(publication);
                next_payload = next_payload.max(payload);
            }
            next_publication = next_publication
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            next_payload = next_payload
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            admission.operation = OperationId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                OperationSeq::new(next_op),
            );
            admission.request = RequestId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                RequestSeq::new(next_op),
            );
            admission.route_revision = before.route_revision;
            admission.source.session_revision = before
                .sessions
                .get(&admission.source.session)
                .filter(|s| s.state == SessionState::Active)
                .ok_or_else(|| Failure::plain("receipt_replay_source_missing"))?
                .revision;
            admission.source.exchange.generation = ExchangeGeneration::new(next_op);
            if mode == "publication" {
                admission.payload.id = PayloadId::new(
                    origin.incarnation,
                    origin.epoch,
                    origin.owner,
                    PayloadSeq::new(next_payload),
                );
            } else {
                admission.publication = PublicationId::new(
                    origin.incarnation,
                    origin.epoch,
                    origin.owner,
                    PublicationSeq::new(next_publication),
                );
            }
            for target in admission.targets.as_mut_slice() {
                target.delivery.publication = admission.publication;
                target.session_revision = before
                    .sessions
                    .get(&target.session)
                    .filter(|s| s.state == SessionState::Active)
                    .ok_or_else(|| Failure::plain("receipt_replay_target_missing"))?
                    .revision;
            }
        }
        let probe = Command {
            recipe: FrozenRecipe::freeze(recipe)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?,
            payload: captured.payload.clone(),
            digest: None,
        };
        let applied = store.apply(&probe);
        let after = store
            .snapshot()
            .map_err(|e| Failure::read(e, ReadPhase::Snapshot))?;
        let business_changed = before.publications != after.publications
            || before.payloads != after.payloads
            || before.obligations != after.obligations
            || before.inbound != after.inbound
            || before.outbound != after.outbound
            || before.accounts.references != after.accounts.references
            || before.accounts.payload_bytes != after.accounts.payload_bytes
            || before.accounts.exchange_slots != after.accounts.exchange_slots;
        let reason = match applied.reply() {
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::RejectedCertain(
                reason,
            )) => format!("{reason:?}"),
            _ => String::new(),
        };
        events
            .emit(
                "receipt_replay_result",
                json!({
                    "operation": operation(probe.recipe.operation()),
                    "command_kind": "Admission",
                    "details": {
                        "mode": mode,
                        "outcome": outcome_name(applied.reply()),
                        "reason": reason,
                        "business_changed": business_changed,
                        "wrote": applied.wrote(),
                        "committed_now": applied.committed_now(),
                        "before_receipts": before.accounts.receipt_slots.get().to_string(),
                        "after_receipts": after.accounts.receipt_slots.get().to_string(),
                        "before_references": before.accounts.references.get().to_string(),
                        "after_references": after.accounts.references.get().to_string(),
                        "before_payload_bytes": before.accounts.payload_bytes.get().to_string(),
                        "after_payload_bytes": after.accounts.payload_bytes.get().to_string(),
                        "before_publications": before.publications.len(),
                        "after_publications": after.publications.len(),
                        "before_payloads": before.payloads.len(),
                        "after_payloads": after.payloads.len(),
                        "before_obligations": before.obligations.len(),
                        "after_obligations": after.obligations.len(),
                        "current_route_revision": before.route_revision.get().to_string(),
                        "closure_through": frontier.through.get().to_string(),
                        "publication_through": frontier.publication_through.get().to_string(),
                        "payload_through": frontier.payload_through.get().to_string(),
                    },
                }),
            )
            .map_err(|_| Failure::plain("events_unavailable"))?;
    }
    Ok(())
}

/// The details of a `receipt_collection_result` record: built only when the
/// record is written.
fn collection_result_details(
    effective: ReceiptCollection,
    collection: ReceiptCollection,
    effect: EffectId,
    result: &Result<ReceiptCollectionReply, Failure>,
) -> serde_json::Value {
    let mut details = collection_details(effective);
    details["requested_limit"] = json!(collection.limit);
    details["effect"] = json!(format!(
        "{}/{}/{}",
        effect.epoch.get(),
        effect.owner.get(),
        effect.sequence.get()
    ));
    match result {
        Ok(ReceiptCollectionReply::Applied {
            closure,
            removed,
            retained,
            more,
        }) => {
            returned_closure_details(&mut details, *closure);
            details["outcome"] = json!("Applied");
            details["removed"] = json!(removed);
            details["retained"] = json!(retained.to_string());
            details["more"] = json!(more);
        }
        Ok(ReceiptCollectionReply::PendingOrUnknown) => {
            details["outcome"] = json!("PendingOrUnknown")
        }
        Ok(ReceiptCollectionReply::Refused(reason)) => {
            details["outcome"] = json!("Refused");
            details["reason"] = json!(format!("{reason:?}"));
        }
        Err(failure) => {
            details["outcome"] = json!("ReadError");
            if let Some((cause, _)) = failure.read {
                details["cause"] = json!(cause.code());
            }
        }
    }
    details
}

fn control_response(
    store: &mut StoreBackend,
    request: ControlRequest,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> ControlResponse {
    let _ = hooks;
    match request {
        ControlRequest::WillBarrier { connection, client } => ControlResponse::WillBarrier {
            connection,
            result: store
                .has_will_for_client(client.as_slice())
                .map_err(|error| Failure::read(error, ReadPhase::Lookup)),
        },
        ControlRequest::MessageExpiry { now, after, limit } => {
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                let hook = Box::new(move |point| {
                    if point == mqttiumd_store_sqlite::kill_points::KillPoint::CommitPrepared
                        && hc
                            .barrier_fields(
                                "message.expire.prepared",
                                json!({
                                    "point": "message.expire.prepared",
                                    "command_kind": "MessageExpiry",
                                    "details": message_expiry_details(now, after),
                                }),
                                &ev,
                                &stop,
                            )
                            .is_err()
                    {
                        stop.store(true, Ordering::Relaxed);
                    }
                });
                if store.set_kill_hook(Some(hook)).is_err() {
                    cancel.store(true, Ordering::Relaxed);
                }
            }
            let result = store.expire_messages(now, after, limit);
            #[cfg(feature = "test-hooks")]
            {
                let _ = store.set_kill_hook(None);
            }
            if matches!(result, Err(ReadError::Unavailable)) {
                return ControlResponse::MessageExpiryDeferred { now, after };
            }
            let result = result
                .map(Arc::new)
                .map_err(|error| Failure::read(error, ReadPhase::Maintenance));
            if let Ok(sweep) = &result {
                #[cfg(feature = "test-hooks")]
                if (!sweep.removed.is_empty() || sweep.retained_removed > 0)
                    && hooks
                        .barrier_fields(
                            "message.expire.committed",
                            json!({
                                "point": "message.expire.committed",
                                "command_kind": "MessageExpiry",
                                "details": message_expiry_details(now, after),
                            }),
                            events,
                            cancel,
                        )
                        .is_err()
                {
                    cancel.store(true, Ordering::Relaxed);
                }
                for removed in sweep.removed.as_slice() {
                    let publication = removed.delivery.publication;
                    if events.emit("message_expiry_removed",json!({
                        "details": {
                            "source": "durable_commit",
                            "publication": format!("{}/{}/{}/{}",publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                            "index": removed.delivery.index,
                            "target": removed.target.get().to_string(),
                        },
                    })).is_err() { return ControlResponse::Failed(Failure::plain("events_unavailable")); }
                }
                let removed = sweep.removed.len();
                if (removed != 0 || sweep.retained_removed > 0)
                    && events
                        .emit(
                            "message_expiry_sweep",
                            json!({
                                "details": {
                                    "source": "durable_commit",
                                    "logical": now.logical.to_string(),
                                    "removed": removed,
                                    "retained_removed": sweep.retained_removed,
                                    "more": sweep.more,
                                },
                            }),
                        )
                        .is_err()
                {
                    return ControlResponse::Failed(Failure::plain("events_unavailable"));
                }
            }
            #[cfg(feature = "test-hooks")]
            if result.is_ok()
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|dir| consume_file(&dir.join("drop-next-message-expire-result")))
            {
                let _ = events.emit(
                    "message_expiry_result_dropped",
                    json!({"details":message_expiry_details(now, after)}),
                );
                return ControlResponse::MessageExpiryUnknown { now, after };
            }
            ControlResponse::MessageExpiry { now, after, result }
        }
        ControlRequest::ClockCheckpoint { expected, reading } => {
            let result = store.checkpoint_session_clock(Some(expected), reading);
            if matches!(result, Err(ReadError::Unavailable)) {
                return ControlResponse::ClockCheckpointDeferred { expected, reading };
            }
            let result = result.map_err(|error| Failure::read(error, ReadPhase::Maintenance));
            if let Ok(anchor) = result {
                let _ = events.emit("session_clock_checkpoint", json!({"details": {
                    "logical": anchor.logical.to_string(), "tick": anchor.reading.tick.to_string(),
                    "same_domain": expected.reading.domain == anchor.reading.domain,
                    "source": "maintenance_commit"
                }}));
            }
            ControlResponse::ClockCheckpoint {
                expected,
                reading,
                result,
            }
        }
        ControlRequest::Lifecycle(effect, mut permit) => {
            #[cfg(feature = "test-hooks")]
            if matches!(effect.effect(), Effect::ResolveAndFence { .. }) {
                hold_lifecycle_resolve(hooks);
            }
            #[cfg(feature = "test-hooks")]
            let failed = fail_lifecycle_medium(store, hooks, effect.effect());
            #[cfg(test)]
            let lost = match effect.effect() {
                Effect::Persist { command } => lost_open_answer(command.recipe.get()),
                _ => false,
            };
            #[cfg(feature = "model-trace")]
            let traced = trace_lifecycle_request(store, effect.effect());
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| match traced {
                Some(TracedLifecycle::Persist(operation, open)) => {
                    Some(trace_group_taken(std::iter::once((operation, open))))
                }
                _ => None,
            });
            let response =
                business_response(store, Request::Effect(effect), events, hooks, cancel, state);
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_lifecycle_served(store, traced, &response));

            #[cfg(feature = "test-hooks")]
            if failed && let StoreBackend::Durable(sqlite) = store {
                sqlite.set_durability(mqttiumd_store_api::Durability::Available);
            }
            match response {
                Response::Store {
                    effect,
                    operation,
                    reply,
                    ..
                } => {
                    #[cfg(test)]
                    let reply = if lost {
                        StoreReply::Outcome(
                            mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                        )
                    } else {
                        reply
                    };
                    permit.advance(Stage::Reply);
                    ControlResponse::Lifecycle {
                        effect,
                        operation,
                        reply,
                        permit,
                    }
                }
                _ => {
                    cancel.store(true, Ordering::Relaxed);
                    ControlResponse::Failed(Failure::plain("invalid_lifecycle_control"))
                }
            }
        }
        ControlRequest::Barrier => ControlResponse::Barrier,
        ControlRequest::Closed(collection) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::ClosedCollection);
            ControlResponse::Closed {
                collection,
                result: store
                    .collect_closed_receipts(collection)
                    .map_err(|e| Failure::read(e, ReadPhase::Maintenance)),
            }
        }
        ControlRequest::Collect {
            effect,
            collection,
            mut permit,
        } => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::ReceiptRegistration);
            #[cfg(not(feature = "test-hooks"))]
            let effective = collection;
            #[cfg(feature = "test-hooks")]
            let effective = ReceiptCollection {
                limit: if hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| d.join("receipt-collection-limit-one").exists())
                {
                    1
                } else {
                    collection.limit
                },
                ..collection
            };
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                store.set_receipt_hook(Some(Box::new(move |point, current| {
                    let mut details = collection_details(current);
                    details["requested_limit"] = json!(collection.limit);
                    if current.closure.through.get() != 0
                        && hc
                            .barrier_fields(
                                point.name(),
                                json!({
                                    "point": point.name(),
                                    "command_kind": "ReceiptCollection",
                                    "details": details,
                                }),
                                &ev,
                                &stop,
                            )
                            .is_err()
                    {
                        stop.store(true, Ordering::Relaxed);
                    }
                })));
            }
            let result = store
                .collect_receipts(effective)
                .map_err(|e| Failure::read(e, ReadPhase::Maintenance));
            #[cfg(feature = "test-hooks")]
            store.set_receipt_hook(None);
            if events
                .emit_with("receipt_collection_result", || {
                    json!({
                        "command_kind": "ReceiptCollection",
                        "details": collection_result_details(effective, collection, effect, &result),
                    })
                })
                .is_err()
            {
                cancel.store(true, Ordering::Relaxed);
            }
            #[cfg(feature = "test-hooks")]
            let result = if matches!(result, Ok(ReceiptCollectionReply::Applied { .. }))
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| consume_file(&d.join("drop-next-close-result")))
            {
                let details = collection_result_details(effective, collection, effect, &result);
                let _ = events.emit(
                    "receipt_collection_result_dropped",
                    json!({"command_kind":"ReceiptCollection","details":details}),
                );
                Ok(ReceiptCollectionReply::PendingOrUnknown)
            } else {
                result
            };
            permit.advance(Stage::Reply);
            ControlResponse::Collected {
                effect,
                collection,
                result,
                permit,
            }
        }
    }
}

/// Moves each member's permit of a lifecycle group into its answer, among
/// the answers from `first` on; a member left unanswered drops its permit
/// here, at the writer.
fn move_permits(
    permits: &mut Vec<(EffectId, ReplyPermit)>,
    answers: &mut VecDeque<ControlResponse>,
    first: usize,
) {
    for answer in answers.iter_mut().skip(first) {
        if let ControlResponse::Lifecycle { effect, permit, .. } = answer
            && let Some(index) = permits.iter().position(|(id, _)| id == effect)
        {
            let (_, mut moved) = permits.swap_remove(index);
            moved.advance(Stage::Reply);
            *permit = moved;
        }
    }
    permits.clear();
}
#[cfg(feature = "test-hooks")]
fn consume_file(path: &Path) -> bool {
    path.exists() && std::fs::remove_file(path).is_ok()
}
/// A test run can fail the durable medium under a lifecycle command of a
/// writer that forms no group (any test run): every one while
/// `failing-medium` exists, or the next session open once for a
/// `fail-next-session-open` token, which it consumes. The store then
/// answers as on a medium that fails: nothing it had to write is written.
/// True when the medium was failed for this command only.
#[cfg(feature = "test-hooks")]
fn fail_lifecycle_medium(store: &mut StoreBackend, hooks: &Hooks, effect: &Effect) -> bool {
    let Some(directory) = hooks.directory.as_ref() else {
        return false;
    };
    let StoreBackend::Durable(sqlite) = store else {
        return false;
    };
    let opens = matches!(
        effect,
        Effect::Persist { command } if CommandKind::of(command.recipe.get()) == CommandKind::SessionOpen
    );
    let fail = directory.join("failing-medium").exists()
        || (opens && consume_file(&directory.join("fail-next-session-open")));
    if fail {
        sqlite.set_durability(mqttiumd_store_api::Durability::Failing);
    }
    fail
}

struct ResolveCreditRelease<'a> {
    pending: &'a AtomicUsize,
    wake: &'a crate::wake::Wake,
}

impl Drop for ResolveCreditRelease<'_> {
    fn drop(&mut self) {
        self.pending.fetch_sub(1, Ordering::AcqRel);
        self.wake.wake();
    }
}

/// A test run can hold the worker before each lifecycle `ResolveAndFence`:
/// while `hold-lifecycle-resolve` exists the worker marks
/// `held-lifecycle-resolve` and waits for a `release-lifecycle-resolve` token,
/// which it consumes.
#[cfg(feature = "test-hooks")]
fn hold_lifecycle_resolve(hooks: &Hooks) {
    let Some(directory) = hooks.directory.as_ref() else {
        return;
    };
    let held = directory.join("held-lifecycle-resolve");
    while directory.join("hold-lifecycle-resolve").exists() {
        let _ = std::fs::write(&held, b"");
        if consume_file(&directory.join("release-lifecycle-resolve")) {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let _ = std::fs::remove_file(&held);
}

/// A test run can hold the worker before each ordinary command it serves:
/// while `hold-ordinary` exists the worker marks `held-ordinary` and waits
/// for a `release-ordinary` token, which it consumes.
#[cfg(feature = "test-hooks")]
fn hold_ordinary(hooks: &Hooks) {
    let Some(directory) = hooks.directory.as_ref() else {
        return;
    };
    let held = directory.join("held-ordinary");
    while directory.join("hold-ordinary").exists() {
        let _ = std::fs::write(&held, b"");
        if consume_file(&directory.join("release-ordinary")) {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let _ = std::fs::remove_file(&held);
}
#[cfg(feature = "test-hooks")]
fn recipe_identity_highwater(recipe: &Recipe) -> Result<(u64, u64), Failure> {
    if let Recipe::WillPublication(value) = recipe.inner_publication() {
        return Ok((
            value.publication.sequence().get(),
            value.payload.id.sequence().get(),
        ));
    }
    if let Some(wide) = recipe.wide() {
        return Ok((
            wide.publication().sequence().get(),
            wide.message().payload.id.sequence().get(),
        ));
    }
    if let Some(a) = recipe.admission() {
        return Ok((
            a.publication.sequence().get(),
            a.payload.id.sequence().get(),
        ));
    }
    if let Some(a) = recipe.retained_qos0() {
        return Ok((
            a.publication.sequence().get(),
            a.payload.id.sequence().get(),
        ));
    }
    if let Some(a) = recipe.replay_subscriptions() {
        return Ok((
            a.first_publication
                .sequence()
                .get()
                .checked_add(mqttiumd_contract::retained::MAX_REPLAYS as u64 - 1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?,
            0,
        ));
    }
    Ok((0, 0))
}

#[cfg(test)]
fn bootstrap(path: &Path) -> Result<(StoreBackend, Boot), Failure> {
    let clock = Arc::new(SystemClock::new().map_err(|error| Failure::plain(error.code()))?);
    bootstrap_with_clock(path, clock)
}

#[cfg(test)]
fn bootstrap_with_clock(
    path: &Path,
    clock: Arc<dyn SessionClock>,
) -> Result<(StoreBackend, Boot), Failure> {
    // A test may reopen the store it just closed (`crate::child_spawns`).
    crate::child_spawns::settle();
    let opening = Progress::default();
    bootstrap_bound(
        &opening,
        path,
        clock,
        false,
        None,
        false,
        StorageMode::Durable,
        limits(STORED_BYTES).into(),
        ClockWait::NONE,
    )
}

fn create_store(
    path: &Path,
    limits: Limits,
    policy: Option<&mqttiumd_store_sqlite::StoragePolicy>,
) -> Result<SqliteStore, Failure> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|_| Failure::plain("random_unavailable"))?;
    let incarnation = StoreIncarnation::new(u64::from_be_bytes(random).max(1));
    match policy {
        Some(policy) => SqliteStore::create_secured(path, incarnation, limits, policy),
        None => SqliteStore::create(path, incarnation, limits),
    }
    .map_err(database_open_error)
}

fn database_open_error(error: mqttiumd_store_sqlite::OpenError) -> Failure {
    use mqttiumd_store_sqlite::OpenError;
    match error {
        // The version of the other access mode is one this build reads too.
        OpenError::SecurityPolicyMismatch
        | OpenError::SchemaVersion(
            mqttiumd_store_sqlite::SCHEMA_VERSION | mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION,
        ) => Failure::plain("security_policy_mismatch"),
        OpenError::OverLimit(over) => Failure::over_limit(&over),
        OpenError::LogHoldsMore => Failure {
            names: vec![("recovery", "start the broker again".to_owned())],
            ..Failure::plain("store_log_not_in_image")
        },
        OpenError::SchemaVersion(version) => Failure::other_format(
            format!("schema {version}"),
            format!(
                "schema {} or {}",
                mqttiumd_store_sqlite::SCHEMA_VERSION,
                mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
            ),
        ),
        OpenError::UnsupportedLogFormat(version) => Failure::other_format(
            format!("log {version}"),
            format!("log {}", mqttiumd_store_volatile::log::WAL_VERSION),
        ),
        OpenError::Integrity(found) => Failure {
            names: vec![("found", found)],
            ..Failure::read(ReadError::InvalidData, ReadPhase::Open)
        },
        error => Failure::read(error.read_error(), ReadPhase::Open),
    }
}

/// Creates the durable secure schema without opening an epoch or listener.
pub fn initialize_secured(
    path: &Path,
    policy: &mqttiumd_store_sqlite::StoragePolicy,
) -> Result<(), Failure> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| Failure::read(io_cause(error.kind()), ReadPhase::Open))?;
    // The first run puts the store under its own.
    drop(create_store(path, limits(STORED_BYTES), Some(policy))?);
    Ok(())
}

/// How the start waits for the civil clock to be set
/// (`session_time::start_reading`), and where it says that it does.
struct ClockWait<'a> {
    given: ClockStart,
    events: Option<&'a Events>,
}

#[cfg(test)]
impl ClockWait<'_> {
    const NONE: Self = Self {
        given: ClockStart {
            trusted: false,
            timeout: Duration::ZERO,
        },
        events: None,
    };
}

/// Opens the store and the epoch of this run, counted in `opening`. Told to
/// stop, the opening gives up at its next step and says so, whatever the
/// step it left was doing.
#[allow(clippy::too_many_arguments)]
fn bootstrap_bound(
    opening: &Progress,
    path: &Path,
    clock: Arc<dyn SessionClock>,
    system_clock: bool,
    policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    require_existing: bool,
    storage_mode: StorageMode,
    limits: RunLimits,
    clock_wait: ClockWait<'_>,
) -> Result<(StoreBackend, Boot), Failure> {
    opening
        .watch(|| {
            open_store_and_epoch(
                path,
                clock,
                system_clock,
                policy,
                require_existing,
                storage_mode,
                limits,
                clock_wait,
            )
        })
        .map_err(|error| {
            if opening.gave_up() {
                Failure::plain("startup_cancelled")
            } else {
                error
            }
        })
}

/// Between two looks at a clock that the start waits for.
const CLOCK_POLL: Duration = Duration::from_secs(1);

/// A run asked to stop writes nothing more to the store it opens.
fn still_starting() -> Result<(), Failure> {
    if mqttiumd_store_api::progress::advance() {
        Ok(())
    } else {
        Err(Failure::plain("startup_cancelled"))
    }
}

/// Opens the store of the `durable` mode, whose log was taken in. It is looked
/// at once more, under the lock: a run in `log` mode may have lived at the
/// first look, and be gone since. (The store of the `volatile` mode does it
/// by itself.)
fn open_durable(
    path: &Path,
    limits: RunLimits,
    policy: Option<&mqttiumd_store_sqlite::StoragePolicy>,
) -> Result<(SqliteStore, Option<SessionClockAnchor>), Failure> {
    SqliteStore::open_under_if(path, limits, policy, || {
        mqttiumd_store_volatile::LogStore::holds_no_more(path)
    })
    .map_err(database_open_error)
}

/// Puts into the store what a run of the `log` mode that was killed left in
/// its log: the other modes do not read it. A stop asked for meanwhile is
/// heard once the image is written.
fn take_log_in(
    path: &Path,
    limits: &RunLimits,
    policy: Option<&mqttiumd_store_sqlite::StoragePolicy>,
    events: Option<&Events>,
) -> Result<(), Failure> {
    let taken = mqttiumd_store_volatile::LogStore::take_in(path, limits, policy)
        .map_err(database_open_error)?;
    if !taken {
        return Ok(());
    }
    if let Some(events) = events {
        let _ = events.emit("log_checkpoint_saved", json!({"details":{"forced":true}}));
    }
    still_starting()
}

#[allow(clippy::too_many_arguments)]
fn open_store_and_epoch(
    path: &Path,
    clock: Arc<dyn SessionClock>,
    system_clock: bool,
    policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    require_existing: bool,
    storage_mode: StorageMode,
    limits: RunLimits,
    clock_wait: ClockWait<'_>,
) -> Result<(StoreBackend, Boot), Failure> {
    // The state of an existing store is read whole before anything is written:
    // an opened one read it already to compare it with the limits.
    let mut session_clock = None;
    let mut store = match storage_mode {
        StorageMode::Durable => {
            // Existing files, including empty/truncated files, are never silently initialised.
            let exists = path
                .try_exists()
                .map_err(|e| Failure::read(io_cause(e.kind()), ReadPhase::Open))?;
            if !exists && require_existing {
                return Err(Failure::plain("existing_database_missing"));
            }
            take_log_in(path, &limits, policy.as_ref(), clock_wait.events)?;
            let sqlite = if exists {
                let (sqlite, clock) = open_durable(path, limits, policy.as_ref())?;
                session_clock = Some(clock);
                sqlite
            } else {
                create_store(path, limits.limits, policy.as_ref())?
            };
            StoreBackend::Durable(sqlite)
        }
        StorageMode::Log => {
            let exists = path
                .try_exists()
                .map_err(|e| Failure::read(io_cause(e.kind()), ReadPhase::Open))?;
            if !exists && require_existing {
                return Err(Failure::plain("existing_database_missing"));
            }
            let mut random = [0u8; 8];
            getrandom::fill(&mut random).map_err(|_| Failure::plain("random_unavailable"))?;
            let incarnation = StoreIncarnation::new(u64::from_be_bytes(random).max(1));
            #[cfg_attr(not(feature = "bench-stats"), allow(unused_mut))]
            let mut log_store = mqttiumd_store_volatile::LogStore::open_or_create(
                path,
                incarnation,
                limits,
                policy,
                require_existing,
            )
            .map_err(database_open_error)?;
            #[cfg(feature = "bench-stats")]
            if let Ok(raw) = std::env::var("MQTTIUMD_BENCH_CHECKPOINT_BYTES")
                && let Ok(bytes) = raw.parse::<u64>()
            {
                log_store.set_checkpoint_bytes(bytes);
            }
            StoreBackend::Log(log_store)
        }
        StorageMode::Volatile {
            snapshot_interval: None,
        } if !require_existing => {
            // Pure in-memory volatile mode (`persistence false` or `--storage-mode volatile`
            // without snapshots or `--existing-db`) never reads, locks, or overwrites any
            // database file on disk.
            let mut random = [0u8; 8];
            getrandom::fill(&mut random).map_err(|_| Failure::plain("random_unavailable"))?;
            let incarnation = StoreIncarnation::new(u64::from_be_bytes(random).max(1));
            let handle = mqttiumd_store_volatile::VolatileHandle::in_memory(
                incarnation,
                limits.limits,
                policy,
            )
            .map_err(database_open_error)?;
            StoreBackend::Volatile {
                handle,
                snapshot_interval: None,
                last_snapshot: crate::mono::now(),
                dirty: false,
            }
        }
        StorageMode::Volatile { snapshot_interval } => {
            let exists = path
                .try_exists()
                .map_err(|e| Failure::read(io_cause(e.kind()), ReadPhase::Open))?;
            if !exists && require_existing {
                return Err(Failure::plain("existing_database_missing"));
            }
            take_log_in(path, &limits, policy.as_ref(), clock_wait.events)?;
            let mut random = [0u8; 8];
            getrandom::fill(&mut random).map_err(|_| Failure::plain("random_unavailable"))?;
            let incarnation = StoreIncarnation::new(u64::from_be_bytes(random).max(1));
            let handle = mqttiumd_store_volatile::VolatileHandle::open_or_create(
                path,
                incarnation,
                limits,
                policy,
                require_existing,
            )
            .map_err(database_open_error)?;
            StoreBackend::Volatile {
                handle,
                snapshot_interval,
                last_snapshot: crate::mono::now(),
                dirty: !exists,
            }
        }
    };
    let session_clock = match session_clock {
        Some(clock) => clock,
        None => store
            .session_clock()
            .map_err(|e| Failure::read(e.read_error(), ReadPhase::Snapshot))?,
    };
    // The broker's time is established before the cleanup of the new epoch
    // derives any deadline from it, the length of the stop included. Each
    // look at the clock is a step of the opening, which a stop ends.
    let mut said = false;
    let say = |event, details| {
        if let Some(events) = clock_wait.events {
            let _ = events.emit(event, json!({"details": details}));
        }
    };
    let start = start_reading(&*clock, session_clock, clock_wait.given, || {
        if !std::mem::replace(&mut said, true) {
            let uptime = clock_wait.given.timeout.as_secs();
            say("session_clock_wait", json!({"until_uptime_s": uptime}));
        }
        thread::sleep(CLOCK_POLL);
        mqttiumd_store_api::progress::advance()
    });
    let Some((reading, civil)) = start.map_err(|error| Failure::plain(error.code()))? else {
        return Err(Failure::plain("startup_cancelled"));
    };
    still_starting()?;
    let clock_anchor = store
        .checkpoint_session_clock(session_clock, reading)
        .map_err(|error| Failure::read(error, ReadPhase::Maintenance))?;
    if clock_anchor.reading != reading {
        return Err(Failure::plain("session_clock_startup_cas"));
    }
    if let Some(before) = session_clock.map(|anchor| anchor.reading)
        && reading.since(before).is_none()
    {
        // Every lifetime that was running lasts longer by this stop.
        let code = match (before.civil != 0, reading.civil != 0) {
            (true, _) => "clock_not_known",
            (_, true) => "last_clock_not_known",
            _ => "neither_clock_known",
        };
        say(
            "session_clock_stop_not_counted",
            json!({"code": code, "setting": "mqttiumd_clock_trusted"}),
        );
    }
    let ledger = store
        .ledger()
        .map_err(|e| Failure::read(e, ReadPhase::Ledger))?;
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| Failure::plain("random_unavailable"))?;
    let mut opening = EpochOpening::new(ledger.incarnation(), StartupNonce::new(nonce));
    let command = opening
        .submit(ledger.last_opened())
        .map_err(|_| Failure::plain("opening_submit"))?;
    still_starting()?;
    let outcome = store
        .open_epoch(&command)
        .map_err(|e| Failure::read(e, ReadPhase::Opening))?;
    let _ = opening
        .observe(OpeningReply { command, outcome })
        .map_err(|_| Failure::plain("opening_reply"))?;
    if !matches!(opening.stage(), OpeningStage::Committed(_)) {
        return Err(Failure::plain("opening_unknown"));
    }
    let grant = opening
        .hand_over()
        .map_err(|_| Failure::plain("opening_grant"))?;
    // Epoch opening atomically expires previous zero-retention transports.
    // The first snapshot validated all durable discriminants before cleanup;
    // only the post-opening state supplies recovery/cache authority. Its rows
    // are read where they are, not copied.
    let Opened {
        sessions,
        collect_closed,
        over_budget,
    } = Opened::of(&mut store, &limits)
        .map_err(|e| Failure::read(e.read_error(), ReadPhase::Snapshot))?;
    let sqlite = match &mut store {
        StoreBackend::Durable(s) => {
            s.end_opening()
                .map_err(|e| Failure::read(e, ReadPhase::Opening))?;
            Some(s.effective_settings().clone())
        }
        StoreBackend::Log(_) | StoreBackend::Volatile { .. } => None,
    };
    Ok((
        store,
        Boot {
            grant,
            sessions,
            collect_closed,
            sqlite,
            storage_mode,
            clock: Arc::new(BrokerClock::new(clock, clock_anchor)),
            civil,
            system_clock,
            clock_anchor,
            over_budget,
        },
    ))
}

/// What a run takes of the state its epoch opened on (`Boot`).
struct Opened {
    sessions: BTreeMap<SharedBytes, Session>,
    collect_closed: bool,
    over_budget: Vec<OverLimit>,
}

impl Opened {
    fn of(store: &mut StoreBackend, run: &RunLimits) -> Result<Self, OpenError> {
        match store {
            StoreBackend::Durable(s) => s.read_rows(|rows| Self::of_rows(rows, run)),
            StoreBackend::Log(s) => Self::of_rows(&s.rows()?, run),
            StoreBackend::Volatile { handle, .. } => Self::of_rows(&handle.rows()?, run),
        }
    }

    fn of_rows(state: &impl StateRows, run: &RunLimits) -> Result<Self, OpenError> {
        let mut sessions = BTreeMap::new();
        state.sessions(|id, s| {
            if s.state != SessionState::Active {
                return Ok(());
            }
            let client = SharedBytes::copy_from(&s.client_id, MAX_CLIENT)
                .map_err(|_| ReadError::LimitExceeded)?;
            if sessions.len() >= run.limits.max_sessions {
                return Err(ReadError::LimitExceeded.into());
            }
            sessions.insert(
                client.clone(),
                Session {
                    id,
                    revision: s.revision,
                    client,
                    present: true,
                    expiry: s.expiry,
                    opened_by: s.opened_by,
                    detached: s.detached.map(Box::new),
                },
            );
            Ok(())
        })?;
        let (mut left, mut origins) = (0u64, 0);
        state.operations(|_, r| {
            left += r.recipe.len() as u64;
            Ok(())
        })?;
        state.receipt_frontiers(|_| {
            origins += 1;
            Ok(())
        })?;
        let accounts = state.meta().accounts;
        Ok(Self {
            sessions,
            collect_closed: origins >= 32
                || accounts.receipt_slots.get() >= 4096
                || left > OpenReceipts::LEFT_BYTES,
            over_budget: accounts.over_budget(&run.limits.budget).collect(),
        })
    }
}

fn session(store: &mut StoreBackend, client: SharedBytes) -> Result<Session, Failure> {
    let state = store
        .snapshot()
        .map_err(|e| Failure::read(e, ReadPhase::Lookup))?;
    if let Some((id, s)) = state
        .sessions
        .iter()
        .find(|(_, s)| s.state == SessionState::Active && s.client_id == client.as_slice())
    {
        return Ok(Session {
            id: *id,
            revision: s.revision,
            client,
            present: true,
            expiry: s.expiry,
            opened_by: s.opened_by,
            detached: s.detached.map(Box::new),
        });
    }
    match store.admin(AdminCommand::CreateSession {
        client_id: client.as_slice().to_vec(),
    }) {
        Ok(AdminDone::SessionCreated { session, revision }) => Ok(Session {
            id: session,
            revision,
            client,
            present: false,
            expiry: SessionExpiry::Never,
            opened_by: None,
            detached: None,
        }),
        // WriteFailed has an unknown outcome. No retry and no success acknowledgement.
        Err(mqttiumd_store_api::AdminRefused::WriteFailed) => {
            Err(Failure::plain("session_creation_unknown"))
        }
        _ => Err(Failure::plain("session_creation_refused")),
    }
}
fn outcome_name(reply: StoreReply) -> &'static str {
    use mqttiumd_contract::outcome::StoreOutcome::*;
    match reply {
        StoreReply::Outcome(Committed(_)) => "Committed",
        StoreReply::Outcome(RejectedCertain(_)) => "RejectedCertain",
        StoreReply::Outcome(PendingOrUnknown) => "PendingOrUnknown",
        StoreReply::Outcome(RetiredOutcomeUnavailable) => "RetiredOutcomeUnavailable",
        StoreReply::Violation(_) => "Violation",
    }
}

pub(crate) fn io_cause(kind: std::io::ErrorKind) -> ReadError {
    use std::io::ErrorKind;
    match kind {
        ErrorKind::PermissionDenied | ErrorKind::WouldBlock | ErrorKind::NotFound => {
            ReadError::Unavailable
        }
        ErrorKind::OutOfMemory => ReadError::AllocationFailed,
        _ => ReadError::Io,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::capacity::{PayloadBytes, ReceiptSlots, References};
    use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId};
    use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
    use std::sync::atomic::AtomicU64;
    use std::time::Instant;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    /// A stop asked for while the store opens is heard at the next step, and
    /// the epoch of the run is not opened after it: neither when it comes
    /// first nor when it comes just before the first write of the run.
    #[test]
    fn a_stop_during_the_opening_opens_no_epoch() {
        /// Asks for the stop when it is read, once the store has been.
        struct Stopping(Arc<AtomicBool>, SystemClock);
        impl SessionClock for Stopping {
            fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
                self.0.store(true, Ordering::Relaxed);
                self.1.read()
            }
        }
        let snapshot_interval = Some(Duration::from_secs(3600));
        for (mode, storage_mode) in [
            ("durable", StorageMode::Durable),
            ("log", StorageMode::Log),
            ("volatile", StorageMode::Volatile { snapshot_interval }),
        ] {
            let dir = std::env::temp_dir().join(format!(
                "mqttiumd-stopped-opening-{mode}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("store.sqlite");
            let clock = || Arc::new(SystemClock::new().unwrap());
            let open = |opening: &Progress, clock: Arc<dyn SessionClock>| {
                crate::child_spawns::settle();
                bootstrap_bound(
                    opening,
                    &path,
                    clock,
                    false,
                    None,
                    false,
                    storage_mode,
                    limits(STORED_BYTES).into(),
                    ClockWait::NONE,
                )
            };
            let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened();
            let opening = Progress::default();
            let (mut store, _) = open(&opening, clock()).unwrap();
            assert!(opening.steps() > 0 && !opening.gave_up(), "{mode}");
            let first = last_opened(&store);
            if let StoreBackend::Volatile { handle, .. } = &mut store {
                handle.save_snapshot().unwrap();
            }
            drop(store);

            let opening = Progress::until(Arc::new(AtomicBool::new(true)));
            let refused = open(&opening, clock()).err().expect("told to stop");
            assert_eq!(refused.code, "startup_cancelled", "{mode}");
            assert_eq!(opening.steps(), 1, "{mode}: the first step is the last");

            let stop = Arc::new(AtomicBool::new(false));
            let opening = Progress::until(Arc::clone(&stop));
            let stopping = Stopping(stop, SystemClock::new().unwrap());
            let refused = open(&opening, Arc::new(stopping))
                .err()
                .expect("told to stop");
            assert_eq!(refused.code, "startup_cancelled", "{mode}");

            let (store, _) = open(&Progress::default(), clock()).unwrap();
            assert_eq!(
                last_opened(&store).get(),
                first.get() + 1,
                "{mode}: the two runs told to stop opened no epoch"
            );
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A store of before a restart of the machine opens once the machine has
    /// been up for the time given, if its last anchor can tell how long it was
    /// off, and the journal says so once; a stop asked for during the wait
    /// ends it. A start that cannot count the stop says why.
    #[test]
    fn the_opening_waits_for_a_civil_clock_and_says_what_it_did_not_count() {
        const SECOND: u64 = 1_000_000_000;
        /// The `run`th start of a machine that is up for as many seconds as it
        /// has been read, whose civil clock is right if `told`, and whose
        /// reading asks for a stop at the end of `stop`.
        struct Up {
            run: u8,
            told: bool,
            reads: AtomicU64,
            stop: Option<(u64, Arc<AtomicBool>)>,
        }
        impl SessionClock for Up {
            fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
                let up = self.reads.fetch_add(1, Ordering::Relaxed);
                if let Some((end, stop)) = &self.stop {
                    stop.store(up >= *end, Ordering::Relaxed);
                }
                Ok(SessionClockReading {
                    domain: [self.run; 32],
                    tick: up * SECOND,
                    civil: (1_800_000_000 + up) * SECOND,
                })
            }

            fn synchronized(&self) -> bool {
                self.told
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-clock-wait-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("events.jsonl");
        let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
        let open = |opening: &Progress, run, told, stop| {
            crate::child_spawns::settle();
            let clock = Up {
                run,
                told,
                reads: AtomicU64::new(0),
                stop,
            };
            let given = ClockStart {
                timeout: Duration::from_secs(2),
                ..ClockStart::DEFAULT
            };
            bootstrap_bound(
                opening,
                &dir.join("store.sqlite"),
                Arc::new(clock),
                false,
                None,
                false,
                StorageMode::Durable,
                limits(STORED_BYTES).into(),
                ClockWait {
                    given,
                    events: Some(&events),
                },
            )
        };
        let start = |run, told| {
            let (_store, boot) = open(&Progress::default(), run, told, None).unwrap();
            boot.clock_anchor.reading.tick / SECOND
        };
        assert_eq!(start(1, true), 0, "a new store");
        let stop = Arc::new(AtomicBool::new(false));
        let opening = Progress::until(Arc::clone(&stop));
        let refused = open(&opening, 2, false, Some((1, stop)));
        assert_eq!(refused.err().unwrap().code, "startup_cancelled");
        for (run, told, waited) in [
            (3, false, 2),
            (4, false, 0),
            (5, true, 0),
            (6, true, 0),
            (6, false, 0),
        ] {
            assert_eq!(start(run, told), waited, "run {run}");
        }
        let said: Vec<_> = events
            .filed_for_test(&journal)
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .map(|event| (event["kind"].clone(), event["details"]["code"].clone()))
            .filter(|(kind, _)| kind.as_str().unwrap().starts_with("session_clock"))
            .collect();
        let not_counted = |code| (json!("session_clock_stop_not_counted"), json!(code));
        let waits = (json!("session_clock_wait"), serde_json::Value::Null);
        assert_eq!(
            said,
            [
                waits.clone(),
                waits,
                not_counted("clock_not_known"),
                not_counted("neither_clock_known"),
                not_counted("last_clock_not_known"),
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The files of `dir`, with their bytes.
    fn files(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        let paths = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
        paths
            .filter(|path| path.is_file())
            .map(|path| (path.clone(), std::fs::read(path).unwrap()))
            .collect()
    }

    /// A stop asked for at any step of a start that takes the log in: the
    /// start ends as stopped or goes on, and the next one finds everything.
    /// A log that `log` mode refuses is refused in its words in these modes,
    /// beside a stop too.
    #[test]
    fn a_stop_while_the_log_is_taken_in_loses_nothing() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-stopped-take-in-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let open = |opening: &Progress, storage_mode| {
            crate::child_spawns::settle();
            let limits = limits(STORED_BYTES).into();
            let (clock, wait) = (Arc::new(SystemClock::new().unwrap()), ClockWait::NONE);
            bootstrap_bound(
                opening,
                &path,
                clock,
                false,
                None,
                false,
                storage_mode,
                limits,
                wait,
            )
        };
        let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened().get();
        // The epoch of this run is in its log alone.
        let (store, _) = open(&Progress::default(), StorageMode::Log).unwrap();
        let first = last_opened(&store);
        drop(store);
        let left = files(&dir);
        let restore = |left: &std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>| {
            for path in files(&dir).keys() {
                std::fs::remove_file(path).unwrap();
            }
            for (path, bytes) in left {
                std::fs::write(path, bytes).unwrap();
            }
        };
        let snapshot_interval = Some(Duration::from_secs(3600));
        let volatile = StorageMode::Volatile { snapshot_interval };
        let mut refusals = Vec::new();
        for storage_mode in [StorageMode::Log, StorageMode::Durable, volatile] {
            restore(&left);
            let whole = Progress::default();
            drop(open(&whole, storage_mode).unwrap());
            let mut stopped = 0;
            let apart = usize::try_from(whole.steps() / 40).unwrap() + 1;
            for step in (0..=whole.steps()).step_by(apart) {
                restore(&left);
                let stop = Arc::new(AtomicBool::new(step == 0));
                let opening = Progress::until(Arc::clone(&stop));
                let done = AtomicBool::new(false);
                let opened = std::thread::scope(|scope| {
                    scope.spawn(|| {
                        while opening.steps() < step && !done.load(Ordering::Relaxed) {
                            std::hint::spin_loop();
                        }
                        stop.store(true, Ordering::Relaxed);
                    });
                    let opened = open(&opening, storage_mode);
                    done.store(true, Ordering::Relaxed);
                    opened.map(|(store, _)| last_opened(&store))
                });
                match opened {
                    Ok(epoch) => assert_eq!(epoch, first + 1),
                    Err(refused) => {
                        assert_eq!(refused.code, "startup_cancelled");
                        stopped += 1;
                        let (store, _) = open(&Progress::default(), storage_mode).unwrap();
                        // The stopped run may have opened its own just before.
                        assert!(last_opened(&store) > first, "stopped at {step}");
                    }
                }
            }
            assert!(stopped > 0);

            // Of a format that this version does not read.
            let mut other = left.clone();
            other.get_mut(&dir.join("store.sqlite.mlog")).unwrap()[4..6].copy_from_slice(&[0, 99]);
            restore(&other);
            let refused = open(&Progress::default(), storage_mode).err().unwrap();
            assert_eq!(refused.code, "store_format_unsupported");
            let stop = Progress::until(Arc::new(AtomicBool::new(true)));
            let beside_a_stop = open(&stop, storage_mode).err().unwrap();
            refusals.push([refused.fields(), beside_a_stop.fields()]);
            assert!(files(&dir) == other, "a file changed");
        }
        assert_eq!(refusals[1], refusals[0]);
        assert_eq!(refusals[2], refusals[0]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run in `log` mode that lives when another one looks at its log, and
    /// is killed before that one has the lock of the store: the start is
    /// refused, changes no file and says what to do. The next one finds
    /// everything.
    #[test]
    fn a_log_written_after_it_was_looked_at_refuses_the_start() {
        let snapshot_interval = Some(Duration::from_secs(3600));
        let volatile = StorageMode::Volatile { snapshot_interval };
        for (mode, storage_mode) in [("durable", StorageMode::Durable), ("volatile", volatile)] {
            let dir = std::env::temp_dir().join(format!(
                "mqttiumd-late-log-{mode}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("store.sqlite");
            let limits = RunLimits::from(limits(STORED_BYTES));
            let open = |storage_mode| {
                crate::child_spawns::settle();
                let opened = bootstrap_bound(
                    &Progress::default(),
                    &path,
                    Arc::new(SystemClock::new().unwrap()),
                    false,
                    None,
                    false,
                    storage_mode,
                    limits,
                    ClockWait::NONE,
                );
                opened.unwrap().0
            };
            let last_opened = |store: &StoreBackend| store.ledger().unwrap().last_opened();
            // The epoch of this run is in its log alone.
            let first = last_opened(&open(StorageMode::Log));
            let before = files(&dir);
            crate::child_spawns::settle();
            let refused = if mode == "durable" {
                open_durable(&path, limits, None).err()
            } else {
                let incarnation = StoreIncarnation::new(1);
                mqttiumd_store_volatile::VolatileHandle::open_or_create(
                    &path,
                    incarnation,
                    limits,
                    None,
                    false,
                )
                .map_err(database_open_error)
                .err()
            };
            let refused = refused.expect("the log holds more");
            assert_eq!(refused.code, "store_log_not_in_image", "{mode}");
            let recovery = ("recovery", "start the broker again".to_owned());
            assert_eq!(refused.names, [recovery], "{mode}");
            assert!(files(&dir) == before, "{mode}: a file changed");
            let next = last_opened(&open(storage_mode));
            assert_eq!(next.get(), first.get() + 1, "{mode}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A store that holds more than the budget calculated for this run starts,
    /// and its boot names each share it is over; the same budget written as an
    /// amount refuses it, unless it was the last one too.
    #[test]
    fn a_store_over_a_calculated_budget_starts_and_says_so() {
        use mqttiumd_contract::command::{Command, FrozenRecipe};
        use mqttiumd_contract::ids::OperationSeq;
        use mqttiumd_contract::session::SessionLifecycle;
        use mqttiumd_contract::will::WillSpec;
        let snapshot_interval = Some(Duration::from_secs(3600));
        for (mode, storage_mode) in [
            ("durable", StorageMode::Durable),
            ("log", StorageMode::Log),
            ("volatile", StorageMode::Volatile { snapshot_interval }),
        ] {
            let dir = std::env::temp_dir().join(format!(
                "mqttiumd-over-budget-{mode}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("store.sqlite");
            let open = |stored_bytes, calculated| {
                crate::child_spawns::settle();
                bootstrap_bound(
                    &Progress::default(),
                    &path,
                    Arc::new(SystemClock::new().unwrap()),
                    false,
                    None,
                    false,
                    storage_mode,
                    RunLimits {
                        limits: limits(stored_bytes),
                        calculated,
                    },
                    ClockWait::NONE,
                )
            };
            let (mut store, boot) = open(STORED_BYTES, true).unwrap();
            assert_eq!(boot.over_budget, [], "{mode}");
            let will = WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"status", MAX_TOPIC).unwrap(),
                payload: SharedBytes::copy_from(b"last", MAX_PAYLOAD).unwrap(),
            };
            let opened = store.apply(&Command {
                recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                    operation: OperationId::new(
                        boot.grant.incarnation(),
                        boot.grant.epoch(),
                        LogicalOwnerId::new(0),
                        OperationSeq::new(1),
                    ),
                    action: SessionAction::OpenWillAt {
                        owner: None,
                        client_id: SharedBytes::copy_from(b"sensor", MAX_CLIENT).unwrap(),
                        expected: None,
                        clean_start: false,
                        expiry: SessionExpiry::Never,
                        now: 0,
                        will: Some(will),
                    },
                }))
                .unwrap(),
                payload: None,
                digest: None,
            });
            assert!(opened.committed_now(), "{mode}");
            if let StoreBackend::Volatile { handle, .. } = &mut store {
                handle.save_snapshot().unwrap();
            }
            drop(store);

            let refused = open(2_000, false).err().expect("it holds more");
            assert_eq!(refused.code, "store_over_limit", "{mode}");
            // 1,280, the topic, the payload and the ClientID.
            let expected = [OverLimit {
                limit: "will_bytes",
                held: 1_280 + 6 + 4 + 6,
                allowed: 250,
            }];
            // The next starts find the limits of the first in the store.
            for calculated in [true, true, false] {
                let (mut store, boot) = open(2_000, calculated).unwrap();
                assert_eq!(boot.over_budget, expected, "{mode}");
                if let StoreBackend::Volatile { handle, .. } = &mut store {
                    handle.save_snapshot().unwrap();
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A store with an owner for each client, and one without, are two formats
    /// this build reads: started as the other, neither is an unknown one.
    #[test]
    fn a_store_of_the_other_access_mode_is_refused_as_such() {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-access-mode-{}-{}.sqlite",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let policy = mqttiumd_store_sqlite::StoragePolicy {
            fingerprint: [1; 32],
            owners: BTreeMap::from([(b"sensor".to_vec(), "alice".to_owned())]),
        };
        initialize_secured(&path, &policy).unwrap();
        let refused = bootstrap(&path).err().expect("it has owners");
        assert_eq!(refused.code, "security_policy_mismatch");
        let refused = |version| {
            database_open_error(mqttiumd_store_sqlite::OpenError::SchemaVersion(version)).code
        };
        assert_eq!(
            refused(mqttiumd_store_sqlite::SCHEMA_VERSION),
            "security_policy_mismatch"
        );
        assert_eq!(refused(14), "store_format_unsupported");
        std::fs::remove_file(&path).unwrap();
    }

    /// Numbers 18 and 19, with pinned certificates, had other columns: a store
    /// of either is refused by its number beside those this build reads, and
    /// left as it was.
    #[test]
    fn a_store_of_the_schema_before_is_refused_with_both_numbers() {
        let policy = mqttiumd_store_sqlite::StoragePolicy {
            fingerprint: [1; 32],
            owners: BTreeMap::from([(b"sensor".to_vec(), "alice".to_owned())]),
        };
        for (version, policy) in [(18_u32, None), (19, Some(&policy))] {
            let path = std::env::temp_dir().join(format!(
                "mqttiumd-schema-before-{}-{}.sqlite",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match policy {
                Some(policy) => initialize_secured(&path, policy).unwrap(),
                None => drop(create_store(&path, limits(STORED_BYTES), None).unwrap()),
            }
            // `PRAGMA user_version`: four bytes at 60 in the header of the file.
            let mut file = std::fs::read(&path).unwrap();
            file[60..64].copy_from_slice(&version.to_be_bytes());
            std::fs::write(&path, &file).unwrap();
            let refused = SqliteStore::open_under(&path, limits(STORED_BYTES), policy)
                .map_err(database_open_error)
                .expect_err("another schema");
            assert_eq!(refused.code, "store_format_unsupported");
            let names = [
                ("format", format!("schema {version}")),
                ("reads", "schema 22 or 23".to_owned()),
            ];
            assert_eq!(refused.names, names);
            assert_eq!(std::fs::read(&path).unwrap(), file, "schema {version}");
            std::fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn real_will_install_cancel_pending_and_read_barriers_are_correlated() {
        use mqttiumd_contract::command::{Command, FrozenRecipe};
        use mqttiumd_contract::ids::{OperationSeq, RunEpoch};
        use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
        use mqttiumd_contract::session::{SessionChange, SessionGuard, SessionLifecycle};
        use mqttiumd_contract::will::{WillSpec, WillState};
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-will-writer-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let (mut store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
        let events = Events::open(&dir.join("events.jsonl")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let hooks = Hooks::default();
        let mut state = BusinessState::default();
        let connection = ConnectionGeneration::new(7);
        let client = SharedBytes::copy_from(b"sensor", MAX_CLIENT).unwrap();
        let operation = |n| {
            OperationId::new(
                boot.grant.incarnation(),
                boot.grant.epoch(),
                LogicalOwnerId::new(0),
                OperationSeq::new(n),
            )
        };
        let effect = |n| EffectId {
            epoch: boot.grant.epoch(),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(n),
        };
        let lifecycle = |id, action| {
            OwnedEffect::new(
                effect(id),
                Effect::Persist {
                    command: Command {
                        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                            operation: operation(id),
                            action,
                        }))
                        .unwrap(),
                        payload: None,
                        digest: None,
                    },
                },
            )
        };
        let spec = WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(b"status", MAX_TOPIC).unwrap(),
            payload: SharedBytes::copy_from(b"SECRET-WILL", MAX_PAYLOAD).unwrap(),
        };
        let open = |spec| SessionAction::OpenWillAt {
            owner: None,
            client_id: client.clone(),
            expected: None,
            clean_start: false,
            expiry: SessionExpiry::OnDisconnect,
            now: 0,
            will: Some(spec),
        };
        let first = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                lifecycle(1, open(spec.clone())),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        let session = match first {
            ControlResponse::Lifecycle {
                operation: id,
                reply:
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                        SessionChange::Opened { session, .. },
                    ))),
                ..
            } if id == operation(1) => session,
            _ => panic!("real Will Open did not commit"),
        };
        let barrier = control_response(
            &mut store,
            ControlRequest::WillBarrier {
                connection,
                client: client.clone(),
            },
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(
            matches!(barrier,ControlResponse::WillBarrier {connection:c,result:Ok(true)} if c==connection),
            "installed Will must hold successor Open barrier"
        );
        let end = |guard, publish| SessionAction::EndWill {
            guard,
            expiry: SessionExpiry::OnDisconnect,
            observed_at: 1,
            publish,
        };
        let normal = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                lifecycle(
                    2,
                    end(
                        SessionGuard {
                            session,
                            opened_by: Some(operation(1)),
                        },
                        false,
                    ),
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(
            matches!(
                normal,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(SessionChange::Closed { .. })
                    )),
                    ..
                }
            ),
            "normal Will cancellation must commit with cleanup"
        );
        assert!(
            matches!(
                control_response(
                    &mut store,
                    ControlRequest::WillBarrier {
                        connection,
                        client: client.clone()
                    },
                    &events,
                    &hooks,
                    &cancel,
                    &mut state
                ),
                ControlResponse::WillBarrier {
                    result: Ok(false),
                    ..
                }
            ),
            "cancelled intention must release successor barrier"
        );
        let second = control_response(
            &mut store,
            ControlRequest::Lifecycle(lifecycle(3, open(spec)), crate::writer::ReplyPermit::none()),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        let next_session = match second {
            ControlResponse::Lifecycle {
                reply:
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                        SessionChange::Opened { session, .. },
                    ))),
                ..
            } => session,
            _ => panic!("second real Will Open did not commit"),
        };
        assert_ne!(
            session, next_session,
            "ClientID reuse must not reuse durable incarnation"
        );
        let _ = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                lifecycle(
                    4,
                    end(
                        SessionGuard {
                            session: next_session,
                            opened_by: Some(operation(3)),
                        },
                        true,
                    ),
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        let pending = business_response(
            &mut store,
            Request::Effect(OwnedEffect::new(
                effect(5),
                Effect::LoadWills {
                    after: None,
                    limit: 1,
                },
            )),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        let Response::Wills {
            effect: read,
            result: Ok(page),
        } = pending
        else {
            panic!("bounded pending Will read failed")
        };
        assert_eq!(read, effect(5));
        assert_eq!(page.items.len(), 1);
        let intent = &page.items.as_slice()[0];
        assert_eq!(intent.id, operation(3));
        assert_eq!(intent.state, WillState::Pending);
        assert_eq!(intent.session, next_session);
        assert!(
            !store
                .snapshot()
                .unwrap()
                .sessions
                .contains_key(&next_session),
            "pending Will must survive source expiry0"
        );
        // Old normal close cannot cancel the newer occurrence.
        let _ = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                lifecycle(
                    6,
                    end(
                        SessionGuard {
                            session,
                            opened_by: Some(operation(1)),
                        },
                        false,
                    ),
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert_eq!(
            store
                .read_wills(None, 1, ReadBudget::PAGE)
                .unwrap()
                .items
                .as_slice()[0]
                .id,
            operation(3)
        );
        assert!(matches!(
            control_response(
                &mut store,
                ControlRequest::WillBarrier { connection, client },
                &events,
                &hooks,
                &cancel,
                &mut state
            ),
            ControlResponse::WillBarrier {
                result: Ok(true),
                ..
            }
        ));
        let publication = mqttiumd_contract::ids::PublicationId::new(
            boot.grant.incarnation(),
            boot.grant.epoch(),
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::PublicationSeq::new(7),
        );
        let frozen = Command {
            recipe: FrozenRecipe::freeze(Recipe::WillPublication(
                mqttiumd_contract::will::WillPublication {
                    live_retain: None,
                    operation: operation(7),
                    will: operation(3),
                    publication,
                    route_revision: store.snapshot().unwrap().route_revision,
                    topic: intent.spec.topic.clone(),
                    payload: mqttiumd_contract::command::PayloadRef {
                        id: mqttiumd_contract::ids::PayloadId::new(
                            boot.grant.incarnation(),
                            boot.grant.epoch(),
                            LogicalOwnerId::new(0),
                            mqttiumd_contract::ids::PayloadSeq::new(7),
                        ),
                        length: PayloadBytes::new(intent.spec.payload.len() as u64),
                    },
                    costs: mqttiumd_contract::command::Costs {
                        payload_bytes: PayloadBytes::new(intent.spec.payload.len() as u64),
                        references: References::new(0),
                        exchange_slots: ExchangeSlots::new(0),
                        receipt_slots: ReceiptSlots::new(1),
                    },
                    targets: mqttiumd_contract::capacity::BoundedVec::with_capacity(0).unwrap(),
                },
            ))
            .unwrap(),
            payload: Some(intent.spec.payload.clone()),
            digest: None,
        };
        let admission = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                OwnedEffect::new(
                    effect(7),
                    Effect::Persist {
                        command: frozen.clone(),
                    },
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(
            matches!(admission,ControlResponse::Lifecycle {operation:id,reply:StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {will,publication:p})),..} if id==operation(7) && will==operation(3) && p==publication),
            "Will must admit through reserved control lane without source session"
        );
        assert!(
            store
                .read_wills(None, 1, ReadBudget::PAGE)
                .unwrap()
                .items
                .is_empty()
        );
        let resolved = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                OwnedEffect::new(
                    effect(8),
                    Effect::ResolveAndFence {
                        operation: operation(7),
                    },
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(
            matches!(resolved,ControlResponse::Lifecycle {reply:StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {will,publication:p})),..} if will==operation(3) && p==publication),
            "resolution must retain same admitted occurrence after intent removal"
        );
        let before = store.snapshot().unwrap();
        let duplicate = store.apply(&frozen);
        assert!(
            !duplicate.committed_now(),
            "same operation must never repeat Will mutation"
        );
        assert_eq!(
            store.snapshot().unwrap(),
            before,
            "repeated Will command must preserve exact durable state"
        );
        let diagnostics = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        assert!(
            !diagnostics.contains("SECRET-WILL"),
            "Will bytes must not enter product events"
        );
        assert!(diagnostics.contains("will_installed"));
        assert!(diagnostics.contains("will_decided"));
        assert_eq!(boot.grant.epoch(), RunEpoch::new(1));
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// An undecided answer of the durable store is written at the ops level
    /// with its cause and its operation: the first open undecided for a
    /// failing medium at once, the two of the group that follows within the
    /// bound counted. A committed open writes no such record.
    #[test]
    fn an_undecided_store_answer_is_written_at_the_ops_level_with_its_cause() {
        use crate::events::Level;
        use mqttiumd_contract::command::{Command, FrozenRecipe};
        use mqttiumd_contract::ids::{LogicalOwnerId, OperationSeq};
        use mqttiumd_contract::outcome::StoreOutcome;
        use mqttiumd_contract::session::SessionLifecycle;
        use mqttiumd_store_api::Durability;
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-undecided-writer-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let (mut store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
        let path = dir.join("events.jsonl");
        let events = Events::open_at(&path, Level::Ops).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let hooks = Hooks::default();
        let mut state = BusinessState::default();
        let operation_of = |n| {
            OperationId::new(
                boot.grant.incarnation(),
                boot.grant.epoch(),
                LogicalOwnerId::new(0),
                OperationSeq::new(n),
            )
        };
        let effect = |n| EffectId {
            epoch: boot.grant.epoch(),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(n),
        };
        let open = |n: u64, client: &[u8]| Command {
            recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                operation: operation_of(n),
                action: SessionAction::OpenWillAt {
                    owner: None,
                    client_id: SharedBytes::copy_from(client, MAX_CLIENT).unwrap(),
                    expected: None,
                    clean_start: true,
                    expiry: SessionExpiry::OnDisconnect,
                    now: 0,
                    will: None,
                },
            }))
            .unwrap(),
            payload: None,
            digest: None,
        };
        let medium = |store: &mut StoreBackend, durability| match store {
            StoreBackend::Durable(sqlite) => sqlite.set_durability(durability),
            _ => panic!("the durable store"),
        };

        medium(&mut store, Durability::Failing);
        let alone = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                OwnedEffect::new(
                    effect(1),
                    Effect::Persist {
                        command: open(1, b"alone"),
                    },
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(matches!(
            alone,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                ..
            }
        ));
        let mut session = SessionCommands {
            commands: vec![
                (effect(2), open(2, b"first")),
                (effect(3), open(3, b"second")),
            ],
            ..SessionCommands::default()
        };
        let wake = crate::wake::Wake::new();
        let ((_tx, rx), (_ctx, crx)) = owner_request_lanes(1, 1, &wake, &wake);
        let (rtx, _rrx) = crate::wake::bounded_with_space(1, &wake);
        let (cctx, _ccrx) = crate::wake::bounded_with_space(1, &wake);
        let mut lanes = [OwnerLane::new(rx, rtx, crx, cctx, wake)];
        commit_pass(
            &mut store,
            &mut Refusals::default(),
            &mut session,
            &[],
            &events,
            &cancel,
            &mut lanes,
        );
        let out = &lanes[0].pending_control;
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|reply| matches!(
            reply,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                ..
            }
        )));

        medium(&mut store, Durability::Available);
        let healthy = control_response(
            &mut store,
            ControlRequest::Lifecycle(
                OwnedEffect::new(
                    effect(4),
                    Effect::Persist {
                        command: open(4, b"healthy"),
                    },
                ),
                crate::writer::ReplyPermit::none(),
            ),
            &events,
            &hooks,
            &cancel,
            &mut state,
        );
        assert!(matches!(
            healthy,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                ..
            }
        ));
        assert!(!cancel.load(Ordering::Relaxed));
        events.flush_tallies().unwrap();
        assert!(!events.lost_records());

        let rows: Vec<serde_json::Value> = events
            .filed_for_test(&path)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let undecided: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|row| row["kind"] == "store_result_undecided")
            .collect();
        assert_eq!(undecided.len(), 1, "the first answer only: {undecided:?}");
        let row = undecided[0];
        assert_eq!(row["operation"], operation(operation_of(1)));
        assert_eq!(row["command_kind"], "SessionOpen");
        assert_eq!(row["details"]["cause"], "failing_medium");
        assert_eq!(row["details"]["group"], false);
        assert_eq!(row["details"]["attempt_may_have_committed"], false);
        assert_eq!(row["details"].get("wrote"), None);
        assert_eq!(row["details"]["suppressed"], "0");
        let counters = rows
            .iter()
            .rev()
            .find(|row| row["kind"] == "counters")
            .expect("the counts of the interval");
        assert_eq!(
            counters["details"]["counts"]["store_result_undecided_suppressed"], "2",
            "both opens of the group counted"
        );
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A store, an ops-level event file and the commands of the tests of
    /// undecided records below.
    struct Undecided {
        dir: PathBuf,
        store: StoreBackend,
        events: Events,
        path: PathBuf,
        cancel: Arc<AtomicBool>,
        state: BusinessState,
        grant: (StoreIncarnation, mqttiumd_contract::ids::RunEpoch),
    }

    impl Undecided {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "mqttiumd-undecided-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let (store, boot) = bootstrap(&dir.join("store.sqlite")).unwrap();
            let path = dir.join("events.jsonl");
            let events = Events::open_at(&path, crate::events::Level::Ops).unwrap();
            Self {
                dir,
                store,
                events,
                path,
                cancel: Arc::new(AtomicBool::new(false)),
                state: BusinessState::default(),
                grant: (boot.grant.incarnation(), boot.grant.epoch()),
            }
        }

        fn operation(&self, n: u64) -> OperationId {
            OperationId::new(
                self.grant.0,
                self.grant.1,
                LogicalOwnerId::new(0),
                mqttiumd_contract::ids::OperationSeq::new(n),
            )
        }

        fn request(&self, n: u64, effect: Effect) -> ControlRequest {
            let id = EffectId {
                epoch: self.grant.1,
                owner: LogicalOwnerId::new(0),
                sequence: EffectSeq::new(n),
            };
            ControlRequest::Lifecycle(
                OwnedEffect::new(id, effect),
                crate::writer::ReplyPermit::none(),
            )
        }

        fn open(&self, n: u64) -> ControlRequest {
            use mqttiumd_contract::command::{Command, FrozenRecipe};
            use mqttiumd_contract::session::SessionLifecycle;
            let client = format!("client-{n}");
            let command = Command {
                recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                    operation: self.operation(n),
                    action: SessionAction::OpenWillAt {
                        owner: None,
                        client_id: SharedBytes::copy_from(client.as_bytes(), MAX_CLIENT).unwrap(),
                        expected: None,
                        clean_start: true,
                        expiry: SessionExpiry::OnDisconnect,
                        now: 0,
                        will: None,
                    },
                }))
                .unwrap(),
                payload: None,
                digest: None,
            };
            self.request(n, Effect::Persist { command })
        }

        fn resolve(&self, n: u64) -> ControlRequest {
            let operation = self.operation(n);
            self.request(100 + n, Effect::ResolveAndFence { operation })
        }

        fn answer(&mut self, request: ControlRequest, hooks: &Hooks) -> StoreReply {
            let response = control_response(
                &mut self.store,
                request,
                &self.events,
                hooks,
                &self.cancel,
                &mut self.state,
            );
            let ControlResponse::Lifecycle { reply, .. } = response else {
                panic!("a lifecycle answer");
            };
            reply
        }

        fn failing(&mut self, failing: bool) {
            let StoreBackend::Durable(sqlite) = &mut self.store else {
                panic!("the durable store");
            };
            sqlite.set_durability(if failing {
                mqttiumd_store_api::Durability::Failing
            } else {
                mqttiumd_store_api::Durability::Available
            });
        }

        /// The `store_result_undecided` records and the `counters` record
        /// written last.
        fn records(&self) -> (Vec<serde_json::Value>, Option<serde_json::Value>) {
            self.events.flush_tallies().unwrap();
            assert!(!self.events.lost_records());
            assert!(!self.cancel.load(Ordering::Relaxed));
            let rows: Vec<serde_json::Value> = self
                .events
                .filed_for_test(&self.path)
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let counters = rows
                .iter()
                .rev()
                .find(|row| row["kind"] == "counters")
                .cloned();
            let undecided = rows
                .into_iter()
                .filter(|row| row["kind"] == "store_result_undecided")
                .collect();
            (undecided, counters)
        }
    }

    impl Drop for Undecided {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    const UNDECIDED: StoreReply =
        StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);

    /// A resolution the store leaves undecided is recorded at the ops
    /// level under the finite kind `Resolve`, bounded like every other
    /// undecided answer: a storm of resolutions on a failing medium writes
    /// one record and counts the others.
    #[test]
    fn an_undecided_resolution_is_recorded_under_its_own_bounded_kind() {
        let mut t = Undecided::new("resolve");
        let hooks = Hooks::default();
        t.failing(true);
        for n in 1..=3 {
            assert_eq!(t.answer(t.open(n), &hooks), UNDECIDED);
        }
        for n in 1..=3 {
            assert_eq!(t.answer(t.resolve(n), &hooks), UNDECIDED);
        }
        t.failing(false);
        let fenced = t.answer(t.resolve(1), &hooks);
        assert_eq!(
            fenced,
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::RejectedCertain(
                mqttiumd_contract::outcome::RejectReason::Fenced
            ))
        );
        let (rows, counters) = t.records();
        let resolve: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|row| row["command_kind"] == "Resolve")
            .collect();
        assert_eq!(resolve.len(), 1, "the first resolution only: {rows:?}");
        let row = resolve[0];
        assert_eq!(row["operation"], operation(t.operation(1)));
        assert_eq!(row["details"]["cause"], "resolution_undecided");
        assert_eq!(row["details"]["attempt_may_have_committed"], true);
        assert_eq!(row["details"]["suppressed"], "0");
        let opens: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|row| row["command_kind"] == "SessionOpen")
            .collect();
        assert_eq!(opens.len(), 1, "{rows:?}");
        assert_eq!(opens[0]["details"]["attempt_may_have_committed"], false);
        assert_eq!(
            counters.expect("the counts of the interval")["details"]["counts"]["store_result_undecided_suppressed"],
            "4",
            "two opens and two resolutions counted"
        );
    }

    /// A test hook that withholds a committed answer records that the
    /// attempt may have committed: it did.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_withheld_answer_says_its_attempt_may_have_committed() {
        let mut t = Undecided::new("withheld");
        let hooks = Hooks {
            directory: Some(t.dir.clone()),
            pause: Vec::new(),
        };
        std::fs::write(t.dir.join("hold-session-open-result"), b"").unwrap();
        assert_eq!(t.answer(t.open(1), &hooks), UNDECIDED);
        assert_eq!(t.answer(t.resolve(1), &hooks), UNDECIDED);
        let (rows, _) = t.records();
        assert_eq!(rows.len(), 2, "{rows:?}");
        for (row, kind) in rows.iter().zip(["SessionOpen", "Resolve"]) {
            assert_eq!(row["command_kind"], kind);
            assert_eq!(row["operation"], operation(t.operation(1)));
            assert_eq!(row["details"]["cause"], "answer_withheld");
            assert_eq!(row["details"]["attempt_may_have_committed"], true);
        }
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn retired_probe_respects_the_entire_reserved_replay_range() {
        use mqttiumd_contract::ids::{
            LogicalOwnerId, OperationSeq, PublicationId, PublicationSeq, RunEpoch,
        };
        let recipe =
            Recipe::ReplaySubscriptions(mqttiumd_contract::retained::ReplaySubscriptions {
                update: mqttiumd_contract::command::UpdateSubscriptions {
                    operation: OperationId::new(
                        StoreIncarnation::new(1),
                        RunEpoch::new(2),
                        LogicalOwnerId::new(0),
                        OperationSeq::new(3),
                    ),
                    session: SessionId::new(1),
                    session_revision: Revision::new(1),
                    route_revision: Revision::new(1),
                    changes: mqttiumd_contract::capacity::BoundedVec::with_capacity(0).unwrap(),
                },
                first_publication: PublicationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(2),
                    LogicalOwnerId::new(0),
                    PublicationSeq::new(1000),
                ),
            });
        assert_eq!(
            recipe_identity_highwater(&recipe).unwrap(),
            (
                1000 + mqttiumd_contract::retained::MAX_REPLAYS as u64 - 1,
                0
            ),
            "retired_probe_reused_reserved_replay_identity"
        );
    }

    #[test]
    fn bootstrap_retains_fixed_deadline_across_process_anchors_and_domain_change() {
        use crate::session_time::testing::FakeClock;
        use mqttiumd_contract::command::{Command, FrozenRecipe};
        use mqttiumd_contract::ids::OperationSeq;
        use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
        use mqttiumd_contract::session::{SessionChange, SessionGuard, SessionLifecycle};
        const SECOND: u64 = 1_000_000_000;
        const CIVIL: u64 = 1_800_000_000 * SECOND;
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-clock-bootstrap-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let db = path.join("store.sqlite");
        let reading = |domain, tick, civil| SessionClockReading {
            domain: [domain; 32],
            tick,
            civil: CIVIL + civil,
        };
        let clock = Arc::new(FakeClock::new(reading(1, 100, 0)));
        let (mut store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
        assert_eq!(boot.clock_anchor.logical, 0);
        assert_eq!(
            store.snapshot().unwrap().session_clock,
            Some(boot.clock_anchor)
        );
        let operation = |sequence| {
            OperationId::new(
                boot.grant.incarnation(),
                boot.grant.epoch(),
                LogicalOwnerId::new(0),
                OperationSeq::new(sequence),
            )
        };
        let apply = |store: &mut StoreBackend, sequence, action| {
            store
                .apply(&Command {
                    recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                        operation: operation(sequence),
                        action,
                    }))
                    .unwrap(),
                    payload: None,
                    digest: None,
                })
                .reply()
        };
        let open = operation(1);
        let reply = apply(
            &mut store,
            1,
            SessionAction::OpenAt {
                client_id: SharedBytes::copy_from(b"fixed-deadline", MAX_CLIENT).unwrap(),
                expected: None,
                clean_start: false,
                expiry: SessionExpiry::After(10),
                now: 0,
            },
        );
        let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Opened { session, .. },
        ))) = reply
        else {
            panic!("real finite Open commit: {reply:?}")
        };
        let guard = SessionGuard {
            session,
            opened_by: Some(open),
        };
        clock.set(reading(1, 100 + 2 * SECOND, 0));
        let reply = apply(
            &mut store,
            2,
            SessionAction::Detach {
                guard,
                expiry: SessionExpiry::After(10),
                observed_at: 2 * SECOND,
            },
        );
        let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Detached { detached, .. },
        ))) = reply
        else {
            panic!("real Detach commit: {reply:?}")
        };
        assert_eq!(detached.deadline, Some(12 * SECOND));
        drop(store);
        for seconds in [4, 8] {
            // The civil clock says nothing here: the monotonic one is the same.
            clock.set(reading(1, 100 + seconds * SECOND, 50 * SECOND));
            let (store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
            assert_eq!(boot.clock_anchor.logical, seconds * SECOND);
            assert_eq!(
                store.snapshot().unwrap().sessions[&session].detached,
                Some(detached),
                "same-domain restart must not rearm the TTL"
            );
        }
        // The machine starts again: its tick says nothing, and its civil
        // clock three seconds more than at the anchor.
        clock.set(reading(2, 100 * SECOND, 53 * SECOND));
        let (store, boot) = bootstrap_with_clock(&db, clock.clone()).unwrap();
        assert_eq!(boot.clock_anchor.logical, 11 * SECOND);
        assert_eq!(
            store.snapshot().unwrap().sessions[&session].detached,
            Some(detached)
        );
        drop(store);
        clock.set(reading(2, 101 * SECOND, 0));
        let (store, boot) = bootstrap_with_clock(&db, clock).unwrap();
        assert_eq!(boot.clock_anchor.logical, 12 * SECOND);
        assert!(
            store.snapshot().unwrap().sessions.is_empty(),
            "exact deadline at startup must expire the durable offline occurrence"
        );
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn reserved_collection_and_lifecycle_progress_while_ordinary_replies_are_unread() {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-control-lane-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let db = path.join("store.sqlite");
        let events = Events::open(&path.join("events.jsonl")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let mut writer =
            Writer::spawn(db.clone(), events, Hooks::default(), cancel.clone()).unwrap();
        let boot = writer
            .boot
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        let origin = ReceiptOrigin {
            incarnation: boot.grant.incarnation(),
            epoch: boot.grant.epoch(),
            owner: LogicalOwnerId::new(0),
        };
        // Exactly 64 ordinary reply slots are left unread. The 65th command
        // still has a real durable session effect, so an independent snapshot
        // establishes the worker reached the blocked reply, rather than merely
        // assuming it did from elapsed time.
        for request in 1..=65 {
            writer
                .sender
                .send(Request::Session {
                    request,
                    client: SharedBytes::copy_from(
                        format!("lane-{request}").as_bytes(),
                        MAX_CLIENT,
                    )
                    .unwrap(),
                })
                .unwrap();
        }
        // 65 durable commits: a loaded runner may take seconds. The wait
        // ends as soon as they are visible.
        let deadline = Instant::now() + Duration::from_secs(30);
        while SqliteStore::inspect(&db).unwrap().sessions.len() != 65 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        let established = SqliteStore::inspect(&db).unwrap().sessions.len() == 65;
        let collection = ReceiptCollection {
            closure: ReceiptClosure::empty(origin),
            limit: 128,
        };
        let effect = EffectId {
            epoch: origin.epoch,
            owner: origin.owner,
            sequence: EffectSeq::new(1),
        };
        writer
            .control_sender
            .send(ControlRequest::Collect {
                effect,
                collection,
                permit: crate::writer::ReplyPermit::none(),
            })
            .unwrap();
        let reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
        let clock_reading = boot.clock.host().read().unwrap();
        writer
            .control_sender
            .send(ControlRequest::ClockCheckpoint {
                expected: boot.clock_anchor,
                reading: clock_reading,
            })
            .unwrap();
        let checkpoint_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
        let operation = OperationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            mqttiumd_contract::ids::OperationSeq::new(1),
        );
        let lifecycle_effect = EffectId {
            sequence: EffectSeq::new(2),
            ..effect
        };
        let command = mqttiumd_contract::command::Command {
            recipe: mqttiumd_contract::command::FrozenRecipe::freeze(Recipe::SessionLifecycle(
                mqttiumd_contract::session::SessionLifecycle {
                    operation,
                    action: SessionAction::Open {
                        client_id: SharedBytes::copy_from(b"reserved-lifecycle", MAX_CLIENT)
                            .unwrap(),
                        expected: None,
                        clean_start: false,
                        expiry: SessionExpiry::OnDisconnect,
                    },
                },
            ))
            .unwrap(),
            payload: None,
            digest: None,
        };
        writer
            .control_sender
            .send(ControlRequest::Lifecycle(
                OwnedEffect::new(lifecycle_effect, Effect::Persist { command }),
                crate::writer::ReplyPermit::none(),
            ))
            .unwrap();
        let lifecycle_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
        let lifecycle_visible = SqliteStore::inspect(&db).unwrap().sessions.len() == 66;
        let resolution_effect = EffectId {
            sequence: EffectSeq::new(3),
            ..effect
        };
        writer
            .control_sender
            .send(ControlRequest::Lifecycle(
                OwnedEffect::new(resolution_effect, Effect::ResolveAndFence { operation }),
                crate::writer::ReplyPermit::none(),
            ))
            .unwrap();
        let resolution_reply = writer.control_receiver.recv_timeout(Duration::from_secs(2));
        let session = SqliteStore::inspect(&db)
            .unwrap()
            .sessions
            .into_iter()
            .find(|(_, value)| value.client_id == b"reserved-lifecycle")
            .map(|(id, _)| id);
        let close_operation = OperationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            mqttiumd_contract::ids::OperationSeq::new(2),
        );
        let close_effect = EffectId {
            sequence: EffectSeq::new(4),
            ..effect
        };
        let close_reply = session.map(|session| {
            let recipe = Recipe::SessionLifecycle(mqttiumd_contract::session::SessionLifecycle {
                operation: close_operation,
                action: SessionAction::Close {
                    guard: mqttiumd_contract::session::SessionGuard {
                        session,
                        opened_by: Some(operation),
                    },
                    reason: mqttiumd_contract::session::SessionEndReason::Disconnect,
                },
            });
            writer
                .control_sender
                .send(ControlRequest::Lifecycle(
                    OwnedEffect::new(
                        close_effect,
                        Effect::Persist {
                            command: mqttiumd_contract::command::Command {
                                recipe: mqttiumd_contract::command::FrozenRecipe::freeze(recipe)
                                    .unwrap(),
                                payload: None,
                                digest: None,
                            },
                        },
                    ),
                    crate::writer::ReplyPermit::none(),
                ))
                .unwrap();
            writer.control_receiver.recv_timeout(Duration::from_secs(2))
        });
        let close_visible = SqliteStore::inspect(&db).unwrap().sessions.len() == 65;
        // Cleanup before asserting: even the original blocked implementation
        // must release its writer and terminate when the semantic test fails.
        cancel.store(true, Ordering::Relaxed);
        while writer.receiver.try_recv().is_ok() {}
        writer.sender.send(Request::Stop).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !writer.is_finished() && Instant::now() < deadline {
            while writer.receiver.try_recv().is_ok() {}
            while writer.control_receiver.try_recv().is_ok() {}
            thread::sleep(Duration::from_millis(1));
        }
        writer.join_finished().unwrap();
        let _ = std::fs::remove_dir_all(path);
        assert!(
            established,
            "all65 ordinary commands actually completed while their replies stayed unread"
        );
        assert!(
            matches!(reply,Ok(ControlResponse::Collected { effect:e,collection:c,result:Ok(ReceiptCollectionReply::Applied { removed:0,.. }), .. }) if e==effect && c==collection),
            "reserved maintenance must reply even when the ordinary result lane is demonstrably full"
        );
        assert!(
            matches!(checkpoint_reply, Ok(ControlResponse::ClockCheckpoint { expected, reading, result: Ok(anchor) })
                if expected == boot.clock_anchor && reading == clock_reading && anchor.reading == clock_reading),
            "one correlated clock checkpoint must progress despite a full ordinary reply lane"
        );
        assert!(
            lifecycle_visible,
            "reserved lifecycle command must actually commit"
        );
        assert!(
            matches!(lifecycle_reply,
                Ok(ControlResponse::Lifecycle { effect, operation: returned, reply: StoreReply::Outcome(
                    mqttiumd_contract::outcome::StoreOutcome::Committed(mqttiumd_contract::outcome::CommitFacts::SessionLifecycle(
                        mqttiumd_contract::session::SessionChange::Opened { expiry: SessionExpiry::OnDisconnect, .. }
                    ))
                ), .. }) if effect == lifecycle_effect && returned == operation
            ),
            "reserved lifecycle must correlate its committed result while all ordinary results remain unread"
        );
        assert!(
            matches!(resolution_reply,
            Ok(ControlResponse::Lifecycle {effect, operation: returned, reply: StoreReply::Outcome(
                mqttiumd_contract::outcome::StoreOutcome::Committed(_)), ..})
                if effect == resolution_effect && returned == operation),
            "same-operation resolution must progress in the reserved lane"
        );
        assert!(
            close_visible,
            "known close must reclaim its durable session under ordinary reply saturation"
        );
        assert!(
            matches!(close_reply,
            Some(Ok(ControlResponse::Lifecycle {effect, operation: returned, reply: StoreReply::Outcome(
                mqttiumd_contract::outcome::StoreOutcome::Committed(mqttiumd_contract::outcome::CommitFacts::SessionLifecycle(
                    mqttiumd_contract::session::SessionChange::Closed { .. }))), .. }))
                if effect == close_effect && returned == close_operation),
            "reserved close must return its own committed result"
        );
    }
    /// The reserved lane does not wait for the business lane: control
    /// requests queued while an ordinary command commits are all answered
    /// before the worker serves the next ordinary command.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn queued_control_requests_are_answered_before_the_next_ordinary_command() {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-control-drain-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let directory = path.join("hooks");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("hold-ordinary"), b"").unwrap();
        let events = Events::open(&path.join("events.jsonl")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let hooks = Hooks {
            directory: Some(directory.clone()),
            pause: Vec::new(),
        };
        let mut writer =
            Writer::spawn(path.join("store.sqlite"), events, hooks, cancel.clone()).unwrap();
        writer
            .boot
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        let session = |request: u64| Request::Session {
            request,
            client: SharedBytes::copy_from(format!("ordinary-{request}").as_bytes(), MAX_CLIENT)
                .unwrap(),
        };
        // The first ordinary command is held before it commits.
        writer.sender.send(session(1)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !directory.join("held-ordinary").exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let held = directory.join("held-ordinary").exists();
        // Three control requests and a second ordinary command wait behind it.
        for connection in 1..=3 {
            writer
                .control_sender
                .send(ControlRequest::WillBarrier {
                    connection: ConnectionGeneration::new(connection),
                    client: SharedBytes::copy_from(
                        format!("client-{connection}").as_bytes(),
                        MAX_CLIENT,
                    )
                    .unwrap(),
                })
                .unwrap();
        }
        writer.sender.send(session(2)).unwrap();
        // The first command commits; the second is held in its turn.
        std::fs::write(directory.join("release-ordinary"), b"").unwrap();
        let mut answered = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while answered.len() < 3 && Instant::now() < deadline {
            if let Ok(ControlResponse::WillBarrier { connection, .. }) = writer
                .control_receiver
                .recv_timeout(Duration::from_millis(50))
            {
                answered.push(connection.get());
            }
        }
        // Cleanup before asserting: the worker is released either way.
        let _ = std::fs::remove_file(directory.join("hold-ordinary"));
        cancel.store(true, Ordering::Relaxed);
        writer.sender.send(Request::Stop).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !writer.is_finished() && Instant::now() < deadline {
            while writer.receiver.try_recv().is_ok() {}
            while writer.control_receiver.try_recv().is_ok() {}
            thread::sleep(Duration::from_millis(1));
        }
        writer.join_finished().unwrap();
        let _ = std::fs::remove_dir_all(path);
        assert!(held, "the first ordinary command was never held");
        assert_eq!(
            answered,
            vec![1, 2, 3],
            "control requests queued during an ordinary commit waited for the next one"
        );
    }
    #[test]
    fn collection_observation_reports_actual_absolute_frontier_after_reordered_request() {
        use mqttiumd_contract::ids::OperationSeq;
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-absolute-closure-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let events = Events::open(&path.join("events.jsonl")).unwrap();
        let (mut store, boot) = bootstrap(&path.join("store.sqlite")).unwrap();
        let origin = ReceiptOrigin {
            incarnation: boot.grant.incarnation(),
            epoch: boot.grant.epoch(),
            owner: LogicalOwnerId::new(0),
        };
        let empty = ReceiptClosure::empty(origin);
        assert!(matches!(
            store.collect_receipts(ReceiptCollection {
                closure: empty,
                limit: 128
            }),
            Ok(ReceiptCollectionReply::Applied { .. })
        ));
        for sequence in 1..=64 {
            let _ = store.resolve_and_fence(OperationId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                OperationSeq::new(sequence),
            ));
        }
        let closed = ReceiptClosure {
            through: OperationSeq::new(64),
            ..empty
        };
        assert!(matches!(
            store.collect_receipts(ReceiptCollection {
                closure: closed,
                limit: 128
            }),
            Ok(ReceiptCollectionReply::Applied { .. })
        ));
        let request = ReceiptCollection {
            closure: ReceiptClosure {
                through: OperationSeq::new(32),
                ..empty
            },
            limit: 128,
        };
        let effect = EffectId {
            epoch: origin.epoch,
            owner: origin.owner,
            sequence: EffectSeq::new(1),
        };
        let response = control_response(
            &mut store,
            ControlRequest::Collect {
                effect,
                collection: request,
                permit: crate::writer::ReplyPermit::none(),
            },
            &events,
            &Hooks::default(),
            &Arc::new(AtomicBool::new(false)),
            &mut BusinessState::default(),
        );
        assert!(
            matches!(response,ControlResponse::Collected {result:Ok(ReceiptCollectionReply::Applied {closure,..}),..} if closure==closed)
        );
        let text = std::fs::read_to_string(path.join("events.jsonl")).unwrap();
        let event: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(event["details"]["through"], "32");
        assert_eq!(
            event["details"]["returned_through"], "64",
            "observation must preserve returned absolute knowledge rather than relabel the old request"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn multi_owner_writer_routes_replies_and_collects_receipts_independently() {
        use mqttiumd_contract::capacity::BoundedVec;
        use mqttiumd_contract::command::{
            AdmitPublication, Command, Costs, DeliveryCause, FinishDelivery, FrozenRecipe,
            InlineClaim, MultiClaimedPublication, PayloadRef, Source, Target, TargetVec,
        };
        use mqttiumd_contract::ids::{
            DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, OperationSeq,
            OutboundPacketId, PayloadId, PayloadSeq, PublicationId, PublicationSeq, RequestId,
            RequestSeq,
        };
        use mqttiumd_contract::outcome::{CommitFacts, StoreOutcome};
        use mqttiumd_contract::packet::Qos;
        use mqttiumd_contract::pubsub::WORK_PAGE_LIMIT;
        use std::num::{NonZeroU32, NonZeroUsize};

        for mode in [
            StorageMode::Volatile {
                snapshot_interval: None,
            },
            StorageMode::Log,
            StorageMode::Durable,
        ] {
            let path = std::env::temp_dir().join(format!(
                "mqttiumd-multi-owner-writer-{}-{}-{}",
                mode.mode_name(),
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            let events = Events::open(&path.join("events.jsonl")).unwrap();
            let cancel = Arc::new(AtomicBool::new(false));
            let mut writer = Writer::spawn_configured_sharded(
                path.join("store.sqlite"),
                events,
                Hooks::default(),
                cancel,
                None,
                false,
                mode,
                2,
            )
            .unwrap();
            let boot = writer
                .boot
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            let mut shards = writer.take_shard_handles();
            assert_eq!(shards.len(), 2);
            let s1 = shards.remove(0);
            let s2 = shards.remove(0);

            let inc = boot.grant.incarnation();
            let epoch = boot.grant.epoch();
            let mut authority = mqttiumd_contract::effects::OwnerAuthority::from_grant(
                boot.grant,
                NonZeroU32::new(3).unwrap(),
            )
            .unwrap();
            let slots = NonZeroUsize::new(16).unwrap();
            let one = NonZeroU32::new(1).unwrap();
            let mut b0 = authority
                .create_outbox(LogicalOwnerId::new(0), slots, one)
                .unwrap();
            let mut b1 = authority
                .create_outbox(LogicalOwnerId::new(1), slots, one)
                .unwrap();
            let mut b2 = authority
                .create_outbox(LogicalOwnerId::new(2), slots, one)
                .unwrap();

            // Create 3 sessions via owner 0.
            let mut sids = Vec::new();
            for (req, name) in [(1u64, b"pub" as &[u8]), (2, b"sub1"), (3, b"sub2")] {
                writer
                    .sender
                    .send(Request::Session {
                        request: req,
                        client: SharedBytes::copy_from(name, 64).unwrap(),
                    })
                    .unwrap();
                match writer
                    .receiver
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                {
                    Response::Session {
                        result: Ok(sess), ..
                    } => sids.push(sess),
                    _ => panic!("expected session"),
                }
            }

            // Register ReceiptOrigins for all 3 owners on their independent control lanes.
            for (owner_id, ctx, crx) in [
                (
                    LogicalOwnerId::new(0),
                    &writer.control_sender,
                    &writer.control_receiver,
                ),
                (
                    LogicalOwnerId::new(1),
                    &s1.control_sender,
                    &s1.control_receiver,
                ),
                (
                    LogicalOwnerId::new(2),
                    &s2.control_sender,
                    &s2.control_receiver,
                ),
            ] {
                let origin = ReceiptOrigin {
                    incarnation: inc,
                    epoch,
                    owner: owner_id,
                };
                ctx.send(ControlRequest::Collect {
                    effect: EffectId {
                        epoch,
                        owner: owner_id,
                        sequence: EffectSeq::new(1),
                    },
                    permit: crate::writer::ReplyPermit::none(),
                    collection: ReceiptCollection {
                        closure: ReceiptClosure::empty(origin),
                        limit: 64,
                    },
                })
                .unwrap();
                let resp = crx.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(matches!(
                    resp,
                    ControlResponse::Collected {
                        result: Ok(ReceiptCollectionReply::Applied { .. }),
                        ..
                    }
                ));
            }

            // Owner 0 submits MultiClaimedPublication targeting sub1 & sub2.
            let op0 = OperationId::new(inc, epoch, LogicalOwnerId::new(0), OperationSeq::new(1));
            let pub_id =
                PublicationId::new(inc, epoch, LogicalOwnerId::new(0), PublicationSeq::new(1));
            let mut targets = TargetVec::with_capacity(2).unwrap();
            targets
                .try_push(Target {
                    session: sids[1].id,
                    session_revision: sids[1].revision,
                    delivery: DeliveryId {
                        publication: pub_id,
                        index: 0,
                    },
                    effective_qos: Qos::AtLeastOnce,
                    cause: DeliveryCause::LiveExact,
                })
                .unwrap();
            targets
                .try_push(Target {
                    session: sids[2].id,
                    session_revision: sids[2].revision,
                    delivery: DeliveryId {
                        publication: pub_id,
                        index: 1,
                    },
                    effective_qos: Qos::AtLeastOnce,
                    cause: DeliveryCause::LiveExact,
                })
                .unwrap();
            let mut claims = BoundedVec::with_capacity(2).unwrap();
            claims
                .try_push(InlineClaim {
                    target_index: 0,
                    packet_id: OutboundPacketId::new(1).unwrap(),
                })
                .unwrap();
            claims
                .try_push(InlineClaim {
                    target_index: 1,
                    packet_id: OutboundPacketId::new(1).unwrap(),
                })
                .unwrap();
            let admit = MultiClaimedPublication {
                admission: AdmitPublication {
                    operation: op0,
                    request: RequestId::new(inc, epoch, LogicalOwnerId::new(0), RequestSeq::new(1)),
                    publication: pub_id,
                    source: Source {
                        session: sids[0].id,
                        session_revision: sids[0].revision,
                        packet_id: InboundPacketId::new(1).unwrap(),
                        exchange: ExchangeId {
                            session: sids[0].id,
                            generation: ExchangeGeneration::new(1),
                        },
                    },
                    route_revision: Revision::new(0),
                    qos: Qos::AtLeastOnce,
                    retain: false,
                    topic: SharedBytes::copy_from(b"t/sharded", 64).unwrap(),
                    payload: PayloadRef {
                        id: PayloadId::new(inc, epoch, LogicalOwnerId::new(0), PayloadSeq::new(1)),
                        length: PayloadBytes::new(5),
                    },
                    costs: Costs {
                        payload_bytes: PayloadBytes::new(5),
                        references: References::new(2),
                        exchange_slots: ExchangeSlots::new(0),
                        receipt_slots: ReceiptSlots::new(1),
                    },
                    targets,
                },
                claims,
            };
            let take_one = |outbox: &mut mqttiumd_contract::effects::Outbox, eff: Effect| {
                let id = EffectId {
                    epoch,
                    owner: outbox.id().owner(),
                    sequence: EffectSeq::new(10),
                };
                let key = outbox.reserve(NonZeroUsize::new(1).unwrap()).unwrap();
                outbox.publish(key, OwnedEffect::new(id, eff)).unwrap();
                let mut sink = Vec::new();
                struct VecSink<'a>(&'a mut Vec<OwnedEffect>);
                impl mqttiumd_contract::effects::EffectSink for VecSink<'_> {
                    fn offer<'o>(
                        &mut self,
                        offer: mqttiumd_contract::effects::EffectOffer<'o>,
                    ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
                        offer.submit_with(|effect: mqttiumd_contract::effects::OwnedEffect| -> mqttiumd_contract::effects::SubmitResult {
                        self.0.push(effect);
                        mqttiumd_contract::effects::SubmitResult::Accepted
                    })
                    }
                }
                let _ = outbox.dispatch(&mut VecSink(&mut sink));
                sink.pop().unwrap()
            };
            let eff0 = take_one(
                &mut b0,
                Effect::Persist {
                    command: Command {
                        recipe: FrozenRecipe::freeze(Recipe::MultiClaimedPublication(admit))
                            .unwrap(),
                        payload: Some(SharedBytes::copy_from(b"hello", 64).unwrap()),
                        digest: None,
                    },
                },
            );
            writer.sender.send(Request::Effect(eff0)).unwrap();
            match writer
                .receiver
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
            {
                Response::Store {
                    operation,
                    reply:
                        StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
                            ..
                        })),
                    ..
                } => assert_eq!(operation, op0),
                _ => panic!("expected PublicationAdmitted"),
            }

            // Shards 1 and 2 concurrently send FinishDelivery + LoadWork on their own SPSC lanes!
            let eff1 = take_one(
                &mut b1,
                Effect::Persist {
                    command: Command {
                        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
                            operation: OperationId::new(
                                inc,
                                epoch,
                                LogicalOwnerId::new(1),
                                OperationSeq::new(1),
                            ),
                            delivery: DeliveryId {
                                publication: pub_id,
                                index: 0,
                            },
                            target: sids[1].id,
                            target_revision: sids[1].revision,
                            packet_id: OutboundPacketId::new(1).unwrap(),
                            claim: op0,
                        }))
                        .unwrap(),
                        payload: None,
                        digest: None,
                    },
                },
            );
            let eff2 = take_one(
                &mut b2,
                Effect::Persist {
                    command: Command {
                        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
                            operation: OperationId::new(
                                inc,
                                epoch,
                                LogicalOwnerId::new(2),
                                OperationSeq::new(1),
                            ),
                            delivery: DeliveryId {
                                publication: pub_id,
                                index: 1,
                            },
                            target: sids[2].id,
                            target_revision: sids[2].revision,
                            packet_id: OutboundPacketId::new(1).unwrap(),
                            claim: op0,
                        }))
                        .unwrap(),
                        payload: None,
                        digest: None,
                    },
                },
            );
            s1.sender.send(Request::Effect(eff1)).unwrap();
            s2.sender.send(Request::Effect(eff2)).unwrap();

            for (shard_id, rx) in [(1u64, &s1.receiver), (2u64, &s2.receiver)] {
                match rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                    Response::Store {
                        operation,
                        reply:
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryFinished { .. },
                            )),
                        ..
                    } => assert_eq!(operation.owner(), LogicalOwnerId::new(shard_id)),
                    _ => panic!("shard {shard_id} expected DeliveryFinished"),
                }
            }

            // LoadWork on Shard 1 must now see 0 remaining deliveries.
            let load1 = take_one(
                &mut b1,
                Effect::LoadWork {
                    session: sids[1].id,
                    after: None,
                    until: None,
                    limit: WORK_PAGE_LIMIT,
                    bytes: ReadBudget::PAGE.max_bytes as u64,
                },
            );
            s1.sender.send(Request::Effect(load1)).unwrap();
            match s1.receiver.recv_timeout(Duration::from_secs(5)).unwrap() {
                Response::Work {
                    result: Ok(page), ..
                } => assert!(page.items.is_empty()),
                _ => panic!("expected empty WorkPage"),
            }

            // Drop shards first (simulating ordered shutdown), then cleanly stop Coordinator writer!
            drop(s1);
            drop(s2);
            writer.sender.send(Request::Stop).unwrap();
            assert!(matches!(
                writer
                    .receiver
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap(),
                Response::Stopped
            ));
            let start = Instant::now();
            while !writer.is_finished() && start.elapsed() < Duration::from_secs(5) {
                thread::sleep(Duration::from_millis(5));
            }
            writer.join_finished().unwrap();
            let _ = std::fs::remove_dir_all(path);
        }
    }

    /// Defect D8: one stalled shard whose reply lane is full must not block
    /// the coordinator or any other delivery shard from committing or reading
    /// through the shared writer.
    #[test]
    fn stalled_shard_reply_lane_does_not_block_other_owners() {
        use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId, SessionId};
        use mqttiumd_contract::pubsub::WORK_PAGE_LIMIT;
        use std::num::{NonZeroU32, NonZeroUsize};
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-d8-hol-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let events = Events::open(&path.join("events.jsonl")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let mut writer = Writer::spawn_configured_sharded(
            path.join("store.sqlite"),
            events,
            Hooks::default(),
            cancel,
            None,
            false,
            StorageMode::Volatile {
                snapshot_interval: None,
            },
            2,
        )
        .unwrap();
        let boot = writer
            .boot
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let mut shards = writer.take_shard_handles();
        let s1 = shards.remove(0);
        let s2 = shards.remove(0);

        let epoch = boot.grant.epoch();
        let mut authority = mqttiumd_contract::effects::OwnerAuthority::from_grant(
            boot.grant,
            NonZeroU32::new(3).unwrap(),
        )
        .unwrap();
        let slots = NonZeroUsize::new(16).unwrap();
        let one = NonZeroU32::new(1).unwrap();
        let mut b0 = authority
            .create_outbox(LogicalOwnerId::new(0), slots, one)
            .unwrap();
        let mut b1 = authority
            .create_outbox(LogicalOwnerId::new(1), slots, one)
            .unwrap();
        let mut b2 = authority
            .create_outbox(LogicalOwnerId::new(2), slots, one)
            .unwrap();

        let make_load = |outbox: &mut mqttiumd_contract::effects::Outbox, seq: u64| {
            let id = EffectId {
                epoch,
                owner: outbox.id().owner(),
                sequence: EffectSeq::new(seq),
            };
            let key = outbox.reserve(NonZeroUsize::new(1).unwrap()).unwrap();
            outbox
                .publish(
                    key,
                    OwnedEffect::new(
                        id,
                        Effect::LoadWork {
                            session: SessionId::new(1),
                            after: None,
                            until: None,
                            limit: WORK_PAGE_LIMIT,
                            bytes: ReadBudget::PAGE.max_bytes as u64,
                        },
                    ),
                )
                .unwrap();
            let mut sink = Vec::new();
            struct VecSink<'a>(&'a mut Vec<OwnedEffect>);
            impl mqttiumd_contract::effects::EffectSink for VecSink<'_> {
                fn offer<'o>(
                    &mut self,
                    offer: mqttiumd_contract::effects::EffectOffer<'o>,
                ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
                    offer.submit_with(|effect: mqttiumd_contract::effects::OwnedEffect| -> mqttiumd_contract::effects::SubmitResult {
                    self.0.push(effect);
                    mqttiumd_contract::effects::SubmitResult::Accepted
                })
                }
            }
            let _ = outbox.dispatch(&mut VecSink(&mut sink));
            sink.pop().unwrap()
        };

        // Saturate shard 1's reply lane (capacity QUEUE * 2) plus overflow into
        // its writer-side pending queue without draining `s1.receiver`.
        let flood = QUEUE * 2 + 4;
        for seq in 1..=(flood as u64) {
            s1.sender
                .send(Request::Effect(make_load(&mut b1, seq)))
                .unwrap();
        }
        // The writer has taken more requests of shard 1 than its reply lane
        // holds: at least one reply is parked in `lanes[1].pending` (or the
        // writer is blocked on it), `s1.receiver` full.
        let watchdog = Instant::now() + Duration::from_secs(30);
        while s1.sender.queued() >= flood - QUEUE * 2 {
            assert!(
                Instant::now() < watchdog,
                "the writer took {} of shard 1's requests",
                flood - s1.sender.queued()
            );
            thread::sleep(Duration::from_millis(1));
        }

        // While shard 1 stays stalled, coordinator (owner 0) and shard 2 (owner 2)
        // must still make immediate progress.
        writer
            .sender
            .send(Request::Effect(make_load(&mut b0, 1)))
            .unwrap();
        s2.sender
            .send(Request::Effect(make_load(&mut b2, 1)))
            .unwrap();

        // Shard 1 is drained only after both answers: a writer that waited
        // for its lane would answer neither. The bound is a watchdog.
        let coord_ok = writer
            .receiver
            .recv_timeout(Duration::from_secs(30))
            .is_ok();
        let shard2_ok = s2.receiver.recv_timeout(Duration::from_secs(30)).is_ok();

        // Drain shard 1 before asserting so the writer always stops cleanly even on failure.
        let mut s1_received = 0usize;
        while s1_received < flood {
            if s1.receiver.recv_timeout(Duration::from_secs(2)).is_err() {
                break;
            }
            s1_received += 1;
        }
        drop(s1);
        drop(s2);
        writer.sender.send(Request::Stop).unwrap();
        let _ = writer.receiver.recv_timeout(Duration::from_secs(2));
        let start = Instant::now();
        while !writer.is_finished() && start.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(5));
        }
        let _ = writer.join_finished();
        let _ = std::fs::remove_dir_all(path);

        assert!(
            coord_ok,
            "stalled shard 1 reply lane blocked coordinator (D8)"
        );
        assert!(shard2_ok, "stalled shard 1 reply lane blocked shard 2 (D8)");
        assert_eq!(s1_received, flood, "shard 1 lost queued replies");
    }

    /// Review 2, A3: `close_shard_lanes` closes the shards' lanes one shard
    /// at a time, after `writer_stop_requested` was journalled. Between two
    /// closes the closed shard's lane refuses and the other's still takes a
    /// request; Stop is offered only after the last close, so once the
    /// coordinator's lane accepted it every shard lane refuses.
    #[test]
    fn shard_lanes_close_one_at_a_time_and_all_refuse_once_stop_is_accepted() {
        use std::rc::Rc;
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-lane-close-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let events = Events::open(&path.join("events.jsonl")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let mut writer = Writer::spawn_configured_sharded(
            path.join("store.sqlite"),
            events,
            Hooks::default(),
            cancel,
            None,
            false,
            StorageMode::Volatile {
                snapshot_interval: None,
            },
            2,
        )
        .unwrap();
        writer
            .boot
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let shards: Rc<Vec<ShardStoreHandle>> = Rc::new(writer.take_shard_handles());
        // Per close: the shard just closed, whether shard 0 and shard 1 took a request.
        type Between = Vec<(usize, bool, bool)>;
        let between: Rc<std::cell::RefCell<Between>> = Rc::default();
        let (seam_shards, seam_between) = (Rc::clone(&shards), Rc::clone(&between));
        BETWEEN_SHARD_LANE_CLOSES.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |index| {
                let took = |shard: usize| seam_shards[shard].sender.try_send(Request::Stop).is_ok();
                seam_between.borrow_mut().push((index, took(0), took(1)));
            }));
        });
        writer.close_shard_lanes();
        BETWEEN_SHARD_LANE_CLOSES.with(|seam| seam.borrow_mut().take());
        let accepted = writer.sender.try_send(Request::Stop).is_ok();
        let after: Vec<bool> = shards
            .iter()
            .map(|shard| {
                matches!(
                    shard.sender.try_send(Request::Stop),
                    Err(TrySendError::Disconnected(Request::Stop))
                )
            })
            .collect();
        let start = Instant::now();
        while !writer.is_finished() && start.elapsed() < Duration::from_secs(3) {
            while writer.receiver.try_recv().is_ok() {}
            thread::sleep(Duration::from_millis(2));
        }
        let _ = writer.join_finished();
        let _ = std::fs::remove_dir_all(path);

        assert_eq!(
            between.borrow()[0],
            (0, false, true),
            "between the two closes: the closed lane refuses, the open one takes a request"
        );
        assert!(accepted, "the coordinator's lane took Stop");
        assert_eq!(
            after,
            [true, true],
            "a shard lane took a request after Stop was accepted"
        );
    }

    /// A log store that stalls in a checkpoint it started by itself (its
    /// image, written by the checkpoint worker, gone before the rename) is
    /// reported once, at Ops level, with a reopen as the recovery, whatever
    /// the number of writer passes. The write that reaches the threshold
    /// starts the rotation; a later write installs the image (at the latest
    /// the one at the cap of the second segment, which waits for it) and
    /// the store stalls there, no caller seeing the checkpoint's error.
    /// At the cap of the second segment the writer never waits for the
    /// worker of the checkpoint image: held at a gate that does not open,
    /// a write there is answered at once, unknown, and so is every later
    /// one; the episode is reported once (`log_checkpoint_stalled`, nothing
    /// for the operator to do); once the image is written, the next write
    /// is committed.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_write_at_the_cap_is_answered_at_once_and_the_checkpoint_stall_reported_once() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-log-cap-stall-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("events.jsonl");
        let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
        let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
            &dir.join("store.sqlite"),
            StoreIncarnation::new(1),
            limits(STORED_BYTES),
            None,
            false,
        )
        .unwrap();
        // Bounded, so that no run can hang on it: far past every bound
        // below. Dropping the sender opens it for every worker.
        let (open, gate) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        log.set_image_gate(Some(Arc::new(move || {
            let _ = gate.lock().unwrap().recv_timeout(
                mqttiumd_store_volatile::log::CAP_WORKER_WAIT * 4 + Duration::from_secs(10),
            );
        })));
        log.set_checkpoint_bytes(0);
        let mut store = StoreBackend::Log(log);
        let create = |store: &mut StoreBackend, n: u8| {
            let started = Instant::now();
            let done = store
                .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                    client_id: vec![b'c', n],
                })
                .is_ok();
            (done, started.elapsed())
        };
        // The write that reaches the threshold starts the rotation.
        assert!(create(&mut store, 0).0);
        let mut refused = 0;
        for n in 1..40u8 {
            let (done, took) = create(&mut store, n);
            assert!(
                took < mqttiumd_store_volatile::log::CAP_WORKER_WAIT + Duration::from_secs(1),
                "write {n} waited {took:?} for the worker"
            );
            refused += u32::from(!done);
            assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
            if refused == 3 {
                break;
            }
        }
        assert_eq!(refused, 3, "writes at the cap are refused");
        let rows: Vec<serde_json::Value> = events
            .filed_for_test(&journal)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|row: &serde_json::Value| row["kind"] == "log_checkpoint_stalled")
            .collect();
        assert_eq!(rows.len(), 1, "reported once: {rows:?}");
        assert_eq!(
            rows[0]["details"],
            json!({"cause":"image_write_pending","recovery":"automatic"})
        );
        drop(open);
        let deadline = Instant::now() + Duration::from_secs(30);
        while matches!(&store, StoreBackend::Log(log) if log.image_in_progress()) {
            assert!(Instant::now() < deadline, "the worker ends");
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            create(&mut store, 99).0,
            "committed once the image is written"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two episodes of writes refused at the cap, each ended by the join of
    /// its worker, with no pass of the writer's report in between: the next
    /// pass (the last one, before a Stop) reports each, once. The first
    /// episode's notice is not lost when its worker is joined before the
    /// report is read.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn two_episodes_at_the_cap_are_reported_twice_even_when_joined_before_the_report() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-log-cap-episodes-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("events.jsonl");
        let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
        let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
            &dir.join("store.sqlite"),
            StoreIncarnation::new(1),
            limits(STORED_BYTES),
            None,
            false,
        )
        .unwrap();
        // One permit per worker; bounded, so that no run can hang on it.
        let (permit, permits) = std::sync::mpsc::channel::<()>();
        let permits = std::sync::Mutex::new(permits);
        log.set_image_gate(Some(Arc::new(move || {
            let _ = permits
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30));
        })));
        log.set_checkpoint_bytes(0);
        let mut store = StoreBackend::Log(log);
        let mut n = 0u8;
        let mut create = |store: &mut StoreBackend| {
            n += 1;
            store
                .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                    client_id: vec![b'e', n],
                })
                .is_ok()
        };
        let in_progress = |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
        let refuse_once =
            |store: &mut StoreBackend, create: &mut dyn FnMut(&mut StoreBackend) -> bool| {
                for _ in 0..40 {
                    if !create(store) {
                        return;
                    }
                }
                panic!("no write was refused at the cap");
            };
        // The write that reaches the threshold starts the first rotation.
        assert!(create(&mut store));
        refuse_once(&mut store, &mut create);
        // The worker is released and joined by the next write, which ends
        // the episode; the promoted segment starts the second rotation.
        permit.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while in_progress(&store) {
            assert!(Instant::now() < deadline, "the worker ends");
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            create(&mut store),
            "committed once the first image is written"
        );
        refuse_once(&mut store, &mut create);
        // One pass of the writer's report, as before a Stop: both episodes.
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        let rows = events
            .filed_for_test(&journal)
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|row| row["kind"] == "log_checkpoint_stalled")
            .count();
        assert_eq!(rows, 2, "one report per episode");
        drop(permit);
        while in_progress(&store) {
            assert!(
                Instant::now() < deadline + Duration::from_secs(30),
                "the worker ends"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A log store whose image installation fails as long as `failing`
    /// holds, its checkpoint size zero, with a session clock anchored; and
    /// a journal at the ops level.
    #[cfg(feature = "test-hooks")]
    fn failing_image_store(
        name: &str,
        failing: Arc<AtomicBool>,
    ) -> (
        PathBuf,
        PathBuf,
        Events,
        StoreBackend,
        mqttiumd_store_api::SessionClockAnchor,
    ) {
        use mqttiumd_store_volatile::log::StorePoint;
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-log-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("events.jsonl");
        let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
        let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
            &dir.join("store.sqlite"),
            StoreIncarnation::new(1),
            limits(STORED_BYTES),
            None,
            false,
        )
        .unwrap();
        let anchor = log
            .checkpoint_session_clock(None, clock_reading(1))
            .unwrap();
        log.set_store_hook(Some(Box::new(move |point| {
            if point == StorePoint::ImageWritten && failing.load(Ordering::SeqCst) {
                Err(std::io::Error::other("injected image failure"))
            } else {
                Ok(())
            }
        })));
        log.set_checkpoint_bytes(0);
        (dir, journal, events, StoreBackend::Log(log), anchor)
    }

    #[cfg(feature = "test-hooks")]
    fn clock_reading(tick: u64) -> SessionClockReading {
        SessionClockReading {
            domain: [0x5c; 32],
            tick,
            civil: 0,
        }
    }

    #[cfg(feature = "test-hooks")]
    fn journal_rows(events: &Events, journal: &Path) -> Vec<serde_json::Value> {
        events
            .filed_for_test(journal)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// A failure of the image at the cap, whose retry succeeds: the clock
    /// checkpoints met meanwhile are deferred, never failed (the
    /// coordinator would not stop), one completes once the image is
    /// installed, the failure is reported with its cause and the recovery
    /// once; no episode is reported as recovering by itself while the
    /// failure is its cause: the retry's image, held at a gate while writes
    /// reach the cap, refuses them unreported. Independent of the speed of
    /// the medium: no write meets an image the test does not hold (an
    /// image slower than a turn of the loop is a true stall, reported, and
    /// a first image slower than the failure would never meet it), and the
    /// failure ends when the retry is held, not after a time.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_transient_image_failure_at_the_cap_defers_maintenance_and_is_recovered() {
        let failing = Arc::new(AtomicBool::new(true));
        let (dir, journal, events, mut store, mut anchor) =
            failing_image_store("cap-transient", Arc::clone(&failing));
        // Bounded, so that no run can hang on it.
        let hold = Arc::new(AtomicBool::new(false));
        if let StoreBackend::Log(log) = &mut store {
            let hold = Arc::clone(&hold);
            log.set_image_gate(Some(Arc::new(move || {
                let deadline = Instant::now() + Duration::from_secs(30);
                while hold.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(2));
                }
            })));
        }
        let in_progress = |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
        let cap_stalls = |store: &StoreBackend| match store {
            StoreBackend::Log(log) => log.checkpoint_stats().cap_stalls,
            _ => 0,
        };
        // Every write but those meant to meet the held retry waits for the
        // image in progress, if any, to be written.
        let settle = |store: &StoreBackend, hold: &AtomicBool| {
            let deadline = Instant::now() + Duration::from_secs(30);
            while in_progress(store) && !hold.load(Ordering::SeqCst) {
                assert!(Instant::now() < deadline, "the image is written");
                std::thread::sleep(Duration::from_millis(2));
            }
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let mut state = BusinessState::default();
        let (mut tick, mut n, mut completed_after) = (2u64, 0u8, false);
        let (mut deferred, mut held_passes) = (0u32, 0u32);
        // A guard against a hang only: a commit can wait seconds for a
        // loaded medium.
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            assert!(Instant::now() < deadline, "the clock checkpoint completes");
            if hold.load(Ordering::SeqCst) && cap_stalls(&store) > 0 {
                // Writes met the held retry: a few passes of the report,
                // then the failure ends and the retry is let go.
                held_passes += 1;
                if held_passes > 3 {
                    failing.store(false, Ordering::SeqCst);
                    hold.store(false, Ordering::SeqCst);
                }
            }
            settle(&store, &hold);
            n = n.wrapping_add(1);
            let _ = store.admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: vec![b't', n],
            });
            settle(&store, &hold);
            let reply = control_response(
                &mut store,
                ControlRequest::ClockCheckpoint {
                    expected: anchor,
                    reading: clock_reading(tick),
                },
                &events,
                &Hooks::default(),
                &cancel,
                &mut state,
            );
            tick += 1;
            match reply {
                ControlResponse::ClockCheckpoint {
                    result: Ok(next), ..
                } => {
                    anchor = next;
                    completed_after |= !failing.load(Ordering::SeqCst);
                }
                ControlResponse::ClockCheckpoint { result: Err(e), .. } => {
                    panic!("a clock checkpoint failed at the cap: {e:?}")
                }
                ControlResponse::ClockCheckpointDeferred { .. } => deferred += 1,
                _ => {}
            }
            assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
            let rows = journal_rows(&events, &journal);
            if failing.load(Ordering::SeqCst)
                && rows.iter().any(|r| r["kind"] == "log_checkpoint_failed")
            {
                // The failure is reported: its retry, a second later, is held.
                hold.store(true, Ordering::SeqCst);
            }
            if completed_after && rows.iter().any(|r| r["kind"] == "log_checkpoint_saved") {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let rows = journal_rows(&events, &journal);
        let count = |kind: &str| rows.iter().filter(|row| row["kind"] == kind).count();
        assert!(deferred >= 1, "a clock checkpoint at the cap is deferred");
        assert!(
            cap_stalls(&store) >= 1,
            "writes at the cap met the retry's image being written"
        );
        assert!(count("log_checkpoint_failed") >= 1, "the failure reported");
        assert!(
            rows.iter()
                .filter(|row| row["kind"] == "log_checkpoint_failed")
                .all(|row| row["details"]["cause"] == "Io"),
            "the failure reported with its cause: {rows:?}"
        );
        assert_eq!(
            count("log_checkpoint_saved"),
            1,
            "the recovery reported once"
        );
        assert_eq!(
            rows.iter()
                .find(|row| row["kind"] == "log_checkpoint_saved")
                .map(|row| row["details"].clone()),
            Some(json!({"forced": false}))
        );
        assert_eq!(count("log_checkpoint_stalled"), 0, "{rows:?}");
        assert_eq!(store.snapshot_due(), None, "no deadline once recovered");
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A failure of the image lasting minutes, on the writer's clock: the
    /// writer has no deadline before the run, then the refusal at the cap
    /// is reported at its entry (0) and every 30 s with the elapsed time,
    /// the writer's deadline is each report's instant, and a clock
    /// checkpoint at the cap is deferred, never failed.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_lasting_image_failure_at_the_cap_is_reported_every_thirty_seconds() {
        let failing = Arc::new(AtomicBool::new(true));
        let (dir, journal, events, mut store, anchor) =
            failing_image_store("cap-lasting", Arc::clone(&failing));
        assert_eq!(store.snapshot_due(), None, "no wake-up without a run");
        let cancel = Arc::new(AtomicBool::new(false));
        let mut state = BusinessState::default();
        // Writes until one is refused at the cap behind a failed image.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut n = 0u8;
        loop {
            assert!(
                Instant::now() < deadline,
                "a write refused behind a failed image"
            );
            n = n.wrapping_add(1);
            let refused = store
                .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                    client_id: vec![b'l', n],
                })
                .is_err();
            let failed = journal_rows(&events, &journal)
                .iter()
                .any(|row| row["kind"] == "log_checkpoint_failed");
            if refused && failed {
                break;
            }
            assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
            std::thread::sleep(Duration::from_millis(20));
        }
        let reply = control_response(
            &mut store,
            ControlRequest::ClockCheckpoint {
                expected: anchor,
                reading: clock_reading(2),
            },
            &events,
            &Hooks::default(),
            &cancel,
            &mut state,
        );
        assert!(
            matches!(reply, ControlResponse::ClockCheckpointDeferred { .. }),
            "a clock checkpoint at the cap behind a failed image is not deferred"
        );
        let refusals = |rows: &[serde_json::Value]| -> Vec<u64> {
            rows.iter()
                .filter(|row| row["kind"] == "log_checkpoint_failed")
                .filter_map(|row| row["details"]["refusing_since_ms"].as_u64())
                .collect()
        };
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        assert_eq!(
            refusals(&journal_rows(&events, &journal)),
            [0],
            "the entry is reported"
        );
        // The entry's report set the next one 30 s later.
        let first = store.snapshot_due().expect("a deadline while refusing");
        for k in 1..=10u64 {
            let at = first + Duration::from_secs(30 * (k - 1));
            assert_eq!(store.snapshot_due(), Some(at), "the writer's deadline");
            assert!(
                store
                    .maybe_snapshot(&events, false, at - Duration::from_millis(1))
                    .is_ok()
            );
            assert_eq!(
                refusals(&journal_rows(&events, &journal)).len(),
                k as usize,
                "early"
            );
            assert!(store.maybe_snapshot(&events, false, at).is_ok());
            assert_eq!(
                refusals(&journal_rows(&events, &journal)).last(),
                Some(&(30_000 * k)),
                "report {k}"
            );
        }
        assert_eq!(
            journal_rows(&events, &journal)
                .iter()
                .filter(|row| row["kind"] == "log_checkpoint_stalled")
                .count(),
            0
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_stalled_log_store_is_reported_once_with_reopen_as_the_recovery() {
        use mqttiumd_store_volatile::log::StorePoint;
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-log-stall-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("events.jsonl");
        let events = Events::open_at(&journal, crate::events::Level::Ops).unwrap();
        let path = dir.join("store.sqlite");
        let mut log = mqttiumd_store_volatile::LogStore::open_or_create(
            &path,
            StoreIncarnation::new(1),
            limits(STORED_BYTES),
            None,
            false,
        )
        .unwrap();
        // The image is written in the store's temporary directory.
        let scanned = dir.join("store.sqlite.mqttiumd-tmp");
        log.set_store_hook(Some(Box::new(move |point| {
            if point == StorePoint::CheckpointRenaming {
                for entry in std::fs::read_dir(&scanned)? {
                    let entry = entry?;
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if name.starts_with("snapshot.") && name.ends_with(".tmp") {
                        std::fs::remove_file(entry.path())?;
                    }
                }
            }
            Ok(())
        })));
        log.set_checkpoint_bytes(0);
        let mut store = StoreBackend::Log(log);
        assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        // The write that reaches the threshold is acknowledged; the
        // checkpoint it starts stalls the store and returns no error.
        assert!(
            store
                .admin(mqttiumd_store_api::AdminCommand::CreateSession {
                    client_id: b"stalls".to_vec(),
                })
                .is_ok()
        );
        let stalled =
            |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.is_stalled());
        // A write at the cap is refused at once while the worker writes the
        // image; the first one after it ended installs the image.
        let busy = |store: &StoreBackend| matches!(store, StoreBackend::Log(log) if log.image_in_progress());
        let deadline = Instant::now() + Duration::from_secs(60);
        for n in 0..4u8 {
            if stalled(&store) {
                break;
            }
            while busy(&store) {
                assert!(Instant::now() < deadline, "the worker ends");
                std::thread::sleep(Duration::from_millis(2));
            }
            let _ = store.admin(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: vec![b'w', n],
            });
        }
        assert!(
            stalled(&store),
            "a later write installed the image and stalled"
        );
        for _ in 0..3 {
            assert!(store.maybe_snapshot(&events, false, Instant::now()).is_ok());
        }
        assert!(store.maybe_snapshot(&events, true, Instant::now()).is_err());
        let rows: Vec<serde_json::Value> = events
            .filed_for_test(&journal)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|row: &serde_json::Value| row["kind"] == "log_store_stalled")
            .collect();
        assert_eq!(rows.len(), 1, "reported once: {rows:?}");
        assert_eq!(
            rows[0]["details"],
            json!({"cause":"checkpoint_rename_undetermined","recovery":"reopen"})
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A periodic snapshot that fails after longer than its interval: the
    /// store stays dirty, and the next attempt is owed a full interval
    /// after that failure, not at once. The direct store (the
    /// coordinator's pass instant) and the threaded writer (its reading
    /// before the store call) both name the instant the attempt began.
    #[test]
    fn a_slow_failed_snapshot_owes_the_next_a_full_interval_after_it() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-slow-snapshot-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let events = Events::open(&dir.join("events.jsonl")).unwrap();
        let interval = Duration::from_secs(1);
        // No snapshot target: every save fails.
        let handle = mqttiumd_store_volatile::VolatileHandle::in_memory(
            StoreIncarnation::new(1),
            limits(STORED_BYTES),
            None,
        )
        .unwrap();
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut store = StoreBackend::Volatile {
            handle,
            snapshot_interval: Some(interval),
            last_snapshot: clock.now() - interval,
            dirty: true,
        };
        for attempt in 1..=3 {
            let began = clock.now();
            assert!(
                store.snapshot_due().is_some_and(|due| due <= began),
                "attempt {attempt}: no snapshot owed"
            );
            // The store answers two intervals after the attempt began.
            clock.advance(2 * interval);
            assert!(
                store.maybe_snapshot(&events, false, began).is_err(),
                "attempt {attempt}: the save did not fail"
            );
            let failed = clock.now();
            assert_eq!(
                store.snapshot_due(),
                Some(failed + interval),
                "attempt {attempt}: the next is not owed a full interval after the failure"
            );
            assert!(
                store
                    .maybe_snapshot(&events, false, failed + interval - Duration::from_nanos(1))
                    .is_ok(),
                "attempt {attempt}: tried again before a full interval"
            );
            clock.advance(interval);
        }
        drop(clock);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn system_clock_provenance_is_true_only_for_host_clock_entries() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-clock-provenance-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        let events = Events::open(&dir.join("events.jsonl")).unwrap();

        let stop = |mut writer: Writer, cancel: &AtomicBool| {
            cancel.store(true, Ordering::Release);
            let _ = writer.sender.send(Request::Stop);
            let deadline = Instant::now() + Duration::from_secs(3);
            while !writer.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            writer.join_finished().unwrap();
        };

        let cancel = Arc::new(AtomicBool::new(false));
        let host = Writer::spawn(
            dir.join("host.sqlite"),
            events.clone(),
            Hooks::default(),
            cancel.clone(),
        )
        .unwrap();
        let host_boot = host
            .boot
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        assert!(
            host_boot.system_clock,
            "Writer::spawn must prove host SystemClock provenance"
        );
        stop(host, &cancel);

        let cancel_custom = Arc::new(AtomicBool::new(false));
        let custom_clock: Arc<dyn SessionClock> = Arc::new(SystemClock::new().unwrap());
        let custom = Writer::spawn_with_clock(
            dir.join("custom.sqlite"),
            events.clone(),
            Hooks::default(),
            cancel_custom.clone(),
            custom_clock,
        )
        .unwrap();
        let custom_boot = custom
            .boot
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        assert!(
            !custom_boot.system_clock,
            "Writer::spawn_with_clock must treat caller-supplied clock as non-proven"
        );
        stop(custom, &cancel_custom);

        let cancel_direct = Arc::new(AtomicBool::new(false));
        let (_direct, direct_boot) = DirectWriter::open(
            &mqttiumd_store_api::progress::Progress::default(),
            dir.join("direct.sqlite"),
            events,
            Hooks::default(),
            cancel_direct,
            None,
            false,
            StorageMode::Durable,
            limits(STORED_BYTES).into(),
            ClockStart::DEFAULT,
        )
        .unwrap();
        assert!(
            direct_boot.system_clock,
            "DirectWriter::open must prove host SystemClock provenance"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod stepped_tests;
