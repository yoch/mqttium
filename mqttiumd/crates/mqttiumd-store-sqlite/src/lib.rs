//! The SQLite store of mqttiumd (lot L7).
//!
//! One file, one connection that is the only writer, WAL and
//! `synchronous=FULL`, the values read back after they are set and the
//! opening refused when they differ (DEM-011). The engine is the SQLite
//! amalgamation compiled into the binding; its version and compile
//! options are read from the engine itself and kept with the settings.
//!
//! Every command is one `BEGIN IMMEDIATE` transaction on the real tables:
//! each guard is a read in it, each row a write in it, and a guard that
//! fails rolls everything back, so no subset of an admission is ever
//! admitted. The decisions are those of the contract and of the
//! deterministic store: `EpochLedger::open` decides an opening and
//! `OpeningOutcome::read` answers it from the ledger that is durable
//! after the write; a rejection is recorded on a receipt that holds a
//! receipt slot, and without one nothing certain is announced.
//!
//! A commit that fails is reported as not written. SQLite rolls back a
//! transaction whose commit fails; the answer is then unknown, never a
//! certain rejection, and the next command reads the durable state again.
//!
//! `SqliteStore::apply_group` (record 0045) runs up to `MAX_GROUP` commands
//! in one such transaction, each in a savepoint that runs the code of
//! `apply`, and answers after the one commit. `apply` is unchanged by it.
//!
//! # The writer's lock
//!
//! `BEGIN IMMEDIATE` with no busy timeout serialises transactions; it does
//! not make one process the owner of the store for its whole life. That is
//! the writer's lock: an exclusive, non-blocking advisory lock
//! (`File::try_lock`, `flock` on Linux) on a file beside the database,
//! `<database>.writer-lock`. `SqliteStore::create` and `SqliteStore::open`
//! take it before they touch the database and hold it for the whole life
//! of the `SqliteStore`; it is released when the store is dropped, after
//! its connection is closed, and by the kernel when the process dies, a
//! `SIGKILL` included. A second writer while the first lives is refused at
//! once with `OpenError::WriterAlive`, from this process or another.
//! `SqliteStore::inspect` does not take it, and the database itself is not
//! locked beyond what SQLite does: `locking_mode` stays `NORMAL`, so an
//! inspector reads while the writer lives.
//!
//! The lock file is never removed by the store: a removal would let two
//! writers lock two different files of the same name. Its existence alone
//! means nothing; only the lock held on it does. What the lock does not
//! guarantee: an advisory lock does not stop a program that ignores it
//! (another SQLite client opening the database directly), and file
//! systems over a network, where `flock` may not be shared between hosts,
//! are outside its perimeter.

#![forbid(unsafe_code)]

mod codec;
#[cfg(all(test, feature = "kill-points"))]
mod commit_error_tests;
mod counts;
mod group;
mod message_expiry;
mod policy_purge;
mod policy_transition;
mod pubsub;
mod reader;
mod receipts;
mod replay;
mod retained;
mod schema;
mod security;
mod sessions;
mod snapshot;
mod will;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use rusqlite::config::DbConfig;
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};

use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{
    AdmitPublication, Command, EpochLedger, EpochPhase, InlineClaim, LAST_KIND, LedgerOpening,
    OpenEpoch, Recipe, RecipeError, ReleaseInbound,
};
use mqttiumd_contract::effects::{InboundPhase, RecoveredFact};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, OperationSeq, OutboundPacketId, PayloadId,
    PublicationId, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{
    ExpiringAdmission, ExpiryState, MessageExpiry, MessageTime,
};
use mqttiumd_contract::outcome::{
    CommitFacts, Knowledge, OpeningOutcome, RejectReason, StoreOutcome, StoreViolation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::replay_page::InlineBounds;
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, AdminRefused, Applied, Decision, Durability, DurableState,
    DurableStore, ExpiryCursor, Held, InboundRecord, InventoryRows, Limits, MAX_CLIENT_ID_BYTES,
    MESSAGE_BYTES, MessageExpirySweep, ObligationPhase, ObligationRecord, OpenReceipts,
    OperationRecord, OutboundRecord, OverLimit, PayloadRecord, PayloadSize, PublicationRecord,
    RECIPIENT_BYTES, ReadBudget, ReadError, RecoveryCursor, RecoveryPage, RecoveryRefused,
    ReplayStreamRecord, Resolved, RetainedRecord, RouteTarget, RunLimits, STORED_PAYLOAD_BYTES,
    STORED_TARGETS, STORED_TOPIC_BYTES, SessionClockAnchor, SessionClockReading, SessionRecord,
    SessionState, Settled, UnknownCause, WorkPage, exceeds, publication_bytes, will_content,
};

use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClass, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply, ReceiptOrigin,
};

use codec::{
    Corrupt, attempt_blob, blob_attempt, blob_exchange, blob_u64, cause_code, code_cause,
    code_inbound_phase, code_obligation_phase, code_qos, code_session_state, codes_reason,
    exchange_blob, inbound_phase_code, obligation_phase_code, qos_code, reason_codes,
    session_state_code, u64_blob, usize_blob,
};

pub use group::{GroupRefused, MAX_GROUP};

/// Upper bound on entries kept in each per-origin cache (`frontiers`,
/// `origin_max_op`, `witnesses`). Bounding prevents unbounded memory growth
/// when absent commands probe many distinct owners in an uncollected closed
/// epoch while keeping live origins warm.
pub(crate) const MAX_ORIGIN_CACHE_ENTRIES: usize = 256;

/// The identity of a session as the paths that need it read it: its
/// ClientID, and its owner (None is the shared anonymous principal).
#[derive(Clone, Debug)]
pub(crate) struct SessionIdentity {
    pub(crate) client_id: std::sync::Arc<[u8]>,
    pub(crate) owner: Option<std::sync::Arc<[u8]>>,
}

/// An active session's revision, and its identity once a path that needs
/// it has read it.
pub(crate) type ActiveSession = (Revision, Option<SessionIdentity>);

/// Connection-local derived caches, strictly invalidated whenever SQLite's
/// `PRAGMA data_version` changes (any commit by another connection) or when
/// this store retires receipts or alters sessions. Freshly opened stores always
/// start empty.
#[derive(Default)]
pub(crate) struct StoreCaches {
    data_version: Option<i64>,
    pub(crate) work_verified: BTreeSet<SessionId>,
    pub(crate) witnesses: BTreeMap<ReceiptOrigin, retained::OriginWitness>,
    pub(crate) open_receipts: Option<OpenReceipts>,
    pub(crate) frontiers: BTreeMap<ReceiptOrigin, Option<ReceiptClosure>>,
    pub(crate) origin_max_op: BTreeMap<ReceiptOrigin, Option<u64>>,
    pub(crate) active_sessions: BTreeMap<SessionId, ActiveSession>,
    pub(crate) retained: Option<retained::RetainedCache>,
    /// The stored active sessions and routes, which their limits count.
    pub(crate) sessions: counts::Stored,
    pub(crate) routes: counts::Stored,
    /// The access policy the retained replay serves under (`None`: allow
    /// everything), installed by `DurableStore::set_access_policy`. Not a
    /// cache of the file: no invalidation clears it.
    pub(crate) access: Option<mqttiumd_contract::access::SharedAccess>,
    /// A purge of a policy reconcile is under way: it began
    /// (`begin_policy_purge`) and no page of it answered that none follow.
    /// Meanwhile a claim of a copy its target may no longer read under
    /// `access` is refused (`pubsub::claim`).
    /// Not a cache: no invalidation clears it.
    pub(crate) purging: bool,
    /// What a SUBSCRIBE serves itself of its retained replay. Not a cache: no
    /// invalidation clears it.
    pub(crate) inline_replays: InlineBounds,
}

impl StoreCaches {
    /// Must NOT use `prepare_cached`: SQLite evaluates `PRAGMA data_version`
    /// at prepare time.
    pub(crate) fn sync(&mut self, conn: &Connection) -> Result<(), Fault> {
        let version: i64 = conn.query_row("PRAGMA data_version", [], |row| row.get(0))?;
        if self.data_version != Some(version) {
            self.clear();
            self.data_version = Some(version);
        }
        Ok(())
    }

    pub(crate) fn clear(&mut self) {
        self.work_verified.clear();
        self.witnesses.clear();
        self.open_receipts = None;
        self.frontiers.clear();
        self.origin_max_op.clear();
        self.active_sessions.clear();
        self.retained = None;
        self.sessions = counts::Stored::default();
        self.routes = counts::Stored::default();
    }

    pub(crate) fn clear_receipt_caches(&mut self) {
        self.witnesses.clear();
        self.open_receipts = None;
        self.frontiers.clear();
        self.origin_max_op.clear();
    }

    /// After a `COMMIT` was called on the transaction of `meta`.
    fn settle_counts(&mut self, meta: &Meta, committed: bool) {
        self.sessions.settle(meta.sessions_staged, committed);
        self.routes.settle(meta.routes_staged, committed);
    }

    pub(crate) fn clear_after_uncertain_commit(&mut self) {
        self.clear_receipt_caches();
        self.active_sessions.clear();
        self.retained = None;
    }

    pub(crate) fn insert_frontier(&mut self, origin: ReceiptOrigin, value: Option<ReceiptClosure>) {
        if let std::collections::btree_map::Entry::Occupied(mut entry) =
            self.frontiers.entry(origin)
        {
            entry.insert(value);
            return;
        }
        if self.frontiers.len() >= MAX_ORIGIN_CACHE_ENTRIES {
            self.frontiers.retain(|_, v| v.is_some());
            if self.frontiers.len() >= MAX_ORIGIN_CACHE_ENTRIES {
                if value.is_none() {
                    return;
                }
                let _ = self.frontiers.pop_first();
            }
        }
        self.frontiers.insert(origin, value);
    }

    pub(crate) fn insert_origin_max_op(&mut self, origin: ReceiptOrigin, value: Option<u64>) {
        if let std::collections::btree_map::Entry::Occupied(mut entry) =
            self.origin_max_op.entry(origin)
        {
            entry.insert(value);
            return;
        }
        if self.origin_max_op.len() >= MAX_ORIGIN_CACHE_ENTRIES {
            self.origin_max_op.retain(|_, v| v.is_some());
            if self.origin_max_op.len() >= MAX_ORIGIN_CACHE_ENTRIES {
                if value.is_none() {
                    return;
                }
                let _ = self.origin_max_op.pop_first();
            }
        }
        self.origin_max_op.insert(origin, value);
    }

    pub(crate) fn insert_witness(
        &mut self,
        origin: ReceiptOrigin,
        value: retained::OriginWitness,
    ) -> &mut retained::OriginWitness {
        if !self.witnesses.contains_key(&origin) && self.witnesses.len() >= MAX_ORIGIN_CACHE_ENTRIES
        {
            let _ = self.witnesses.pop_first();
        }
        self.witnesses.insert(origin, value);
        self.witnesses
            .get_mut(&origin)
            .expect("witness just inserted")
    }
}

/// Uncommitted cache updates staged inside an open write transaction
/// or savepoint; merged into `StoreCaches` only after `COMMIT` succeeds.
#[derive(Default)]
pub(crate) struct TxDelta {
    pub(crate) witnesses: Vec<(ReceiptOrigin, retained::IdentityBounds)>,
    pub(crate) open_receipts: OpenReceipts,
    pub(crate) max_op: Vec<(ReceiptOrigin, u64)>,
    pub(crate) sessions_invalidated: bool,
    pub(crate) retained_changes: BTreeMap<Vec<u8>, retained::RetainedDelta>,
}

impl TxDelta {
    pub(crate) fn record_op(&mut self, origin: ReceiptOrigin, seq: u64) {
        if let Some((_, existing)) = self.max_op.iter_mut().find(|(o, _)| *o == origin) {
            *existing = (*existing).max(seq);
        } else {
            self.max_op.push((origin, seq));
        }
    }

    pub(crate) fn max_op_for(&self, origin: ReceiptOrigin) -> Option<u64> {
        self.max_op
            .iter()
            .find(|(o, _)| *o == origin)
            .map(|(_, seq)| *seq)
    }

    pub(crate) fn extend_from(&mut self, other: Self) {
        self.witnesses.extend(other.witnesses);
        self.open_receipts = self.open_receipts.plus(other.open_receipts);
        for (origin, seq) in other.max_op {
            self.record_op(origin, seq);
        }
        self.sessions_invalidated |= other.sessions_invalidated;
        for (topic, change) in other.retained_changes {
            self.retained_changes.insert(topic, change);
        }
    }

    pub(crate) fn commit_into(self, caches: &mut StoreCaches) {
        for (origin, bounds) in self.witnesses {
            if let Some(witness) = caches.witnesses.get_mut(&origin) {
                witness.record(bounds);
            }
        }
        if let Some(held) = &mut caches.open_receipts {
            *held = held.plus(self.open_receipts);
        }
        for (origin, seq) in self.max_op {
            if let Some(entry) = caches.origin_max_op.get_mut(&origin) {
                *entry = Some(entry.map_or(seq, |prev| prev.max(seq)));
            }
        }
        if self.sessions_invalidated {
            caches.active_sessions.clear();
        }
        if let Some(retained) = &mut caches.retained {
            for (topic, change) in self.retained_changes {
                match change {
                    retained::RetainedDelta::Set(entry) => retained.apply_set(&topic, entry),
                    retained::RetainedDelta::Remove => retained.apply_remove(&topic),
                }
            }
        }
    }
}

/// Compiled statements one connection keeps. The store has fewer distinct
/// statements than this; each is a few kilobytes.
const STATEMENT_CACHE: usize = 512;
pub use policy_transition::{
    PolicyInventory, PolicyMaintenanceError, PolicyTransition, PolicyTransitionPoint,
};
pub use schema::{FORMAT, SCHEMA_VERSION};
pub use security::{SECURE_SCHEMA_VERSION, StoragePolicy};
pub use snapshot::{
    PreparedImage, prepare_state_image, prepare_state_image_in, remove_state_sidecars,
    save_state_atomic, sync_parent_dir,
};

#[derive(Clone, Copy)]
struct Admission<'a> {
    expiry: Option<MessageExpiry>,
    properties: Option<&'a std::sync::Arc<mqttiumd_contract::properties::PublishProperties>>,
    operation: OperationId,
    request: Option<mqttiumd_contract::ids::RequestId>,
    /// A Will's frozen ClientID and owner; None for a client's PUBLISH.
    will_source: Option<(&'a [u8], Option<&'a SharedBytes>)>,
    publication: PublicationId,
    source_session: SessionId,
    source_revision: Revision,
    inbound: Option<(
        mqttiumd_contract::ids::InboundPacketId,
        mqttiumd_contract::ids::ExchangeId,
    )>,
    route_revision: Revision,
    qos: Qos,
    retain: bool,
    topic: &'a SharedBytes,
    payload: mqttiumd_contract::command::PayloadRef,
    costs: mqttiumd_contract::command::Costs,
    targets: &'a [mqttiumd_contract::command::Target],
}
impl<'a> From<&'a AdmitPublication> for Admission<'a> {
    fn from(a: &'a AdmitPublication) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: a.operation,
            request: Some(a.request),
            will_source: None,
            publication: a.publication,
            source_session: a.source.session,
            source_revision: a.source.session_revision,
            inbound: Some((a.source.packet_id, a.source.exchange)),
            route_revision: a.route_revision,
            qos: a.qos,
            retain: a.retain,
            topic: &a.topic,
            payload: a.payload,
            costs: a.costs,
            targets: a.targets.as_slice(),
        }
    }
}
impl<'a> From<&'a mqttiumd_contract::retained::RetainedQos0> for Admission<'a> {
    fn from(a: &'a mqttiumd_contract::retained::RetainedQos0) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: a.operation,
            request: Some(a.request),
            will_source: None,
            publication: a.publication,
            source_session: a.session,
            source_revision: a.session_revision,
            inbound: None,
            route_revision: a.route_revision,
            qos: Qos::AtMostOnce,
            retain: true,
            topic: &a.topic,
            payload: a.payload,
            costs: a.costs,
            targets: a.targets.as_slice(),
        }
    }
}

/// Whether this compiled store carries test-only transaction kill points.
/// The bench checks this before writing a campaign, including when Cargo
/// unified a transitive request for the store feature into its normal build.
pub const KILL_POINTS_ENABLED: bool = cfg!(feature = "kill-points");

/// The points of the store at which the bench may kill its process, in
/// a build with the feature `kill-points` only (record 0002, plan
/// `docs/missions/L7-kill-inside-a-transaction.md`). The product is never
/// built with it: `effective_settings().kill_points` says which build
/// runs, and `tools/check_kill_points.sh` refuses a product build that
/// carries it.
#[cfg(feature = "kill-points")]
pub mod kill_points {
    /// A point inside the write path of a command.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub enum KillPoint {
        /// `store.commit.prepared`: every guard read and every row written,
        /// the meta row one revision later, `COMMIT` not called yet. The
        /// transaction is open and holds the engine's write lock.
        CommitPrepared,
        /// `store.commit.logged`: the engine's WAL hook after the commit
        /// and after release of SQLite's write lock. With WAL and FULL,
        /// the commit is durable; `COMMIT` has not returned to the adapter.
        CommitLogged,
    }

    /// Called at each point the store passes. It may block, for the bench
    /// to kill the process there; it must not call the store.
    pub type Hook = Box<dyn FnMut(KillPoint) + Send>;

    /// The hook, shared with the engine's WAL hook.
    pub(crate) type Shared = std::sync::Arc<std::sync::Mutex<Option<Hook>>>;

    /// Calls the hook, if one is set, at `point`.
    pub(crate) fn pass(shared: &Shared, point: KillPoint) {
        if let Ok(mut hook) = shared.lock()
            && let Some(hook) = hook.as_mut()
        {
            hook(point);
        }
    }
}

/// Test-only receipt-control barriers, distinct from command kill points.
#[cfg(feature = "kill-points")]
pub mod receipt_points {
    use mqttiumd_contract::receipts::ReceiptCollection;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub enum ReceiptPoint {
        ClosePrepared,
        CloseCommitted,
    }

    impl ReceiptPoint {
        #[must_use]
        pub const fn name(self) -> &'static str {
            match self {
                Self::ClosePrepared => "receipt.close.prepared",
                Self::CloseCommitted => "receipt.close.committed",
            }
        }
    }

    pub type Hook = Box<dyn FnMut(ReceiptPoint, ReceiptCollection) + Send>;
    pub(crate) type Shared = std::sync::Arc<std::sync::Mutex<Option<Hook>>>;
    pub(crate) fn pass(shared: &Shared, point: ReceiptPoint, collection: ReceiptCollection) {
        if let Ok(mut hook) = shared.lock()
            && let Some(hook) = hook.as_mut()
        {
            hook(point, collection);
        }
    }
}

/// What the engine says about itself and about the settings in force,
/// read back after they were set (DEM-011).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Settings {
    /// `sqlite_version()`.
    pub sqlite_version: String,
    /// `PRAGMA compile_options`, in the engine's order.
    pub compile_options: Vec<String>,
    /// `PRAGMA journal_mode`, read back: `wal`.
    pub journal_mode: String,
    /// `PRAGMA synchronous`, read back: 2, which is FULL.
    pub synchronous: i64,
    /// `PRAGMA user_version`: the schema version of the file.
    pub user_version: i64,
    /// `PRAGMA page_size`, in bytes.
    pub page_size: i64,
    /// `PRAGMA wal_autocheckpoint`, in pages: the engine's checkpoint of
    /// the WAL into the database. Commits are not grouped otherwise.
    pub wal_autocheckpoint: i64,
    /// Who, if anyone, checkpoints the WAL on this connection. Normal
    /// builds use `sqlite-autocheckpoint`; an armed kill hook uses
    /// `disabled-while-kill-hook-armed`, with no checkpoint in its callback.
    pub checkpoint_policy: &'static str,
    /// Whether this build carries the kill points of the bench (feature
    /// `kill-points`). A build of the product must say false.
    pub kill_points: bool,
}

/// Why a file was not opened as a store.
#[derive(Debug)]
pub enum OpenError {
    /// `create` was given a file that already holds a database.
    NotEmpty,
    /// The schema version of the file is not this store's: an older or a
    /// future format, refused before anything is written.
    SchemaVersion(i64),
    /// The configured owner registry or authorization rules differ from disk.
    SecurityPolicyMismatch,
    /// The data set holds more than a limit asked for allows.
    OverLimit(OverLimit),
    /// The file names another format, or a durable value does not decode.
    Corrupt,
    /// The `.mlog` journal of a log store has a layout this build does not
    /// read (a v2 log written before its footers were keyed): refused from
    /// its header, whose version this is, before anything is replayed or cut.
    UnsupportedLogFormat(u16),
    /// The data set has retained replays under way, which a store in memory
    /// does not finish yet: refused before anything is written.
    UnsupportedReplays,
    /// A bounded semantic read refused the file without exposing its value.
    Read(ReadError),
    /// `PRAGMA quick_check` found the file damaged; its first lines.
    Integrity(String),
    /// A setting read back is not the one that was set.
    Setting {
        name: &'static str,
        read_back: String,
    },
    Sql(rusqlite::Error),
    /// Another `SqliteStore` holds the writer's lock of this file, in this
    /// process or another: refused at once, without waiting.
    WriterAlive,
    /// The lock file could not be opened, or the lock could not be asked
    /// for (not that it is held: that is `WriterAlive`).
    WriterLock(std::io::Error),
}

impl OpenError {
    /// Stable behaviour code, without parsing driver text or copying a value.
    #[must_use]
    pub fn read_error(&self) -> ReadError {
        match self {
            Self::Read(error) => *error,
            Self::Sql(error) => reader::sql_error(error),
            Self::WriterAlive => ReadError::Unavailable,
            Self::WriterLock(error) => reader::io_error(error),
            _ => ReadError::InvalidData,
        }
    }
}

impl From<rusqlite::Error> for OpenError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<Corrupt> for OpenError {
    fn from(_: Corrupt) -> Self {
        Self::Corrupt
    }
}

/// A transaction could not go on: an SQL error or a value that does not
/// decode. Nothing it prepared is written.
#[derive(Debug)]
enum Fault {
    Sql(rusqlite::Error),
    Corrupt,
    Read(ReadError),
}

impl Fault {
    fn read_error(&self) -> ReadError {
        match self {
            Self::Sql(error) => reader::sql_error(error),
            Self::Corrupt => ReadError::InvalidData,
            Self::Read(error) => *error,
        }
    }

    /// Whether a statement found no room (`SQLITE_FULL`).
    fn no_room(&self) -> bool {
        matches!(self, Self::Sql(error) if error.sqlite_error_code() == Some(ErrorCode::DiskFull))
    }
}

impl From<ReadError> for Fault {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl From<rusqlite::Error> for Fault {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<Corrupt> for Fault {
    fn from(_: Corrupt) -> Self {
        Self::Corrupt
    }
}

/// Why a transaction stopped before its commit: a guard refused it, or it
/// could not go on.
enum Abort<E> {
    Refused(E),
    /// Preserve durable-read causes through controls such as epoch opening.
    Read(Fault),
    Fault,
}

impl<E> From<rusqlite::Error> for Abort<E> {
    fn from(error: rusqlite::Error) -> Self {
        Self::Read(error.into())
    }
}

impl<E> From<Corrupt> for Abort<E> {
    fn from(corrupt: Corrupt) -> Self {
        Self::Read(corrupt.into())
    }
}

impl<E> From<ReadError> for Abort<E> {
    fn from(error: ReadError) -> Self {
        Self::Read(error.into())
    }
}

impl<E> From<Fault> for Abort<E> {
    fn from(fault: Fault) -> Self {
        Self::Read(fault)
    }
}

/// What a transaction did.
enum Txn<T, E> {
    Committed(T),
    /// A guard refused it; it was rolled back.
    Refused(E),
    /// A metadata read failed before the transaction could be prepared.
    ReadFailed(ReadError),
    /// It was not written: rolled back, or its commit failed, for this
    /// cause.
    NotWritten(UnknownCause),
}

/// Why a transaction ended neither committed nor refused.
enum Halt {
    /// Becomes `Txn::ReadFailed`.
    Read(ReadError),
    /// Becomes `Txn::NotWritten`.
    Unwritten(UnknownCause),
}

impl<T, E> From<Halt> for Txn<T, E> {
    fn from(halt: Halt) -> Self {
        match halt {
            Halt::Read(error) => Self::ReadFailed(error),
            Halt::Unwritten(cause) => Self::NotWritten(cause),
        }
    }
}

/// How a prepared transaction that is not committed stops: a refusal is
/// handed back, a read keeps its cause, and a value that does not decode
/// (`Abort::Fault`) leaves nothing written as a read judged invalid.
fn halt<E>(abort: Abort<E>) -> Result<E, Halt> {
    match abort {
        Abort::Refused(refusal) => Ok(refusal),
        Abort::Read(fault) => Err(Halt::Read(fault.read_error())),
        Abort::Fault => Err(Halt::Unwritten(UnknownCause::Read(ReadError::InvalidData))),
    }
}

/// The single row of `meta`, decoded.
#[derive(Clone, Copy, Debug)]
struct Meta {
    ledger: EpochLedger,
    collected_through: RunEpoch,
    revision: u64,
    /// Those under which everything after this row was, and is, decided: a
    /// run that has others writes them with its epoch, before any command.
    limits: Limits,
    accounts: Accounts,
    /// The accounts when the command under way began. Not a column.
    before: Accounts,
    next_session: SessionId,
    route_revision: Revision,
    /// The publications with a Message Expiry Interval this transaction
    /// inserted, less those it deleted. Not a column: zero when read, kept
    /// or dropped with the transaction or savepoint that carries this copy,
    /// and applied to `SqliteStore::expiry` once its commit returned.
    expiring_staged: i64,
    /// Likewise the active sessions and the routes, applied to
    /// `StoreCaches::sessions` and `StoreCaches::routes`.
    sessions_staged: i64,
    routes_staged: i64,
}

impl Meta {
    /// The revision of the state once the command under way is committed: the
    /// place of what it stores in the order of the commits. At the end of the
    /// counter no commit follows.
    const fn commit_revision(&self) -> Revision {
        Revision::new(self.revision.saturating_add(1))
    }
}

type Guard<T> = Result<T, Abort<RejectReason>>;

/// Builds one recovered fact from a row; an inner error is a fact that
/// cannot be built within its budget, in its place.
/// The sections of a recovery inventory after its three headers, in order.
const SECTIONS: usize = 8;

/// One section of the inventory: what it selects, from where, and the key
/// that orders it, unique in its rows. `?1` is the code of an active
/// session and `?2` the open epoch, in every query, used or not.
struct Section {
    columns: &'static str,
    /// The tables and the condition, which ends the query: a page after a
    /// key adds a condition to it.
    from: &'static str,
    keys: &'static str,
    key_count: usize,
}

impl Section {
    fn ordered(&self, page: &str) -> String {
        format!(
            "SELECT {}, {} FROM {}{page} ORDER BY {}",
            self.columns, self.keys, self.from, self.keys
        )
    }

    /// Its rows, counted up to `?3`.
    fn count_sql(&self) -> String {
        format!(
            "SELECT count(*) FROM (SELECT {} FROM {} ORDER BY {} LIMIT ?3)",
            self.columns, self.from, self.keys
        )
    }

    /// Its first rows, at most `?3`.
    fn first_sql(&self) -> String {
        format!("{} LIMIT ?3", self.ordered(""))
    }

    /// Its rows after the key `?4…`, at most `?3`.
    fn after_sql(&self) -> String {
        let bound = (0..self.key_count)
            .map(|index| format!("?{}", index + 4))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{} LIMIT ?3",
            self.ordered(&format!(" AND ({}) > ({bound})", self.keys))
        )
    }

    /// Its rows from the position `?4`, at most `?3`.
    fn offset_sql(&self) -> String {
        format!("{} LIMIT ?3 OFFSET ?4", self.ordered(""))
    }
}

/// The most rows of the section `index` of `INVENTORY`.
const fn section_bound(bounds: InventoryRows, index: usize) -> usize {
    match index {
        0 => bounds.routes,
        1 => bounds.sessions,
        2 => bounds.replay_streams,
        3 => bounds.inbound,
        4 => bounds.obligations,
        5 => bounds.receipt_origins,
        _ => bounds.receipts,
    }
}

/// The `LIMIT` of a query that reads or counts at most `bound` rows and must
/// see one more.
fn past(bound: usize) -> i64 {
    i64::try_from(bound.saturating_add(1)).unwrap_or(i64::MAX)
}

/// The rows of `table`, counted no further than one past `bound`: a table
/// that holds more is refused.
fn count_within(conn: &Connection, table: &str, bound: usize) -> Result<usize, Fault> {
    let rows: i64 = conn
        .prepare_cached(&format!(
            "SELECT count(*) FROM (SELECT 1 FROM {table} LIMIT ?1)"
        ))?
        .query_row([past(bound)], |row| row.get(0))?;
    let rows = usize::try_from(rows).map_err(|_| Fault::Corrupt)?;
    if rows > bound {
        return Err(Fault::Read(ReadError::LimitExceeded));
    }
    Ok(rows)
}

const INVENTORY: [Section; SECTIONS] = [
    Section {
        columns: "r.topic, r.session, r.qos, s.revision, s.state, r.options",
        from: "routes r LEFT JOIN sessions s ON s.id = r.session WHERE ?1 = ?1 AND ?2 = ?2",
        keys: "r.topic, r.position",
        key_count: 2,
    },
    Section {
        columns: "id, client_id, revision, state, expiry, opened_by, detached_by, deadline, owner",
        from: "sessions WHERE (state = ?1 OR state NOT IN (1, 2)) AND ?2 = ?2",
        keys: "id",
        key_count: 1,
    },
    Section {
        columns: "EXISTS(SELECT 1 FROM routes r WHERE r.session=x.session AND r.topic=x.filter)",
        from: "replay_streams x WHERE ?1=?1 AND ?2=?2",
        keys: "x.session, x.cutoff_rev, x.filter",
        key_count: 3,
    },
    Section {
        columns: "packet_id, exchange, publication, phase",
        from: "inbound WHERE ?1 = ?1 AND ?2 = ?2",
        keys: "session, packet_id",
        key_count: 2,
    },
    Section {
        columns: "o.publication,o.idx,o.target,o.target_revision,c.packet_id,c.claim,c.target,\
                  c.target_revision,o.qos,s.revision,s.state,p.expiry_domain,p.expiry_tick,\
                  p.expiry_interval,c.started,o.phase,o.cause,o.order_rev",
        from: "obligations o LEFT JOIN publications p ON p.id=o.publication \
               LEFT JOIN outbound c ON c.publication=o.publication AND c.idx=o.idx \
               LEFT JOIN sessions s ON s.id=o.target \
               WHERE ?1=?1 AND ?2=?2",
        keys: "o.publication,o.idx",
        key_count: 2,
    },
    Section {
        columns: "epoch,owner,consumed_through,publication_through,payload_through",
        from: "receipt_origins WHERE ?1=?1 AND ?2=?2",
        keys: "epoch,owner",
        key_count: 2,
    },
    // What is established about the operations of older epochs: the epoch
    // is bytes 9 to 16 of the identity, compared as bytes.
    Section {
        columns: "o.id,o.decision,o.publication,o.exchange,o.reason,o.resource,o.facts",
        from: "operations o WHERE ?1=?1 AND substr(o.id,9,8)!=?2 \
               AND (substr(o.id,9,8)=zeroblob(8) OR substr(o.id,9,8)>(SELECT collected_through FROM meta WHERE one=1)) \
               AND NOT EXISTS(SELECT 1 FROM receipt_origins r WHERE r.epoch=substr(o.id,9,8) AND r.owner=substr(o.id,17,8) AND substr(o.id,25,8)<=r.consumed_through)",
        keys: "o.id",
        key_count: 1,
    },
    Section {
        columns: "o.id",
        from: "fences o WHERE ?1=?1 AND substr(o.id,9,8)!=?2 \
               AND (substr(o.id,9,8)=zeroblob(8) OR substr(o.id,9,8)>(SELECT collected_through FROM meta WHERE one=1)) \
               AND NOT EXISTS(SELECT 1 FROM receipt_origins r WHERE r.epoch=substr(o.id,9,8) AND r.owner=substr(o.id,17,8) AND substr(o.id,25,8)<=r.consumed_through)",
        keys: "o.id",
        key_count: 1,
    },
];

/// What tells that a state read again is the one read before: the revision
/// of the store, SQLite's count of the commits of other connections, the
/// version of the schema and the count of the rows this connection changed.
/// Any commit by any connection moves one of them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct ScanToken {
    revision: u64,
    data_version: i64,
    schema_version: i64,
    changes: u64,
}

impl ScanToken {
    /// Read inside the read transaction of a page, once its first read
    /// fixed the snapshot: SQLite's count of the commits of other
    /// connections is then that of the snapshot, and does not move while
    /// the transaction lasts. A commit before the snapshot is in both; one
    /// after it in neither, and moves the token of the next page.
    /// `revision` is that of the snapshot.
    fn read(conn: &Connection) -> Result<Self, Fault> {
        Ok(Self {
            revision: 0,
            data_version: conn.query_row("PRAGMA data_version", [], |row| row.get(0))?,
            schema_version: conn.query_row("PRAGMA schema_version", [], |row| row.get(0))?,
            changes: conn.total_changes(),
        })
    }
}

/// What the pages of one recovery establish once of the state they read,
/// while that state is the one read (`ScanToken`): that it is within the
/// bounds of an inventory and its claims and expiries are sound, the rows of
/// each section, and where the last page stopped in a section, by the rows
/// of the section read and the key of the last one. The next page goes on
/// from that key; a page from any other place counts its rows from the
/// start of the section.
///
/// `issued` is the number of the current read and the state its last page
/// was read in, the one its cursor counts positions of: a page from a cursor
/// is read only for that read and in that state (`RecoveryCursor`), and a
/// page from a cursor with no scan to tell them is refused.
#[derive(Debug, Default)]
struct RecoveryScan {
    issued: Option<(u64, ScanToken)>,
    validated: Option<ScanToken>,
    totals: [Option<usize>; SECTIONS],
    resume: [Option<(usize, Vec<rusqlite::types::Value>)>; SECTIONS],
}

type BuildFact<'a> =
    dyn FnMut(&rusqlite::Row<'_>) -> Result<Result<RecoveredFact, RecoveryRefused>, Fault> + 'a;

fn refused<T>(reason: RejectReason) -> Guard<T> {
    Err(Abort::Refused(reason))
}

fn map_publication_pk_conflict(
    conn: &Connection,
    publication: &[u8],
    error: rusqlite::Error,
    reason: RejectReason,
) -> Guard<()> {
    if let rusqlite::Error::SqliteFailure(failure, _) = &error
        && matches!(
            failure.extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY | rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
        )
        && exists(
            conn,
            "SELECT 1 FROM publications WHERE id = ?1",
            publication,
        )?
    {
        return refused(reason);
    }
    Err(error.into())
}

fn blob(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Vec<u8>> {
    reader::copy_blob(row, index, ReadBudget::SNAPSHOT.max_field_bytes)
}

/// The row of the metadata.
fn read_meta(conn: &Connection) -> Result<Meta, Fault> {
    #[cfg(test)]
    if let Some(error) = transaction_read_tests::take_if_transaction(conn) {
        return Err(Fault::Read(error));
    }
    let mut statement = conn.prepare_cached(
        "SELECT format, opened_by, incarnation, last_opened, collected_through, revision,
                next_session, route_revision,
                limit_stored_budget, limit_references, limit_exchange_slots,
                limit_receipt_slots, max_targets_per_admission, max_topic_bytes,
                max_payload_bytes, max_sessions, max_subscriptions,
                max_subscriptions_per_session, max_route_targets, max_retained_topics,
                max_wills, limit_retained_budget, limit_wills_budget, budget_msg_overhead,
                budget_extra_recipient,
                used_payloads, used_payload_bytes, used_publication_bytes, used_references,
                used_wills, used_will_bytes, used_retained, used_retained_bytes,
                used_exchange_slots, used_receipt_slots
           FROM meta WHERE one = 1",
    )?;
    let mut rows = statement.query([])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    if !matches!(row.get_ref(0)?, rusqlite::types::ValueRef::Text(bytes) if bytes == FORMAT.as_bytes())
    {
        return Err(Fault::Corrupt);
    }
    let opened_by = match row.get_ref(1)? {
        rusqlite::types::ValueRef::Null => None,
        _ => Some(blob_attempt(reader::borrow_blob(row, 1, 24)?)?),
    };
    // Each number that follows, in the order of the columns.
    let mut index = 1;
    let mut next = || -> Result<u64, Fault> {
        index += 1;
        Ok(blob_u64(reader::borrow_blob(row, index, 8)?)?)
    };
    let size = |number: u64| usize::try_from(number).map_err(|_| Fault::Corrupt);
    let ledger = EpochLedger::from_durable(
        StoreIncarnation::new(next()?),
        RunEpoch::new(next()?),
        opened_by,
    )
    .map_err(|_| Fault::Corrupt)?;
    let collected_through = RunEpoch::new(next()?);
    let revision = next()?;
    let next_session = SessionId::new(next()?);
    let route_revision = Revision::new(next()?);
    let limits = Limits {
        stored_bytes: next()?,
        references: References::new(next()?),
        exchange_slots: ExchangeSlots::new(next()?),
        receipt_slots: ReceiptSlots::new(next()?),
        max_targets_per_admission: size(next()?)?,
        max_topic_bytes: size(next()?)?,
        max_payload_bytes: size(next()?)?,
        max_sessions: size(next()?)?,
        max_subscriptions: size(next()?)?,
        max_subscriptions_per_session: size(next()?)?,
        max_route_targets: size(next()?)?,
        max_retained_topics: size(next()?)?,
        max_wills: size(next()?)?,
    };
    if budget_rule(&limits) != [next()?, next()?, next()?, next()?] {
        return Err(Fault::Corrupt);
    }
    let accounts = Accounts {
        payloads: next()?,
        payload_bytes: PayloadBytes::new(next()?),
        publication_bytes: next()?,
        references: References::new(next()?),
        wills: next()?,
        will_bytes: next()?,
        retained: next()?,
        retained_bytes: next()?,
        exchange_slots: ExchangeSlots::new(next()?),
        receipt_slots: ReceiptSlots::new(next()?),
    };
    Ok(Meta {
        ledger,
        collected_through,
        revision,
        next_session,
        route_revision,
        limits,
        accounts,
        before: accounts,
        expiring_staged: 0,
        sessions_staged: 0,
        routes_staged: 0,
    })
}

/// What decides, with the limits, what the stored messages may take: the share
/// of the retained ones, that of the Wills, and what a message and each other
/// recipient take beside its content. The file records it with the limits,
/// since what it holds was admitted under both.
fn budget_rule(limits: &Limits) -> [u64; 4] {
    [
        limits.retained_bytes(),
        limits.will_bytes(),
        MESSAGE_BYTES,
        RECIPIENT_BYTES,
    ]
}

/// Writes the row of the metadata of a new file.
fn create_meta(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    conn.execute(
        "INSERT INTO meta (one, format, incarnation, last_opened, collected_through, revision,
             next_session, route_revision, limit_stored_budget, limit_retained_budget,
             limit_wills_budget, limit_references, limit_exchange_slots, limit_receipt_slots,
             max_targets_per_admission, max_topic_bytes, max_payload_bytes, max_sessions,
             max_subscriptions, max_subscriptions_per_session, max_route_targets,
             max_retained_topics, max_wills, budget_msg_overhead, budget_extra_recipient,
             used_payload_bytes, used_payloads, used_publication_bytes, used_references,
             used_exchange_slots, used_receipt_slots, used_wills, used_will_bytes,
             used_retained, used_retained_bytes)
         VALUES (1, ?1, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2,
             ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2, ?2)",
        params![FORMAT, u64_blob(0).as_slice()],
    )?;
    write_run(conn, meta)?;
    write_meta(conn, meta)
}

/// Writes what only the opening of an epoch changes: the ledger, and the
/// limits of the run.
fn write_run(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let limits = &meta.limits;
    let opened_by = meta.ledger.opened_by().map(attempt_blob);
    let [retained, wills, message, recipient] = budget_rule(limits);
    let changed = conn
        .prepare_cached(
            "UPDATE meta SET incarnation = ?1, last_opened = ?2, opened_by = ?3,
                limit_stored_budget = ?4, limit_retained_budget = ?5, limit_wills_budget = ?6,
                limit_references = ?7, limit_exchange_slots = ?8, limit_receipt_slots = ?9,
                max_targets_per_admission = ?10, max_topic_bytes = ?11, max_payload_bytes = ?12,
                max_sessions = ?13, max_subscriptions = ?14, max_subscriptions_per_session = ?15,
                max_route_targets = ?16, max_retained_topics = ?17, max_wills = ?18,
                budget_msg_overhead = ?19, budget_extra_recipient = ?20
          WHERE one = 1",
        )?
        .execute(params![
            u64_blob(meta.ledger.incarnation().get()),
            u64_blob(meta.ledger.last_opened().get()),
            opened_by.as_ref().map(<[u8; 24]>::as_slice),
            u64_blob(limits.stored_bytes),
            u64_blob(retained),
            u64_blob(wills),
            u64_blob(limits.references.get()),
            u64_blob(limits.exchange_slots.get()),
            u64_blob(limits.receipt_slots.get()),
            usize_blob(limits.max_targets_per_admission)?,
            usize_blob(limits.max_topic_bytes)?,
            usize_blob(limits.max_payload_bytes)?,
            usize_blob(limits.max_sessions)?,
            usize_blob(limits.max_subscriptions)?,
            usize_blob(limits.max_subscriptions_per_session)?,
            usize_blob(limits.max_route_targets)?,
            usize_blob(limits.max_retained_topics)?,
            usize_blob(limits.max_wills)?,
            u64_blob(message),
            u64_blob(recipient),
        ])?;
    if changed == 1 {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// Writes what every commit may change.
fn write_meta(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let accounts = &meta.accounts;
    let changed = conn
        .prepare_cached(
            "UPDATE meta SET collected_through = ?1, revision = ?2, next_session = ?3,
                route_revision = ?4, used_payloads = ?5, used_payload_bytes = ?6,
                used_publication_bytes = ?7, used_references = ?8, used_wills = ?9,
                used_will_bytes = ?10, used_retained = ?11, used_retained_bytes = ?12,
                used_exchange_slots = ?13, used_receipt_slots = ?14
          WHERE one = 1",
        )?
        .execute(params![
            u64_blob(meta.collected_through.get()),
            u64_blob(meta.revision),
            u64_blob(meta.next_session.get()),
            u64_blob(meta.route_revision.get()),
            u64_blob(accounts.payloads),
            u64_blob(accounts.payload_bytes.get()),
            u64_blob(accounts.publication_bytes),
            u64_blob(accounts.references.get()),
            u64_blob(accounts.wills),
            u64_blob(accounts.will_bytes),
            u64_blob(accounts.retained),
            u64_blob(accounts.retained_bytes),
            u64_blob(accounts.exchange_slots.get()),
            u64_blob(accounts.receipt_slots.get()),
        ])?;
    if changed == 1 {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// Charges one account against its limit, or names the resource that is
/// short.
fn charge(meta: &mut Meta, costs: Accounts) -> Guard<()> {
    meta.accounts = meta
        .accounts
        .charged(costs, &meta.before, &meta.limits)
        .map_err(|short| Abort::Refused(RejectReason::CapacityExceeded(short)))?;
    Ok(())
}

/// One of those who hold a payload of `length` bytes left it; the `last` one
/// took the payload with it. `None` when the account did not hold that much.
fn release_reference(meta: &mut Meta, length: u64, last: bool) -> Option<()> {
    let one = References::new(1);
    let left = if last {
        Accounts::message(PayloadBytes::new(length), one)
    } else {
        Accounts {
            references: one,
            ..Accounts::NONE
        }
    };
    meta.accounts = meta.accounts.released(left)?;
    Some(())
}

/// What is already established about an operation, before any guard.
enum Established {
    Outcome(StoreOutcome),
    Absent,
}

fn decision_of(row: &rusqlite::Row<'_>, first: usize) -> rusqlite::Result<DecisionColumns> {
    Ok(DecisionColumns {
        decision: row.get(first)?,
        publication: reader::optional_blob(row, first + 1, 32)?,
        exchange: reader::optional_blob(row, first + 2, 16)?,
        reason: row.get(first + 3)?,
        resource: row.get(first + 4)?,
        facts: reader::optional_blob(row, first + 5, 96)?,
    })
}

struct DecisionColumns {
    decision: i64,
    publication: Option<Vec<u8>>,
    exchange: Option<Vec<u8>>,
    reason: Option<i64>,
    resource: Option<i64>,
    facts: Option<Vec<u8>>,
}

const DECISION_ADMITTED: i64 = 1;
const DECISION_RELEASED: i64 = 2;
const DECISION_REJECTED: i64 = 3;

impl DecisionColumns {
    fn decode(&self) -> Result<Decision, Corrupt> {
        let exchange = || blob_exchange(self.exchange.as_deref().ok_or(Corrupt)?);
        match self.decision {
            DECISION_ADMITTED => Ok(Decision::Committed(CommitFacts::PublicationAdmitted {
                publication: PublicationId::from_be_slice(
                    self.publication.as_deref().ok_or(Corrupt)?,
                )
                .map_err(|_| Corrupt)?,
                exchange: exchange()?,
            })),
            DECISION_RELEASED => Ok(Decision::Committed(CommitFacts::InboundReleased {
                exchange: exchange()?,
            })),
            DECISION_REJECTED => Ok(Decision::Rejected(codes_reason(
                self.reason.ok_or(Corrupt)?,
                self.resource,
            )?)),
            4..=14 => Ok(Decision::Committed(pubsub::decode_facts(
                self.decision,
                self.facts.as_deref().ok_or(Corrupt)?,
            )?)),
            _ => Err(Corrupt),
        }
    }
}

fn insert_operation(
    conn: &Connection,
    operation: OperationId,
    recipe: &[u8],
    decision: Decision,
) -> Result<(), Fault> {
    let (code, publication, exchange, reason, resource, facts) = match decision {
        Decision::Committed(CommitFacts::PublicationAdmitted {
            publication,
            exchange,
        }) => (
            DECISION_ADMITTED,
            Some(publication.to_be_bytes()),
            Some(exchange_blob(exchange)),
            None,
            None,
            None,
        ),
        Decision::Committed(CommitFacts::InboundReleased { exchange }) => (
            DECISION_RELEASED,
            None,
            Some(exchange_blob(exchange)),
            None,
            None,
            None,
        ),
        Decision::Committed(facts) => {
            let (code, bytes) = pubsub::facts_blob(facts).ok_or(Fault::Corrupt)?;
            (code, None, None, None, None, Some(bytes))
        }
        Decision::Rejected(rejected) => {
            let (reason, resource) = reason_codes(rejected);
            (DECISION_REJECTED, None, None, Some(reason), resource, None)
        }
    };
    conn.prepare_cached(
        "INSERT INTO operations(id,decision,publication,exchange,reason,resource,recipe,facts) \
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
    )?
    .execute(params![
        operation.to_be_bytes().as_slice(),
        code,
        publication.as_ref().map(<[u8; 32]>::as_slice),
        exchange.as_ref().map(<[u8; 16]>::as_slice),
        reason,
        resource,
        recipe,
        facts
    ])?;
    Ok(())
}

fn read_operation(
    conn: &Connection,
    operation: OperationId,
) -> Result<Option<OperationRecord>, Fault> {
    let row = conn
        .prepare_cached(
            "SELECT recipe, decision, publication, exchange, reason, resource, facts
               FROM operations WHERE id = ?1",
        )?
        .query_row([operation.to_be_bytes().as_slice()], |row| {
            Ok((blob(row, 0)?, decision_of(row, 1)?))
        })
        .optional()?;
    match row {
        None => Ok(None),
        Some((recipe, columns)) => Ok(Some(OperationRecord {
            recipe,
            decision: columns.decode()?,
        })),
    }
}

fn fenced(conn: &Connection, operation: OperationId) -> Result<bool, Fault> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM fences WHERE id = ?1")?
        .query_row([operation.to_be_bytes().as_slice()], |_| Ok(()))
        .optional()?
        .is_some())
}

fn load_origin_max_op(conn: &Connection, origin: ReceiptOrigin) -> Result<Option<u64>, Fault> {
    let first = OperationId::new(
        origin.incarnation,
        origin.epoch,
        origin.owner,
        OperationSeq::new(0),
    )
    .to_be_bytes();
    let last = OperationId::new(
        origin.incarnation,
        origin.epoch,
        origin.owner,
        OperationSeq::new(u64::MAX),
    )
    .to_be_bytes();
    let mut max_seq: Option<u64> = None;
    for sql in [
        "SELECT id FROM operations WHERE id>=?1 AND id<=?2 ORDER BY id DESC LIMIT 1",
        "SELECT id FROM fences WHERE id>=?1 AND id<=?2 ORDER BY id DESC LIMIT 1",
    ] {
        if let Some(bytes) = conn
            .prepare_cached(sql)?
            .query_row(params![first.as_slice(), last.as_slice()], |row| {
                reader::copy_blob(row, 0, 32)
            })
            .optional()?
        {
            let op = OperationId::from_be_slice(&bytes).map_err(|_| Fault::Corrupt)?;
            let seq = op.sequence().get();
            max_seq = Some(max_seq.map_or(seq, |prev| prev.max(seq)));
        }
    }
    Ok(max_seq)
}

fn operation_might_exist(
    conn: &Connection,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    operation: OperationId,
) -> Result<bool, Fault> {
    let origin = ReceiptOrigin::of(operation);
    let base = if let Some(&cached) = caches.origin_max_op.get(&origin) {
        cached
    } else {
        let loaded = load_origin_max_op(conn, origin)?;
        caches.insert_origin_max_op(origin, loaded);
        loaded
    };
    let staged = delta.max_op_for(origin);
    let known_max = match (base, staged) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    Ok(known_max.is_some_and(|max_seq| operation.sequence().get() <= max_seq))
}

fn established(
    conn: &Connection,
    meta: &Meta,
    operation: OperationId,
) -> Result<Established, Fault> {
    if operation.incarnation() != meta.ledger.incarnation() {
        return Ok(Established::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed,
        )));
    }
    if operation.epoch() <= meta.collected_through && operation.epoch().get() != 0 {
        return Ok(Established::Outcome(
            StoreOutcome::RetiredOutcomeUnavailable,
        ));
    }
    if receipts::frontier(conn, meta, ReceiptOrigin::of(operation))?
        .is_some_and(|closure| operation.sequence() <= closure.through)
    {
        return Ok(Established::Outcome(
            StoreOutcome::RetiredOutcomeUnavailable,
        ));
    }
    if let Some(record) = read_operation(conn, operation)? {
        return Ok(Established::Outcome(match record.decision {
            Decision::Committed(facts) => StoreOutcome::Committed(facts),
            Decision::Rejected(reason) => StoreOutcome::RejectedCertain(reason),
        }));
    }
    if fenced(conn, operation)? {
        return Ok(Established::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::Fenced,
        )));
    }
    Ok(match meta.ledger.phase_of(operation.epoch()) {
        EpochPhase::Closed => {
            Established::Outcome(StoreOutcome::RejectedCertain(RejectReason::EpochClosed))
        }
        EpochPhase::Open | EpochPhase::Unopened => Established::Absent,
    })
}

/// The revision and state of a session, when it exists.
fn session_row(
    conn: &Connection,
    session: SessionId,
) -> Result<Option<(Revision, SessionState)>, Fault> {
    let row = conn
        .prepare_cached(
            "SELECT revision, state, expiry, opened_by, detached_by, deadline \
             FROM sessions WHERE id = ?1",
        )?
        .query_row([session.to_be_bytes().as_slice()], |row| {
            let binding = reader::optional_blob(row, 3, 32)?;
            Ok((
                blob(row, 0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                binding,
                reader::optional_blob(row, 4, 32)?,
                reader::optional_blob(row, 5, 8)?,
            ))
        })
        .optional()?;
    match row {
        None => Ok(None),
        Some((revision, state, expiry, binding, detached, deadline)) => {
            let policy = sessions::decode_expiry(expiry)?;
            let operation = detached
                .as_deref()
                .map(OperationId::from_be_slice)
                .transpose()
                .map_err(|_| Corrupt)?;
            let deadline = deadline.as_deref().map(blob_u64).transpose()?;
            match operation {
                None if deadline.is_none() => {}
                Some(operation)
                    if binding.is_some()
                        && (mqttiumd_contract::session::SessionDetachment {
                            operation,
                            deadline,
                        })
                        .valid_for(policy) => {}
                _ => return Err(Fault::Corrupt),
            }
            if let Some(bytes) = binding {
                OperationId::from_be_slice(&bytes).map_err(|_| Corrupt)?;
            }
            Ok(Some((
                Revision::new(blob_u64(&revision)?),
                code_session_state(state)?,
            )))
        }
    }
}

fn active_session(conn: &Connection, session: SessionId, revision: Revision) -> Guard<()> {
    match session_row(conn, session)? {
        Some((current, SessionState::Active)) if current == revision => Ok(()),
        _ => refused(RejectReason::PreconditionFailed),
    }
}

fn active_session_cached(
    conn: &Connection,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    session: SessionId,
    revision: Revision,
) -> Guard<()> {
    if delta.sessions_invalidated {
        return active_session(conn, session, revision);
    }
    if let Some(&(cached, _)) = caches.active_sessions.get(&session) {
        return if cached == revision {
            Ok(())
        } else {
            refused(RejectReason::PreconditionFailed)
        };
    }
    match session_row(conn, session)? {
        Some((current, SessionState::Active)) => {
            caches.active_sessions.insert(session, (current, None));
            if current == revision {
                Ok(())
            } else {
                refused(RejectReason::PreconditionFailed)
            }
        }
        _ => refused(RejectReason::PreconditionFailed),
    }
}

/// The client identifier and owner of a session a guard already checked,
/// read only by the paths that use them (a retained row's producer and its
/// owner, No Local, the subscriber of a retained replay) and kept with that
/// session's cached revision. One statement reads both.
fn session_client_cached(
    conn: &Connection,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    session: SessionId,
) -> Result<SessionIdentity, Fault> {
    if !delta.sessions_invalidated
        && let Some((_, Some(identity))) = caches.active_sessions.get(&session)
    {
        return Ok(identity.clone());
    }
    let identity = {
        let mut statement =
            conn.prepare_cached("SELECT client_id,owner FROM sessions WHERE id=?1")?;
        let mut rows = statement.query([session.to_be_bytes().as_slice()])?;
        let row = rows.next()?.ok_or(Fault::Corrupt)?;
        SessionIdentity {
            client_id: reader::copy_blob(row, 0, MAX_CLIENT_ID_BYTES)?.into(),
            owner: sessions::owner(row, 1)?.map(Into::into),
        }
    };
    if !delta.sessions_invalidated
        && let Some((_, cached)) = caches.active_sessions.get_mut(&session)
    {
        *cached = Some(identity.clone());
    }
    Ok(identity)
}

fn exists(conn: &Connection, sql: &str, key: &[u8]) -> Result<bool, Fault> {
    Ok(conn
        .prepare_cached(sql)?
        .query_row([key], |_| Ok(()))
        .optional()?
        .is_some())
}

/// A completed publication can lose its metadata while its admission receipt
/// remains an exact identity witness. Only this operation's scope can contain
/// either incoming identity; collected scopes can never execute again.
/// Metadata is live while either the inbound exchange or an obligation needs
/// it. Payload bytes are released separately with their final obligation.
fn discard_completed_publication(
    conn: &Connection,
    meta: &mut Meta,
    publication: &[u8],
) -> Result<(), Fault> {
    let mut statement = conn.prepare_cached(
        "DELETE FROM publications WHERE id = ?1
           AND NOT EXISTS (SELECT 1 FROM inbound WHERE publication = ?1)
           AND NOT EXISTS (SELECT 1 FROM obligations WHERE publication = ?1)
           AND NOT EXISTS (SELECT 1 FROM retained WHERE publication = ?1)
         RETURNING expiry_interval IS NOT NULL, length(topic)+coalesce(length(properties),0)",
    )?;
    publications_left(meta, statement.query([publication])?)
}

/// The publications a `DELETE` returned leave the account: of each one,
/// whether it had a Message Expiry Interval, and the bytes of its topic and
/// properties.
fn publications_left(meta: &mut Meta, mut deleted: rusqlite::Rows<'_>) -> Result<(), Fault> {
    while let Some(row) = deleted.next()? {
        publication_left(meta, row.get(0)?, row.get(1)?)?;
    }
    Ok(())
}

/// One of them.
fn publication_left(meta: &mut Meta, expiring: bool, own_bytes: i64) -> Result<(), Fault> {
    if expiring {
        meta.expiring_staged -= 1;
    }
    meta.accounts = u64::try_from(own_bytes)
        .ok()
        .and_then(|publication_bytes| {
            meta.accounts.released(Accounts {
                publication_bytes,
                ..Accounts::NONE
            })
        })
        .ok_or(Fault::Corrupt)?;
    Ok(())
}

/// Cached variant of `discard_completed_publication`: when the retained cache
/// is loaded, avoids scanning the unindexed `retained.publication` column and
/// skips the `DELETE` altogether while a retained row still holds `publication`.
fn discard_completed_publication_cached(
    conn: &Connection,
    meta: &mut Meta,
    caches: &StoreCaches,
    group_delta: &TxDelta,
    member_delta: &TxDelta,
    publication: PublicationId,
) -> Result<(), Fault> {
    match retained::holds_publication(caches, group_delta, member_delta, publication) {
        Some(true) => Ok(()),
        Some(false) => {
            let bytes = publication.to_be_bytes();
            let mut statement = conn.prepare_cached(
                "DELETE FROM publications WHERE id = ?1
                   AND NOT EXISTS (SELECT 1 FROM inbound WHERE publication = ?1)
                   AND NOT EXISTS (SELECT 1 FROM obligations WHERE publication = ?1)
                 RETURNING expiry_interval IS NOT NULL, length(topic)+coalesce(length(properties),0)",
            )?;
            publications_left(meta, statement.query([bytes.as_slice()])?)
        }
        None => discard_completed_publication(conn, meta, &publication.to_be_bytes()),
    }
}

fn stage_admission(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    member_delta: &mut TxDelta,
    admit: &AdmitPublication,
    payload: Option<&SharedBytes>,
) -> Guard<CommitFacts> {
    stage_publication(
        conn,
        meta,
        caches,
        delta,
        member_delta,
        Admission::from(admit),
        None,
        payload,
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "internal SQLite staging helper carries transaction context and member delta"
)]
fn stage_publication(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    member_delta: &mut TxDelta,
    admit: Admission<'_>,
    retained_mask: Option<&mqttiumd_contract::retained::RetainMask>,
    payload: Option<&SharedBytes>,
) -> Guard<CommitFacts> {
    stage_publication_with_claim(
        conn,
        meta,
        caches,
        delta,
        member_delta,
        admit,
        retained_mask,
        payload,
        &[],
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "internal SQLite staging helper carries transaction context and optional inline claims"
)]
fn stage_publication_with_claim(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    member_delta: &mut TxDelta,
    admit: Admission<'_>,
    retained_mask: Option<&mqttiumd_contract::retained::RetainMask>,
    payload: Option<&SharedBytes>,
    inline_claims: &[InlineClaim],
) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let operation = admit.operation;
    let same_scope = |incarnation, epoch, owner| {
        incarnation == operation.incarnation()
            && epoch == operation.epoch()
            && owner == operation.owner()
    };
    if !same_scope(
        admit.publication.incarnation(),
        admit.publication.epoch(),
        admit.publication.owner(),
    ) || !same_scope(
        admit.payload.id.incarnation(),
        admit.payload.id.epoch(),
        admit.payload.id.owner(),
    ) || admit
        .request
        .is_some_and(|request| !same_scope(request.incarnation(), request.epoch(), request.owner()))
    {
        return refused(failed);
    }
    let expired = if let Some(expiry) = admit.expiry {
        message_expiry::guard_observation(conn, expiry.observed)?;
        expiry.deadline().map_err(|_| Abort::Refused(failed))?;
        let anchor = sessions::clock(conn)?
            .ok_or(Abort::Refused(failed))?
            .reading;
        expiry.interval == 0
            || (anchor.tick >= expiry.observed.tick
                && matches!(
                    expiry.state(MessageTime {
                        domain: anchor.domain,
                        tick: anchor.tick
                    }),
                    Ok(ExpiryState::Expired)
                ))
    } else {
        false
    };
    let targets = admit.targets;
    if targets.len() > meta.limits.max_targets_per_admission
        || (admit.will_source.is_none() && admit.topic.len() > meta.limits.max_topic_bytes)
        || admit.route_revision != meta.route_revision
    {
        return refused(failed);
    }
    let Some(bytes) = payload else {
        return refused(failed);
    };
    let length = u64::try_from(bytes.len()).map_err(|_| Abort::Refused(failed))?;
    if length != admit.payload.length.get()
        || (admit.will_source.is_none() && bytes.len() > meta.limits.max_payload_bytes)
    {
        return refused(failed);
    }
    // The costs are part of the frozen recipe and must be the costs of
    // what it admits: the store releases exactly what it charged.
    // An inbound QoS 2 exchange: a Will at QoS 2 has none.
    let exactly_once = admit.qos == Qos::ExactlyOnce && admit.will_source.is_none();
    let reference_count = u64::try_from(targets.len()).map_err(|_| Abort::Refused(failed))?
        + u64::from(retained_mask.is_some() && length > 0);
    if admit.costs.payload_bytes != admit.payload.length
        || admit.costs.references.get() != reference_count
        || admit.costs.exchange_slots.get() != u64::from(exactly_once)
        || admit.costs.receipt_slots.get() != 1
    {
        return refused(failed);
    }
    if admit.will_source.is_none() {
        active_session_cached(
            conn,
            caches,
            delta,
            admit.source_session,
            admit.source_revision,
        )?;
    }

    let will_install_retained = retained_mask.is_some() && length > 0 && !expired;
    let reference_count = if expired { 0 } else { reference_count };
    // A publication is kept while an obligation, a retained value or an
    // exchange refers to it: without any there is no row to make.
    let kept = reference_count > 0 || exactly_once;
    let retained_warm = caches.retained.is_some();
    if retained_mask.is_some()
        && let Some(base) = caches.retained.as_ref()
        && retained::current_entry(base, delta, member_delta, admit.topic.as_slice()).is_some_and(
            |old| old.publication == admit.publication || old.payload == admit.payload.id,
        )
    {
        return refused(failed);
    }
    let check_pub_pk = !kept || (retained_mask.is_some() && !retained_warm);
    let check_payload_pk = reference_count == 0 || (retained_mask.is_some() && !retained_warm);
    if retained::single_identity_was_used(
        conn,
        meta,
        caches,
        delta,
        admit.operation,
        admit.publication,
        admit.payload.id,
        check_pub_pk,
        check_payload_pk,
    )? {
        return refused(failed);
    }

    // A payload identity names one payload, kept or not.
    let publication = admit.publication.to_be_bytes();
    let payload_id = admit.payload.id.to_be_bytes();
    let own_bytes = publication_bytes(
        admit.topic.as_slice(),
        admit.properties.map(std::sync::Arc::as_ref),
    );
    if retained_mask.is_some() {
        retained::prepare_mutation(
            conn,
            meta,
            caches,
            delta,
            member_delta,
            admit.topic.as_slice(),
            will_install_retained.then_some(length + own_bytes),
        )?;
    }
    let props_blob = if let Some(props) = admit.properties {
        props
            .check_payload(bytes.as_slice())
            .map_err(|_| Abort::Refused(failed))?;
        let mut encoded = Vec::new();
        props
            .encode_canonical(&mut encoded)
            .map_err(|_| Abort::Refused(failed))?;
        Some(encoded)
    } else {
        None
    };
    if kept {
        conn.prepare_cached(
            "INSERT INTO publications (id, operation, source, qos, retain, payload, topic, expiry_domain, expiry_tick, expiry_interval, properties)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )?
        .execute(params![
            publication.as_slice(),
            operation.to_be_bytes().as_slice(),
            admit.source_session.to_be_bytes().as_slice(),
            qos_code(admit.qos),
            i64::from(admit.retain),
            payload_id.as_slice(),
            admit.topic.as_slice(),
            admit.expiry.map(|e| e.observed.domain.to_vec()),
            admit.expiry.map(|e| u64_blob(e.observed.tick).to_vec()),
            admit.expiry.map(|e| i64::from(e.interval)),
            props_blob.as_deref(),
        ])
        .map(|_| ())
        .or_else(|e| map_publication_pk_conflict(conn, &publication, e, failed))?;
        if admit.expiry.is_some() {
            meta.expiring_staged += 1;
        }
    }
    // Its bytes are kept, and charged, while an obligation or a retained
    // value refers to them.
    if reference_count > 0
        && conn
            .prepare_cached(
                "INSERT INTO payloads (id, refs, length, bytes) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(id) DO NOTHING",
            )?
            .execute(params![
                payload_id.as_slice(),
                u64_blob(reference_count).as_slice(),
                u64_blob(length).as_slice(),
                bytes.as_slice(),
            ])?
            == 0
    {
        return refused(failed);
    }
    for (target_index, target) in targets.iter().enumerate() {
        active_session_cached(conn, caches, delta, target.session, target.session_revision)?;
        if expired {
            continue;
        }
        let delivery = target.delivery;
        let key = (
            delivery.publication.to_be_bytes(),
            i64::from(delivery.index),
        );
        if conn
            .prepare_cached(
                "INSERT INTO obligations (publication, idx, target, target_revision, qos, cause, phase, retain, order_rev)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(publication, idx) DO NOTHING",
            )?
            .execute(params![
                key.0.as_slice(),
                key.1,
                target.session.to_be_bytes().as_slice(),
                target.session_revision.to_be_bytes().as_slice(),
                qos_code(target.effective_qos),
                cause_code(target.cause),
                obligation_phase_code(mqttiumd_store_api::ObligationPhase::Pending),
                i64::from(retained_mask.is_some_and(|mask| mask.is_set(target_index))),
                meta.commit_revision().to_be_bytes().as_slice(),
            ])?
            == 0
        {
            return refused(failed);
        }
    }
    let mut claimed_count = 0u64;
    if !inline_claims.is_empty() {
        if expired {
            return refused(failed);
        }
        let mut prev_index: Option<u16> = None;
        for (pos, claim) in inline_claims.iter().enumerate() {
            if prev_index.is_some_and(|prev| claim.target_index <= prev) {
                return refused(failed);
            }
            prev_index = Some(claim.target_index);
            let Some(target) = targets.get(usize::from(claim.target_index)) else {
                return refused(failed);
            };
            if target.effective_qos == Qos::AtMostOnce {
                return refused(failed);
            }
            if inline_claims.len() <= 16
                && inline_claims[..pos].iter().any(|earlier| {
                    targets[usize::from(earlier.target_index)].session == target.session
                })
            {
                return refused(failed);
            }
            let delivery_pub = target.delivery.publication.to_be_bytes();
            let delivery_idx = i64::from(target.delivery.index);
            let target_bytes = target.session.to_be_bytes();
            if conn
                .prepare_cached(
                    "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
                     VALUES(?1,?2,?3,?4,?5,?6) \
                     ON CONFLICT(publication,idx) DO NOTHING \
                     ON CONFLICT(target,packet_id) DO NOTHING",
                )?
                .execute(params![
                    delivery_pub.as_slice(),
                    delivery_idx,
                    target_bytes.as_slice(),
                    target.session_revision.to_be_bytes().as_slice(),
                    i64::from(claim.packet_id.get()),
                    operation.to_be_bytes().as_slice(),
                ])?
                == 0
            {
                return refused(failed);
            }
            claimed_count += 1;
        }
        if inline_claims.len() > 16 {
            let mut seen = BTreeSet::new();
            for claim in inline_claims {
                if !seen.insert(targets[usize::from(claim.target_index)].session) {
                    return refused(failed);
                }
            }
        }
    }
    if exactly_once {
        // One admission per inbound exchange: an occupied slot is never
        // taken over, whatever generation the newcomer claims.
        let (packet_id, exchange) = admit.inbound.ok_or(Abort::Refused(failed))?;
        let session = admit.source_session.to_be_bytes();
        let packet = i64::from(packet_id.get());
        if conn
            .prepare_cached(
                "INSERT INTO inbound (session, packet_id, exchange, publication, phase)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(session, packet_id) DO NOTHING",
            )?
            .execute(params![
                session.as_slice(),
                packet,
                exchange_blob(exchange).as_slice(),
                publication.as_slice(),
                inbound_phase_code(InboundPhase::AwaitPubrel),
            ])?
            == 0
        {
            return refused(failed);
        }
    }
    let exchange_slots = ExchangeSlots::new(
        admit
            .costs
            .exchange_slots
            .get()
            .checked_add(claimed_count)
            .ok_or(Abort::Refused(failed))?,
    );
    charge(
        meta,
        Accounts {
            exchange_slots,
            receipt_slots: admit.costs.receipt_slots,
            publication_bytes: if kept { own_bytes } else { 0 },
            ..Accounts::message(admit.costs.payload_bytes, References::new(reference_count))
        },
    )?;
    if will_install_retained {
        // The producer's owner is copied here, at the retained write only.
        let producer = if let Some((client, owner)) = admit.will_source {
            SessionIdentity {
                client_id: std::sync::Arc::from(client),
                owner: owner.map(|owner| std::sync::Arc::from(owner.as_slice())),
            }
        } else {
            session_client_cached(conn, caches, delta, admit.source_session)?
        };
        retained::install(
            conn,
            member_delta,
            admit.topic.as_slice(),
            admit.publication,
            meta.commit_revision(),
            admit.source_session,
            admit.qos,
            admit.payload.id,
            length,
            own_bytes,
            admit.expiry,
            producer,
        )?;
    }
    Ok(match admit.inbound {
        Some((_, exchange)) => CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange,
        },
        None => CommitFacts::RetainedQos0Stored {
            publication: admit.publication,
        },
    })
}

fn stage_release(
    conn: &Connection,
    meta: &mut Meta,
    caches: &StoreCaches,
    group_delta: &TxDelta,
    member_delta: &TxDelta,
    release: &ReleaseInbound,
) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let session = release.source_session.to_be_bytes();
    let packet = i64::from(release.packet_id.get());
    let marker = conn
        .prepare_cached(
            "SELECT exchange, phase, publication \
             FROM inbound WHERE session = ?1 AND packet_id = ?2",
        )?
        .query_row(params![session.as_slice(), packet], |row| {
            Ok((
                blob(row, 0)?,
                row.get::<_, i64>(1)?,
                reader::copy_blob(row, 2, 32)?,
            ))
        })
        .optional()?;
    let publication = match marker {
        Some((exchange, phase, publication))
            if blob_exchange(&exchange)? == release.exchange
                && code_inbound_phase(phase)? == InboundPhase::AwaitPubrel =>
        {
            publication
        }
        _ => return refused(failed),
    };
    conn.prepare_cached("DELETE FROM inbound WHERE session = ?1 AND packet_id = ?2")?
        .execute(params![session.as_slice(), packet])?;
    meta.accounts.exchange_slots = meta
        .accounts
        .exchange_slots
        .checked_sub(ExchangeSlots::new(1))
        .ok_or(Abort::Refused(failed))?;
    // The receipt of the release holds a slot like every receipt.
    charge(meta, Accounts::RECEIPT)?;
    if let Ok(pub_id) = PublicationId::from_be_slice(&publication) {
        discard_completed_publication_cached(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            pub_id,
        )?;
    } else {
        discard_completed_publication(conn, meta, &publication)?;
    }
    Ok(CommitFacts::InboundReleased {
        exchange: release.exchange,
    })
}

/// Ends one obligation and releases exactly what it held.
fn end_obligation(
    conn: &Connection,
    meta: &mut Meta,
    publication: &[u8],
    index: i64,
) -> Result<(), Abort<AdminRefused>> {
    end_obligation_inner(conn, meta, publication, index, false, None)
}

fn end_obligation_inner(
    conn: &Connection,
    meta: &mut Meta,
    publication: &[u8],
    index: i64,
    outbound_removed: bool,
    retained_ctx: Option<(&StoreCaches, &TxDelta)>,
) -> Result<(), Abort<AdminRefused>> {
    let broken = Abort::Refused(AdminRefused::Inconsistent);
    let removed = if outbound_removed {
        1
    } else {
        conn.prepare_cached("DELETE FROM outbound WHERE publication=?1 AND idx=?2")?
            .execute(params![publication, index])?
    };
    if removed == 1 {
        meta.accounts.exchange_slots = meta
            .accounts
            .exchange_slots
            .checked_sub(ExchangeSlots::new(1))
            .ok_or(Abort::Refused(AdminRefused::Inconsistent))?;
    }
    conn.prepare_cached("DELETE FROM obligations WHERE publication = ?1 AND idx = ?2")?
        .execute(params![publication, index])?;
    let (payload, qos, retain, has_expiry, own_bytes) = {
        let mut statement = conn.prepare_cached(
            "SELECT payload, qos, retain, expiry_interval IS NOT NULL, \
             length(topic)+coalesce(length(properties),0) \
             FROM publications WHERE id = ?1",
        )?;
        let mut rows = statement.query([publication])?;
        let Some(row) = rows.next()? else {
            return Err(broken);
        };
        let payload: [u8; 32] = reader::borrow_blob(row, 0, 32)?
            .try_into()
            .map_err(|_| Corrupt)?;
        let qos: i64 = row.get(1)?;
        let retain: i64 = row.get(2)?;
        let has_expiry: bool = row.get(3)?;
        let own_bytes: i64 = row.get(4)?;
        (payload, qos, retain, has_expiry, own_bytes)
    };
    let (refs, length) = {
        let mut statement =
            conn.prepare_cached("SELECT refs, length FROM payloads WHERE id = ?1")?;
        let mut rows = statement.query([payload.as_slice()])?;
        let Some(row) = rows.next()? else {
            return Err(broken);
        };
        let refs = blob_u64(reader::borrow_blob(row, 0, 8)?)?;
        let length = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
        (refs, length)
    };
    let refs = refs
        .checked_sub(1)
        .ok_or(Abort::Refused(AdminRefused::Inconsistent))?;
    release_reference(meta, length, refs == 0).ok_or(Abort::Refused(AdminRefused::Inconsistent))?;
    if refs == 0 {
        conn.prepare_cached("DELETE FROM payloads WHERE id = ?1")?
            .execute([payload.as_slice()])?;
        if qos != qos_code(Qos::ExactlyOnce) && retain == 0 {
            let deleted = conn
                .prepare_cached(
                    "DELETE FROM publications WHERE id = ?1 \
                     AND NOT EXISTS (SELECT 1 FROM obligations WHERE publication = ?1)",
                )?
                .execute([publication])?;
            if deleted == 1 {
                publication_left(meta, has_expiry, own_bytes)?;
            }
            return Ok(());
        }
    } else {
        conn.prepare_cached("UPDATE payloads SET refs = ?2 WHERE id = ?1")?
            .execute(params![payload.as_slice(), u64_blob(refs).as_slice()])?;
        if retain == 0 {
            return Ok(());
        }
    }
    if let Some((caches, group_delta)) = retained_ctx
        && let Ok(pub_id) = PublicationId::from_be_slice(publication)
    {
        let empty = TxDelta::default();
        discard_completed_publication_cached(conn, meta, caches, group_delta, &empty, pub_id)?;
    } else {
        discard_completed_publication(conn, meta, publication)?;
    }
    Ok(())
}

fn admin_refused<T>(refusal: AdminRefused) -> Result<T, Abort<AdminRefused>> {
    Err(Abort::Refused(refusal))
}

fn stage_admin(
    conn: &Connection,
    meta: &mut Meta,
    command: AdminCommand,
) -> Result<AdminDone, Abort<AdminRefused>> {
    let active = session_state_code(SessionState::Active);
    match command {
        AdminCommand::CreateSession { client_id } => {
            if client_id.len() > MAX_CLIENT_ID_BYTES {
                return admin_refused(AdminRefused::ClientIdTooLong);
            }
            let duplicate = conn
                .prepare_cached("SELECT 1 FROM sessions WHERE state = ?1 AND client_id = ?2")?
                .query_row(params![active, client_id.as_slice()], |_| Ok(()))
                .optional()?
                .is_some();
            if duplicate {
                return admin_refused(AdminRefused::DuplicateClientId);
            }
            let count: i64 = conn
                .prepare_cached("SELECT count(*) FROM sessions WHERE state = ?1")?
                .query_row([active], |row| row.get(0))?;
            let count = usize::try_from(count).map_err(|_| Abort::Fault)?;
            if count >= meta.limits.max_sessions {
                return admin_refused(AdminRefused::TableFull);
            }
            let session = meta.next_session;
            meta.next_session = session
                .checked_next()
                .map_err(|_| Abort::Refused(AdminRefused::Exhausted))?;
            let revision = Revision::new(1);
            meta.sessions_staged += 1;
            conn.prepare_cached(
                "INSERT INTO sessions (id, revision, state, client_id, expiry, opened_by) \
                 VALUES (?1, ?2, ?3, ?4, 1, NULL)",
            )?
            .execute(params![
                session.to_be_bytes().as_slice(),
                revision.to_be_bytes().as_slice(),
                active,
                client_id.as_slice()
            ])?;
            Ok(AdminDone::SessionCreated { session, revision })
        }
        AdminCommand::AddRoute {
            topic,
            session,
            qos,
        } => {
            if topic.len() > meta.limits.max_topic_bytes {
                return admin_refused(AdminRefused::TopicTooLong);
            }
            if !mqttiumd_contract::topic::valid_filter(&topic) {
                return admin_refused(AdminRefused::Inconsistent);
            }
            match session_row(conn, session)? {
                Some((_, SessionState::Active)) => {}
                _ => return admin_refused(AdminRefused::UnknownSession),
            }
            let mut targets = Vec::new();
            {
                let mut statement = conn.prepare_cached(
                    "SELECT session, position FROM routes WHERE topic = ?1 ORDER BY position",
                )?;
                let mut rows = statement.query([topic.as_slice()])?;
                while let Some(row) = rows.next()? {
                    if targets.len() > meta.limits.max_route_targets {
                        return admin_refused(AdminRefused::TableFull);
                    }
                    targets.push((blob(row, 0)?, blob_u64(reader::borrow_blob(row, 1, 8)?)?));
                }
            }
            let target = session.to_be_bytes();
            if targets
                .iter()
                .any(|(existing, _)| existing.as_slice() == target)
            {
                return admin_refused(AdminRefused::DuplicateTarget);
            }
            if targets.len() >= meta.limits.max_route_targets
                || count_within(conn, "routes", meta.limits.max_subscriptions)?
                    >= meta.limits.max_subscriptions
                || counts::session_routes(conn, &meta.limits, session)?
                    >= meta.limits.max_subscriptions_per_session
            {
                return admin_refused(AdminRefused::TableFull);
            }
            let position = match targets.last() {
                Some((_, last)) => last
                    .checked_add(1)
                    .ok_or(Abort::Refused(AdminRefused::Exhausted))?,
                None => 0,
            };
            meta.routes_staged += 1;
            conn.prepare_cached(
                "INSERT INTO routes (topic, position, session, qos, options) \
                 VALUES (?1, ?2, ?3, ?4, 0)",
            )?
            .execute(params![
                topic.as_slice(),
                u64_blob(position).as_slice(),
                target.as_slice(),
                qos_code(qos)
            ])?;
            meta.route_revision = meta
                .route_revision
                .checked_next()
                .map_err(|_| Abort::Refused(AdminRefused::Exhausted))?;
            Ok(AdminDone::RouteAdded {
                route_revision: meta.route_revision,
            })
        }
        AdminCommand::DeleteSession { session } => {
            sessions::erase(conn, meta, session)?;
            Ok(AdminDone::SessionDeleted)
        }
        AdminCommand::CollectClosedEpochs { through } => {
            if meta.ledger.phase_of(through) != EpochPhase::Closed {
                return admin_refused(AdminRefused::EpochNotClosed);
            }
            if through > meta.collected_through {
                meta.collected_through = through;
            }
            let collected = meta.collected_through;
            // Epoch 0 is never opened, so never closed: its receipts and
            // fences are never retired.
            let retired = |operation: OperationId| {
                operation.epoch() <= collected && operation.epoch().get() != 0
            };
            let mut freed = 0u64;
            for table in ["operations", "fences"] {
                let mut doomed = Vec::new();
                {
                    let mut statement = conn.prepare_cached(&format!("SELECT id FROM {table}"))?;
                    let mut rows = statement.query([])?;
                    while let Some(row) = rows.next()? {
                        let id = blob(row, 0)?;
                        let operation =
                            OperationId::from_be_slice(&id).map_err(|_| Abort::Fault)?;
                        if retired(operation) {
                            doomed.push(id);
                        }
                    }
                }
                let mut delete =
                    conn.prepare_cached(&format!("DELETE FROM {table} WHERE id = ?1"))?;
                for id in doomed {
                    delete.execute([id.as_slice()])?;
                    freed = freed
                        .checked_add(1)
                        .ok_or(Abort::Refused(AdminRefused::Exhausted))?;
                }
            }
            // Every receipt and every fence holds one receipt slot.
            meta.accounts.receipt_slots = meta
                .accounts
                .receipt_slots
                .checked_sub(ReceiptSlots::new(freed))
                .ok_or(Abort::Refused(AdminRefused::Inconsistent))?;
            Ok(AdminDone::Collected)
        }
    }
}

/// Nothing certain can be said: a read failed, with the cause it gives.
fn unread(fault: &Fault) -> Applied {
    Applied::unknown(UnknownCause::Read(fault.read_error()))
}

/// The answer of the transaction that recorded the rejection of a command
/// for `reason`: its refusal says no receipt slot was left.
const fn rejection_answer<T>(recorded: &Txn<T, ()>, reason: RejectReason) -> Applied {
    match recorded {
        Txn::Committed(_) => Applied::rejection_recorded(reason),
        Txn::Refused(()) => Applied::unknown(UnknownCause::NoReceiptRoom),
        Txn::ReadFailed(error) => Applied::unknown(UnknownCause::Read(*error)),
        Txn::NotWritten(cause) => Applied::unknown(*cause),
    }
}

/// What is already established about an operation, before any guard.
enum Recognised {
    /// The operation is already decided, or nothing certain can be said:
    /// the answer, without a write.
    Settled(Applied),
    /// Nothing is established about the operation: it is to be decided,
    /// in an epoch of this phase.
    Absent(EpochPhase),
}

fn recognise_with_meta(
    conn: &Connection,
    meta: &Meta,
    command: &Command,
    canonical: &[u8],
    caches: &mut StoreCaches,
    delta: &TxDelta,
) -> Recognised {
    let settled = |settled| Recognised::Settled(Applied::settled(settled));
    let unknown = |cause| Recognised::Settled(Applied::unknown(cause));
    let unreadable = |fault: Fault| Recognised::Settled(unread(&fault));
    let recipe = command.recipe.get();
    let operation = recipe.operation();

    if operation.incarnation() != meta.ledger.incarnation() || recipe.is_wide() {
        return settled(Settled::Rejected(RejectReason::PreconditionFailed));
    }
    // Logical retirement wins even while a bounded sweep leaves physical rows.
    if operation.epoch() <= meta.collected_through && operation.epoch().get() != 0 {
        return settled(Settled::Retired);
    }
    let frontier = match receipts::frontier_cached(conn, meta, caches, ReceiptOrigin::of(operation))
    {
        Ok(frontier) => frontier,
        Err(fault) => return unreadable(fault),
    };
    if frontier.is_some_and(|closure| operation.sequence() <= closure.through) {
        return settled(Settled::Retired);
    }
    // 1. Recognise an operation that was already decided.
    // If loading the origin's operation/fence high-water mark fails (for
    // example due to an unrelated damaged fence row), fall back to the exact
    // primary-key lookups so existing receipts are still recognised.
    let might_exist = operation_might_exist(conn, caches, delta, operation).unwrap_or(true);
    if might_exist {
        let record = match read_operation(conn, operation) {
            Ok(record) => record,
            Err(fault) => return unreadable(fault),
        };
        if let Some(record) = record {
            let same_payload = match (recipe, &command.payload, record.decision) {
                (recipe, Some(bytes), Decision::Committed(_))
                    if retained::bounds(recipe)
                        .ok()
                        .flatten()
                        .is_some_and(|b| b.payload.is_some()) =>
                {
                    let payload_id = retained::bounds(recipe)
                        .ok()
                        .flatten()
                        .and_then(|b| b.payload)
                        .expect("guarded publication payload");
                    let stored: Result<Option<Vec<u8>>, _> = conn
                        .prepare_cached("SELECT bytes FROM payloads WHERE id = ?1")
                        .and_then(|mut statement| {
                            statement
                                .query_row([payload_id.to_be_bytes().as_slice()], |row| row.get(0))
                                .optional()
                        });
                    match stored {
                        Ok(stored) => stored.is_none_or(|stored| stored == bytes.as_slice()),
                        Err(error) => return unreadable(Fault::Sql(error)),
                    }
                }
                _ => true,
            };
            if record.recipe != canonical || !same_payload {
                return Recognised::Settled(Applied::violation(StoreViolation::RecipeMismatch));
            }
            return settled(Settled::from(record.decision));
        }
        match fenced(conn, operation) {
            Ok(true) => return settled(Settled::Rejected(RejectReason::Fenced)),
            Ok(false) => {}
            Err(fault) => return unreadable(fault),
        }
    }
    let phase = match meta.ledger.phase_of(operation.epoch()) {
        EpochPhase::Closed => {
            return settled(Settled::Rejected(RejectReason::EpochClosed));
        }
        phase => phase,
    };
    // Without room for a receipt, neither a decision nor a rejection can
    // be recorded.
    let class = Some(ReceiptClass::of(recipe));
    match receipts::capacity_with_frontier(conn, meta, operation, class, frontier) {
        Ok(true) => {}
        Ok(false) => return unknown(UnknownCause::NoReceiptRoom),
        Err(fault) => return unreadable(fault),
    }
    match will::receipt_capacity_cached(conn, canonical, caches, delta) {
        Ok(true) => {}
        Ok(false) => return unknown(UnknownCause::NoReceiptRoom),
        Err(fault) => return unreadable(fault),
    }
    Recognised::Absent(phase)
}

/// Stages a command of an open epoch: its guards, its capacities, every
/// row and its receipt. The caller owns the transaction or the savepoint
/// around it and undoes all of it on a refusal.
fn stage_command(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    group_delta: &TxDelta,
    member_delta: &mut TxDelta,
    command: &Command,
    canonical: &[u8],
) -> Guard<CommitFacts> {
    let recipe = command.recipe.get();
    let payload = command.payload.as_ref();
    let facts = match recipe {
        Recipe::AnnotatedPublication(annotated) => {
            let props = Some(&annotated.properties);
            match annotated.inner.as_ref() {
                Recipe::AdmitPublication(admit) => {
                    let mut a = Admission::from(admit);
                    a.properties = props;
                    stage_publication(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        a,
                        None,
                        payload,
                    )?
                }
                Recipe::ClaimedPublication(claimed) => {
                    let mut a = Admission::from(&claimed.admission);
                    a.properties = props;
                    stage_publication_with_claim(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        a,
                        None,
                        payload,
                        core::slice::from_ref(&claimed.claim),
                    )?
                }
                Recipe::MultiClaimedPublication(claimed) => {
                    let mut a = Admission::from(&claimed.admission);
                    a.properties = props;
                    stage_publication_with_claim(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        a,
                        None,
                        payload,
                        claimed.claims.as_slice(),
                    )?
                }
                Recipe::RetainedPublication(value) => {
                    let mut a = Admission::from(&value.admission);
                    a.properties = props;
                    stage_publication(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        a,
                        Some(&value.retain_targets),
                        payload,
                    )?
                }
                Recipe::RetainedQos0(value) => {
                    let mut a = Admission::from(value);
                    a.properties = props;
                    stage_publication(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        a,
                        Some(&value.retain_targets),
                        payload,
                    )?
                }
                Recipe::ExpiringPublication(value) => {
                    let (mut admit, mask) = match &value.admission {
                        ExpiringAdmission::Qos12(v) => (
                            Admission::from(&v.admission),
                            v.admission.retain.then_some(&v.retain_targets),
                        ),
                        ExpiringAdmission::Qos0(v) => (Admission::from(v), Some(&v.retain_targets)),
                        ExpiringAdmission::WideQos12(_) | ExpiringAdmission::WideQos0(_) => {
                            return refused(RejectReason::PreconditionFailed);
                        }
                    };
                    admit.expiry = Some(value.expiry);
                    admit.properties = props;
                    stage_publication(
                        conn,
                        meta,
                        caches,
                        group_delta,
                        member_delta,
                        admit,
                        mask,
                        payload,
                    )?
                }
                _ => return refused(RejectReason::PreconditionFailed),
            }
        }
        Recipe::WillPublication(value) => will::publish(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            value,
            payload,
        )?,
        Recipe::AdmitPublication(admit) => stage_admission(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            admit,
            payload,
        )?,
        Recipe::ClaimedPublication(claimed) => stage_publication_with_claim(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            Admission::from(&claimed.admission),
            None,
            payload,
            core::slice::from_ref(&claimed.claim),
        )?,
        Recipe::MultiClaimedPublication(claimed) => stage_publication_with_claim(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            Admission::from(&claimed.admission),
            None,
            payload,
            claimed.claims.as_slice(),
        )?,
        Recipe::RetainedPublication(value) => stage_publication(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            Admission::from(&value.admission),
            Some(&value.retain_targets),
            payload,
        )?,
        Recipe::RetainedQos0(value) => stage_publication(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            Admission::from(value),
            Some(&value.retain_targets),
            payload,
        )?,
        Recipe::ReplaySubscriptions(value) => {
            replay::subscribe(conn, meta, caches, group_delta, value, None)?
        }
        Recipe::TimedReplaySubscriptions(value) => replay::subscribe(
            conn,
            meta,
            caches,
            group_delta,
            &value.replay,
            Some(value.observed),
        )?,
        Recipe::ExpiringPublication(value) => {
            let (mut admit, mask) = match &value.admission {
                ExpiringAdmission::Qos12(v) => (
                    Admission::from(&v.admission),
                    v.admission.retain.then_some(&v.retain_targets),
                ),
                ExpiringAdmission::Qos0(v) => (Admission::from(v), Some(&v.retain_targets)),
                ExpiringAdmission::WideQos12(_) | ExpiringAdmission::WideQos0(_) => {
                    return refused(RejectReason::PreconditionFailed);
                }
            };
            admit.expiry = Some(value.expiry);
            stage_publication(
                conn,
                meta,
                caches,
                group_delta,
                member_delta,
                admit,
                mask,
                payload,
            )?
        }
        Recipe::MarkDeliveryStarted(command) => {
            pubsub::mark_started(conn, meta, caches, group_delta, command)?
        }
        Recipe::ExpireDelivery(command) => {
            pubsub::expire(conn, meta, caches, group_delta, command)?
        }
        Recipe::ReleaseInbound(release) => {
            stage_release(conn, meta, caches, group_delta, member_delta, release)?
        }
        Recipe::ChangeSubscriptions(command) => {
            pubsub::subscriptions(conn, meta, &mut caches.routes, command)?
        }
        Recipe::ClaimDelivery(command) => pubsub::claim(conn, meta, caches, group_delta, command)?,
        Recipe::FinishDelivery(command) => {
            pubsub::finish(conn, meta, caches, group_delta, command)?
        }
        Recipe::PreparePubrel(command) => {
            pubsub::prepare_pubrel(conn, meta, caches, group_delta, command)?
        }
        Recipe::ConsumeDelivery(command) => {
            pubsub::consume(conn, meta, caches, group_delta, command)?
        }
        Recipe::UpdateSubscriptions(command) => {
            pubsub::updates(conn, meta, &mut caches.routes, command)?
        }
        Recipe::SessionLifecycle(command) => {
            let facts = sessions::stage(conn, meta, &mut caches.sessions, command)?;
            member_delta.sessions_invalidated = true;
            facts
        }
        Recipe::WideAdmit(_) | Recipe::WideRetainedQos0(_) | Recipe::WideWill(_) => {
            return refused(RejectReason::PreconditionFailed);
        }
        Recipe::ReplayPage(command) => replay::page(conn, meta, caches, group_delta, command)?,
    };
    let operation = recipe.operation();
    insert_operation(conn, operation, canonical, Decision::Committed(facts))?;
    member_delta.record_op(ReceiptOrigin::of(operation), operation.sequence().get());
    if let Some(bounds) = retained::bounds(recipe)? {
        member_delta
            .witnesses
            .push((ReceiptOrigin::of(operation), bounds));
    }
    if will::is_open_will_recipe(canonical) {
        member_delta.open_receipts = member_delta.open_receipts.and(canonical.len());
    }
    Ok(facts)
}

/// Stages the receipt of a certain rejection: it holds a receipt slot, and
/// without one it refuses, so that nothing certain is announced.
fn stage_rejection(
    conn: &Connection,
    meta: &mut Meta,
    recipe: &Recipe,
    operation: OperationId,
    canonical: &[u8],
    reason: RejectReason,
    member_delta: &mut TxDelta,
) -> Result<(), Abort<()>> {
    charge(meta, Accounts::RECEIPT).map_err(|_| Abort::Refused(()))?;
    insert_operation(conn, operation, canonical, Decision::Rejected(reason))?;
    member_delta.record_op(ReceiptOrigin::of(operation), operation.sequence().get());
    if let Some(bounds) = retained::bounds(recipe).ok().flatten()
        && bounds.burned_when_refused()
    {
        member_delta
            .witnesses
            .push((ReceiptOrigin::of(operation), bounds));
    }
    if will::is_open_will_recipe(canonical) {
        member_delta.open_receipts = member_delta.open_receipts.and(canonical.len());
    }
    Ok(())
}

/// Opens a connection to `path` and checks, before anything is written,
/// that its schema version is `expected` (0 for a file to create).
/// The path of the writer's lock of the database at `path`.
#[must_use]
pub fn writer_lock_path(path: &Path) -> PathBuf {
    let mut file = path.as_os_str().to_os_string();
    file.push(".writer-lock");
    PathBuf::from(file)
}

/// Takes the writer's lock of the database at `path`, without waiting.
/// The lock file is created if it is missing and never truncated or
/// removed.
pub fn acquire_writer_lock(path: &Path) -> Result<WriterLease, OpenError> {
    writer_lock(path)
}

fn writer_lock(path: &Path) -> Result<WriterLease, OpenError> {
    let lock_path = writer_lock_path(path);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(OpenError::WriterLock)?;
    match file.try_lock() {
        Ok(()) => match LeaseDirectory::bind(path, &file) {
            Ok(directory) => Ok(WriterLease {
                file,
                lock_path,
                directory,
            }),
            Err(error) => {
                let _ = file.unlock();
                Err(OpenError::WriterLock(error))
            }
        },
        Err(TryLockError::WouldBlock) => Err(OpenError::WriterAlive),
        Err(TryLockError::Error(error)) => Err(OpenError::WriterLock(error)),
    }
}

/// The directory of a path: its parent, the current one for a bare name.
pub(crate) fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// What tells one directory from another: its device and inode.
#[cfg(unix)]
type DirId = (u64, u64);
/// What tells one directory from another: its canonical path.
#[cfg(not(unix))]
type DirId = PathBuf;

/// The identity of the directory (or file) `path` reaches now.
fn entry_id(path: &Path) -> std::io::Result<DirId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path)?;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        std::fs::canonicalize(path)
    }
}

/// The directory a writer lease was taken in, bound when it is taken: a
/// path given later names the lease's store only if it reaches this
/// directory, and the lease's own operations reach it through what it
/// holds, never through a path resolved against the working directory of
/// the moment.
#[derive(Debug)]
struct LeaseDirectory {
    /// The directory, held open when this process may read it. The SQLite
    /// store needs only search and write permission on its directory: one
    /// it may not list is reached through its canonical path.
    handle: Option<File>,
    /// Its absolute, canonical path when the lease was taken.
    path: PathBuf,
    /// Its identity.
    id: DirId,
    /// The file name of the database in it.
    name: std::ffi::OsString,
}

impl LeaseDirectory {
    /// Binds the directory of `path`, and checks that `lock`, the lock file
    /// just taken, is its entry: a working directory changed meanwhile
    /// would otherwise bind the lease to a directory whose lock it does not
    /// hold.
    fn bind(path: &Path, lock: &File) -> std::io::Result<Self> {
        let name = path
            .file_name()
            .ok_or_else(|| std::io::Error::other("store_path_without_file_name"))?
            .to_os_string();
        let parent = parent_dir(path);
        let handle = match File::open(parent) {
            Ok(handle) => Some(handle),
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => None,
            Err(error) => return Err(error),
        };
        let canonical = std::fs::canonicalize(parent)?;
        let id = entry_id(&canonical)?;
        let directory = Self {
            handle,
            path: canonical,
            id,
            name,
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let held = lock.metadata()?;
            let opened = match &directory.handle {
                Some(handle) => {
                    let opened = handle.metadata()?;
                    opened.is_dir() && (opened.dev(), opened.ino()) == directory.id
                }
                None => true,
            };
            if !opened || entry_id(&directory.entry(".writer-lock")?)? != (held.dev(), held.ino()) {
                return Err(std::io::Error::other("store_directory_changed"));
            }
        }
        #[cfg(not(unix))]
        let _ = lock;
        Ok(directory)
    }

    /// A path reaching this directory now. On Linux it goes through the
    /// descriptor held, which reaches the directory itself whatever its
    /// name is now; elsewhere, without a descriptor or without `/proc`,
    /// through its canonical path, while that path still reaches it.
    fn reach(&self) -> std::io::Result<PathBuf> {
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle
            && proc_route()
        {
            use std::os::fd::AsRawFd;
            let held = PathBuf::from(format!("/proc/self/fd/{}", handle.as_raw_fd()));
            if entry_id(&held).is_ok_and(|id| id == self.id) {
                return Ok(held);
            }
        }
        if entry_id(&self.path)? == self.id {
            Ok(self.path.clone())
        } else {
            Err(std::io::Error::other("store_directory_moved"))
        }
    }

    /// The path of `<name><suffix>` in this directory, reached through
    /// [`reach`](Self::reach).
    fn entry(&self, suffix: &str) -> std::io::Result<PathBuf> {
        let mut name = self.name.clone();
        name.push(suffix);
        Ok(self.reach()?.join(name))
    }

    /// Whether `path` names the database of this directory: the same file
    /// name, in a directory that is this one now.
    fn names(&self, path: &Path) -> bool {
        path.file_name() == Some(self.name.as_os_str())
            && entry_id(parent_dir(path)).is_ok_and(|id| id == self.id)
    }
}

#[cfg(test)]
thread_local! {
    /// Set by a test of this thread: the lease's directory is reached as
    /// without `/proc`.
    static NO_PROC_ROUTE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the lease's directory may be reached through `/proc`.
#[cfg(target_os = "linux")]
fn proc_route() -> bool {
    #[cfg(test)]
    if NO_PROC_ROUTE.with(std::cell::Cell::get) {
        return false;
    }
    true
}

/// Closing one descriptor does not release a lock while a descriptor inherited
/// across fork still refers to the same open file description. The logical
/// owner explicitly releases its lease; a transient child descriptor carries
/// no authority after that point. This guard always outlives the connection.
#[derive(Debug)]
pub struct WriterLease {
    pub(crate) file: File,
    lock_path: PathBuf,
    directory: LeaseDirectory,
}

impl WriterLease {
    /// Path of the lock file held by this lease.
    #[must_use]
    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }

    /// Whether `path` names the store of this lease: its file name, in the
    /// directory the lease was taken in, however `path` reaches it.
    pub(crate) fn holds(&self, path: &Path) -> bool {
        self.directory.names(path)
    }

    /// The path of the store's entry `<name><suffix>`, reached through the
    /// directory the lease was taken in.
    pub(crate) fn entry(&self, suffix: &str) -> Result<PathBuf, OpenError> {
        self.directory.entry(suffix).map_err(OpenError::WriterLock)
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        // If unlocking fails, closing the descriptor remains conservative:
        // another opener still has to acquire the exclusive kernel lock.
        let _ = self.file.unlock();
    }
}

/// Opens the database a new store is created in. A missing file is
/// created first with mode 0600: SQLite would create it 0644, and its
/// write-ahead and shared-memory files take the database's mode. An
/// existing file keeps its mode.
fn connect(path: &Path) -> Result<Connection, OpenError> {
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(OpenError::WriterLock(error)),
    }
    let conn = Connection::open(path)?;
    // One writer: a busy database is an error, never a wait.
    conn.busy_timeout(std::time::Duration::ZERO)?;
    Ok(conn)
}

/// The pages of a tree `quick_check` reads between two steps. One of
/// `payloads` leads to some six payloads, read whole: 24 MiB at most.
const CHECKED_PAGES: std::ffi::c_int = 4;

/// The instructions of SQLite a statement runs between two steps. A row takes
/// four at least: 25 payloads at most, 25 MiB.
const STATEMENT_STEPS: std::ffi::c_int = 100;

/// While the work of this thread is watched, the statements of `conn` count a
/// step every `every` instructions of SQLite, and the one under way ends when
/// the work must stop (`mqttiumd_store_api::progress`).
fn count_steps(conn: &mut Connection, every: std::ffi::c_int) -> rusqlite::Result<()> {
    if mqttiumd_store_api::progress::watched() {
        conn.progress_handler(every, Some(|| !mqttiumd_store_api::progress::advance()))?;
    }
    Ok(())
}

/// Sets WAL and `synchronous=FULL`, then reads back what is in force, the
/// engine version and its compile options.
fn settle(conn: &Connection) -> Result<Settings, OpenError> {
    let journal_mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::Setting {
            name: "journal_mode",
            read_back: journal_mode,
        });
    }
    conn.execute_batch("PRAGMA synchronous = FULL")?;
    let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::Setting {
            name: "journal_mode",
            read_back: journal_mode,
        });
    }
    if synchronous != 2 {
        return Err(OpenError::Setting {
            name: "synchronous",
            read_back: synchronous.to_string(),
        });
    }
    // Without it SQLite plans a statement with the value bound to its LIMIT
    // and compiles it again each time another value is bound: the statement
    // cache would keep nothing. Plans no longer read bound values; results
    // never depended on them.
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
    if !conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG)? {
        return Err(OpenError::Setting {
            name: "enable_qpsg",
            read_back: "0".to_owned(),
        });
    }
    let sqlite_version: String = conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))?;
    let mut compile_options = Vec::new();
    {
        let mut statement = conn.prepare("PRAGMA compile_options")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            compile_options.push(row.get::<_, String>(0)?);
        }
    }
    let user_version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    let wal_autocheckpoint: i64 =
        conn.query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))?;
    Ok(Settings {
        sqlite_version,
        compile_options,
        journal_mode,
        synchronous,
        user_version,
        page_size,
        wal_autocheckpoint,
        checkpoint_policy: "sqlite-autocheckpoint",
        kill_points: KILL_POINTS_ENABLED,
    })
}

/// `PRAGMA quick_check`: its first lines, `["ok"]` for a sound file. A
/// damage the check itself trips over is a report too, not an SQL error.
fn quick_check(conn: &Connection) -> Result<Vec<String>, OpenError> {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut report = Vec::new();
        let mut statement = conn.prepare("PRAGMA quick_check")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if report.len() < 8 {
                let value = row.get_ref(0)?;
                let ok = matches!(value, rusqlite::types::ValueRef::Text(bytes) if bytes == b"ok");
                report.push(
                    if ok {
                        "ok"
                    } else {
                        "SQLite integrity check rejected the image"
                    }
                    .to_owned(),
                );
            }
        }
        Ok(report)
    };
    match run() {
        Ok(report) => Ok(report),
        Err(rusqlite::Error::SqliteFailure(failure, _))
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
            ) =>
        {
            Ok(vec!["SQLite integrity check rejected the image".to_owned()])
        }
        Err(error) => Err(OpenError::Sql(error)),
    }
}

/// Aggregated per-SQL statement profile counters (`stmt-trace` feature only).
#[cfg(feature = "stmt-trace")]
#[derive(Clone, Copy, Debug, Default)]
pub struct StmtProfileStat {
    pub calls: u64,
    pub uncached_parses: u64,
    pub reprepares: u64,
    pub total_ns: u64,
    pub vm_steps: u64,
    pub fullscans: u64,
    pub sorts: u64,
    pub autoindex: u64,
    last_run: u64,
    last_reprepares: u64,
    last_vm_steps: u64,
    last_fullscans: u64,
    last_sorts: u64,
    last_autoindex: u64,
}

/// The SQLite store. The connection is the only writer of its file.
pub struct SqliteStore {
    conn: Connection,
    caches: RefCell<StoreCaches>,
    /// What the last page of a recovery established of the state it read
    /// (`RecoveryScan`).
    recovery_scan: RefCell<Option<RecoveryScan>>,
    settings: Settings,
    durability: Durability,
    /// Whether the last `transact` stopped on what can pass by itself: a
    /// file another connection holds when the transaction begins, or no
    /// room (`SQLITE_FULL`), whether a statement or the `COMMIT` meets it.
    /// Nothing is durable then, after a `COMMIT` either: the engine reports
    /// the want of room for a write to the log it could not make, and the
    /// commit record is the last it makes.
    /// This rests on the default VFS without `psow=0`.
    passes: bool,
    /// Whether a message-expiry sweep can find anything, known without a
    /// query: read at opening, then moved only by committed transactions.
    expiry: ExpirySummary,
    /// The limits of this run, when they are not those the file holds: the
    /// opening of its epoch writes them.
    next_limits: Option<Limits>,
    /// The writer's lock, held while the store lives. Declared last: the
    /// fields drop in order, so the connection is closed, and its last
    /// checkpoint done, before another writer can take the lock.
    #[cfg(feature = "kill-points")]
    kill_hook: kill_points::Shared,
    #[cfg(feature = "kill-points")]
    receipt_hook: receipt_points::Shared,
    #[cfg(feature = "kill-points")]
    autocheckpoint_before_hook: Option<i64>,
    _writer_lock: WriterLease,
}

/// An existing data set, checked and read under the writer's lease by a
/// connection that cannot write: a start that refuses it leaves it as it was.
#[derive(Debug)]
pub struct StoredState {
    path: PathBuf,
    expected: i64,
    /// Whether the file has a write-ahead log.
    logged: bool,
    lock: WriterLease,
}

impl StoredState {
    /// Checks the data set at `path` and reads its whole state.
    pub fn read(
        path: &Path,
        policy: Option<&StoragePolicy>,
    ) -> Result<(DurableState, Self), OpenError> {
        Self::read_as(path, policy)
    }

    fn read_as<P: ReadPayload>(
        path: &Path,
        policy: Option<&StoragePolicy>,
    ) -> Result<(DurableState<P>, Self), OpenError> {
        let (stored, mut conn) = Self::checked(path, policy)?;
        count_steps(&mut conn, STATEMENT_STEPS)?;
        let read = conn.unchecked_transaction()?;
        let state = read_snapshot(&read, ReadBudget::complete())
            .map_err(|fault| OpenError::Read(fault.read_error()))?;
        drop(read);
        Ok((state, stored))
    }

    /// Checks the data set at `path`, whose state is not needed.
    fn check(path: &Path, policy: Option<&StoragePolicy>) -> Result<Self, OpenError> {
        Self::checked(path, policy).map(|(stored, _)| stored)
    }

    /// The version of the data set, its policy, and every page of the file,
    /// not only those opening reads.
    fn checked(
        path: &Path,
        policy: Option<&StoragePolicy>,
    ) -> Result<(Self, Connection), OpenError> {
        let expected = security::version(policy);
        let lock = writer_lock(path)?;
        let read_only = || version_of(path, OpenFlags::SQLITE_OPEN_READ_ONLY);
        let (mut conn, version) = match read_only() {
            // A run stopped in the middle of a change of the file, as that of
            // its journal mode (`settle`). A connection that may write takes
            // the last committed content back from the journal, and no other
            // reads the file before.
            Err(error)
                if error.sqlite_error().is_some_and(|error| {
                    error.extended_code == rusqlite::ffi::SQLITE_READONLY_ROLLBACK
                }) =>
            {
                drop(version_of(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?);
                read_only()?
            }
            read => read?,
        };
        if version != expected {
            return Err(OpenError::SchemaVersion(version));
        }
        if let Some(policy) = policy {
            policy.verify(&conn)?;
        }
        count_steps(&mut conn, CHECKED_PAGES)?;
        let report = quick_check(&conn)?;
        if report != ["ok"] {
            return Err(OpenError::Integrity(report.join("\n")));
        }
        let journal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let stored = Self {
            path: path.to_path_buf(),
            expected,
            logged: journal.eq_ignore_ascii_case("wal"),
            lock,
        };
        Ok((stored, conn))
    }

    /// Opens the data set for writing.
    pub fn open(self) -> Result<SqliteStore, OpenError> {
        let conn = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::ZERO)?;
        SqliteStore::verified(self.lock, conn, self.expected)
    }

    /// Hands the file over to another engine, under the same lease, with what
    /// a killed run left in its write-ahead log. A file that has no such log,
    /// as an image, is not opened for writing: that would give it one, through
    /// a journal, for nothing.
    pub fn into_lease(self) -> Result<WriterLease, OpenError> {
        if self.logged {
            return self.open()?.into_lease();
        }
        Ok(self.lock)
    }
}

/// A connection to the file at `path`, and the version the file holds.
fn version_of(path: &Path, access: OpenFlags) -> rusqlite::Result<(Connection, i64)> {
    let conn = Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    let version = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    Ok((conn, version))
}

/// Whether a message-expiry sweep can find anything, without a query. The
/// writer's lease makes this connection the only one that writes, so an
/// exact count stays exact while every commit applies what its transaction
/// staged in `Meta::expiring_staged`. Whenever the count is not known (at
/// opening, after a commit whose call failed, on an impossible step) the
/// summary owes one complete, contiguous pass of the sweep: the pass checks
/// every stored publication, and the transaction of its last page counts
/// them again, as many as the format admits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ExpirySummary {
    /// The stored publications with a Message Expiry Interval.
    Exact(u64),
    /// Not known. `through` is the last publication visited by a pass that
    /// started from the first one, page after page; `None` before it.
    Owed { through: Option<ExpiryCursor> },
}

impl ExpirySummary {
    const UNKNOWN: Self = Self::Owed { through: None };

    /// At opening: exact only for a data set without publications, whose
    /// test reads at most one row.
    fn opened(conn: &Connection) -> rusqlite::Result<Self> {
        let any: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM publications)", [], |row| {
            row.get(0)
        })?;
        Ok(if any { Self::UNKNOWN } else { Self::Exact(0) })
    }

    /// After a `COMMIT` was called with `staged` expiring rows: applied
    /// when it returned success; when it failed the transaction may be
    /// durable, and a change it staged is no longer known.
    fn settle(&mut self, staged: i64, committed: bool) {
        if let Self::Exact(count) = *self {
            *self = counts::settled(count, staged, committed).map_or(Self::UNKNOWN, Self::Exact);
        }
    }

    /// Whether a page that starts `after` continues the owed pass.
    fn continues(self, after: Option<ExpiryCursor>) -> bool {
        match self {
            Self::Exact(_) => false,
            Self::Owed { through } => after.is_none() || after == through,
        }
    }

    /// Records a page read to its end; `recount` is what the transaction
    /// of a page that ends a contiguous pass counted, if it could.
    fn swept(
        &mut self,
        after: Option<ExpiryCursor>,
        next: Option<ExpiryCursor>,
        recount: Option<u64>,
    ) {
        if !self.continues(after) {
            return;
        }
        *self = match (next, recount) {
            (Some(next), _) => Self::Owed {
                through: Some(next),
            },
            (None, Some(count)) => Self::Exact(count),
            (None, None) => Self::UNKNOWN,
        };
    }

    fn can_expire(self) -> bool {
        self != Self::Exact(0)
    }
}

/// The publications with a Message Expiry Interval, when the data set holds
/// at most `limit` publications; read in the transaction of a sweep.
fn recount_expiring(conn: &Connection, limit: usize) -> Option<u64> {
    let bound = i64::try_from(limit.checked_add(1)?).ok()?;
    let (all, expiring): (i64, i64) = conn
        .query_row(
            "SELECT count(*), count(expiry_interval) \
             FROM (SELECT expiry_interval FROM publications LIMIT ?1)",
            [bound],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()?;
    if all >= bound {
        return None;
    }
    u64::try_from(expiring).ok()
}

#[cfg(test)]
mod expiry_summary_tests {
    use super::{ExpirySummary, recount_expiring};
    use rusqlite::Connection;

    fn table(rows: &[Option<i64>]) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE publications (expiry_interval INTEGER)")
            .unwrap();
        for row in rows {
            conn.execute("INSERT INTO publications VALUES (?1)", [row])
                .unwrap();
        }
        conn
    }

    #[test]
    fn the_recount_reads_at_most_its_bound() {
        let conn = table(&[Some(1), None, None]);
        assert_eq!(recount_expiring(&conn, 2), None, "one row above the bound");
        assert_eq!(recount_expiring(&conn, 3), Some(1));
        assert_eq!(recount_expiring(&table(&[]), 0), Some(0));
    }

    #[test]
    fn opening_counts_nothing_and_owes_a_pass_when_publications_exist() {
        assert_eq!(
            ExpirySummary::opened(&table(&[])).unwrap(),
            ExpirySummary::Exact(0)
        );
        assert_eq!(
            ExpirySummary::opened(&table(&[None])).unwrap(),
            ExpirySummary::UNKNOWN
        );
    }

    #[test]
    fn an_uncertain_or_impossible_step_owes_a_pass() {
        let settled = |start, staged, committed| {
            let mut summary = ExpirySummary::Exact(start);
            summary.settle(staged, committed);
            summary
        };
        assert_eq!(settled(1, 1, true), ExpirySummary::Exact(2));
        assert_eq!(settled(1, -1, true), ExpirySummary::Exact(0));
        assert_eq!(settled(0, -1, true), ExpirySummary::UNKNOWN, "underflow");
        assert_eq!(settled(2, 1, false), ExpirySummary::UNKNOWN, "ambiguous");
        assert_eq!(settled(2, 0, false), ExpirySummary::Exact(2));
    }
}

impl std::fmt::Debug for SqliteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteStore")
            .field("settings", &self.settings)
            .field("durability", &self.durability)
            .field("ledger", &"decoded on each read")
            .finish_non_exhaustive()
    }
}

impl SqliteStore {
    /// Creates an empty data set in a file that holds no database yet. No
    /// epoch is open in it.
    pub fn create(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
    ) -> Result<Self, OpenError> {
        Self::create_with_policy(path, incarnation, limits, None)
    }

    /// Creates a new authenticated data set with an immutable owner registry.
    pub fn create_secured(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: &StoragePolicy,
    ) -> Result<Self, OpenError> {
        Self::create_with_policy(path, incarnation, limits, Some(policy))
    }

    fn create_with_policy(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: Option<&StoragePolicy>,
    ) -> Result<Self, OpenError> {
        let expected = security::version(policy);
        if let Some(policy) = policy {
            policy.validate()?;
        }
        let lock = writer_lock(path)?;
        let mut conn = connect(path)?;
        let tables: i64 =
            conn.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if tables != 0 || version != 0 {
            return Err(OpenError::NotEmpty);
        }
        settle(&conn)?;
        let meta = Meta {
            ledger: EpochLedger::fresh(incarnation),
            collected_through: RunEpoch::new(0),
            revision: 0,
            limits,
            accounts: Accounts::default(),
            before: Accounts::default(),
            next_session: SessionId::new(1),
            route_revision: Revision::new(0),
            expiring_staged: 0,
            sessions_staged: 0,
            routes_staged: 0,
        };
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(schema::CREATE)?;
        create_meta(&tx, &meta).map_err(|_| OpenError::Corrupt)?;
        if let Some(policy) = policy {
            policy.install(&tx)?;
        }
        tx.pragma_update(None, "user_version", expected)?;
        tx.commit()?;
        Self::verified(lock, conn, expected)
    }

    /// Opens an existing data set: its schema version is checked before
    /// anything is written, then the settings are set and read back, and
    /// its durable values are decoded.
    pub fn open(path: &Path) -> Result<Self, OpenError> {
        StoredState::check(path, None)?.open()
    }

    /// Opens a secured file only when the complete authorization policy matches.
    pub fn open_secured(path: &Path, policy: &StoragePolicy) -> Result<Self, OpenError> {
        StoredState::check(path, Some(policy))?.open()
    }

    /// Opens an existing data set under the limits of this run, which become
    /// its own if they admit what it holds, in the transaction that opens the
    /// epoch of the run. Its whole state, without the bytes of its payloads,
    /// is read for that before the file is opened for writing, and returned.
    pub fn open_under(
        path: &Path,
        run: impl Into<RunLimits>,
        policy: Option<&StoragePolicy>,
    ) -> Result<(Self, DurableState<PayloadSize>), OpenError> {
        let run = run.into();
        let (state, stored) = StoredState::read_as(path, policy)?;
        run.admit(&state.limits, &Held::of(&state))
            .map_err(OpenError::OverLimit)?;
        let mut store = stored.open()?;
        store.next_limits = (state.limits != run.limits).then_some(run.limits);
        Ok((store, state))
    }

    /// Installs a `sqlite3_trace_v2(SQLITE_TRACE_PROFILE)` collector for
    /// statement-level profiling in test/bench builds (`stmt-trace` feature).
    #[cfg(feature = "stmt-trace")]
    pub fn install_stmt_profile(
        &mut self,
        sink: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, StmtProfileStat>>>,
    ) -> rusqlite::Result<()> {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        self.conn.trace_v2(
            TraceEventCodes::SQLITE_TRACE_PROFILE,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Profile(stmt, dur) = event {
                    let sql = stmt.sql().split_whitespace().collect::<Vec<_>>().join(" ");
                    let run = u64::try_from(stmt.get_status(rusqlite::StatementStatus::Run))
                        .unwrap_or_default();
                    let reprepares =
                        u64::try_from(stmt.get_status(rusqlite::StatementStatus::RePrepare))
                            .unwrap_or_default();
                    let vm_steps =
                        u64::try_from(stmt.get_status(rusqlite::StatementStatus::VmStep))
                            .unwrap_or_default();
                    let fullscans =
                        u64::try_from(stmt.get_status(rusqlite::StatementStatus::FullscanStep))
                            .unwrap_or_default();
                    let sorts = u64::try_from(stmt.get_status(rusqlite::StatementStatus::Sort))
                        .unwrap_or_default();
                    let autoindex =
                        u64::try_from(stmt.get_status(rusqlite::StatementStatus::AutoIndex))
                            .unwrap_or_default();
                    if let Ok(mut map) = sink.lock() {
                        let entry = map.entry(sql).or_default();
                        entry.calls += 1;
                        entry.total_ns += u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
                        let freshly_prepared = run <= 1 || run <= entry.last_run;
                        if freshly_prepared {
                            entry.uncached_parses += 1;
                            entry.reprepares += reprepares;
                            entry.vm_steps += vm_steps;
                            entry.fullscans += fullscans;
                            entry.sorts += sorts;
                            entry.autoindex += autoindex;
                        } else {
                            entry.reprepares += reprepares.saturating_sub(entry.last_reprepares);
                            entry.vm_steps += vm_steps.saturating_sub(entry.last_vm_steps);
                            entry.fullscans += fullscans.saturating_sub(entry.last_fullscans);
                            entry.sorts += sorts.saturating_sub(entry.last_sorts);
                            entry.autoindex += autoindex.saturating_sub(entry.last_autoindex);
                        }
                        entry.last_run = run;
                        entry.last_reprepares = reprepares;
                        entry.last_vm_steps = vm_steps;
                        entry.last_fullscans = fullscans;
                        entry.last_sorts = sorts;
                        entry.last_autoindex = autoindex;
                    }
                }
            }),
        )
    }

    /// Removes any active statement profile trace hook.
    #[cfg(feature = "stmt-trace")]
    pub fn clear_stmt_profile(&mut self) -> rusqlite::Result<()> {
        self.conn.trace_v2(
            rusqlite::trace::TraceEventCodes::empty(),
            None::<fn(rusqlite::trace::TraceEvent<'_>)>,
        )
    }

    /// Reads the durable state of the file at `path` without the writer,
    /// for an inspector outside the process that writes it.
    ///
    /// The file is opened read-only (`SQLITE_OPEN_READ_ONLY`, the flag of
    /// `mode=ro`; never `immutable`, which would read without locks while
    /// the WAL changes). No pragma that writes is set and no checkpoint is
    /// run. The whole state is read in one read transaction, which ends,
    /// and the connection is closed, before this returns: the inspector
    /// holds nothing that would keep the writer's checkpoint back. It does
    /// not take the writer's lock, and reads while a writer lives.
    pub fn inspect(path: &Path) -> Result<DurableState, ReadError> {
        Self::inspect_with_budget(path, ReadBudget::SNAPSHOT)
    }

    /// Bounded inspection uses the same frozen read and budget as the writer.
    pub fn inspect_with_budget(path: &Path, budget: ReadBudget) -> Result<DurableState, ReadError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|error| reader::sql_error(&error))?;
        conn.busy_timeout(std::time::Duration::from_secs(1))
            .map_err(|error| reader::sql_error(&error))?;
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|error| reader::sql_error(&error))?;
        if version != SCHEMA_VERSION {
            return Err(ReadError::InvalidData);
        }
        let read = conn
            .unchecked_transaction()
            .map_err(|error| reader::sql_error(&error))?;
        let state = read_snapshot(&read, budget).map_err(|fault| fault.read_error())?;
        read.commit().map_err(|error| reader::sql_error(&error))?;
        Ok(state)
    }

    // Parameters drop in reverse order on an early error: close/checkpoint
    // SQLite before releasing the lease, as the fields of a live store do.
    fn verified(lock: WriterLease, mut conn: Connection, expected: i64) -> Result<Self, OpenError> {
        count_steps(&mut conn, STATEMENT_STEPS)?;
        // Every statement of the store stays compiled: the default cache
        // of the binding is smaller than the set a single command uses.
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        let settings = settle(&conn)?;
        if settings.user_version != expected {
            return Err(OpenError::SchemaVersion(settings.user_version));
        }
        read_meta(&conn).map_err(|fault| OpenError::Read(fault.read_error()))?;
        let expiry = ExpirySummary::opened(&conn)?;
        Ok(Self {
            conn,
            caches: RefCell::new(StoreCaches::default()),
            recovery_scan: RefCell::new(None),
            settings,
            durability: Durability::Available,
            passes: false,
            expiry,
            next_limits: None,
            #[cfg(feature = "kill-points")]
            kill_hook: kill_points::Shared::default(),
            #[cfg(feature = "kill-points")]
            receipt_hook: receipt_points::Shared::default(),
            #[cfg(feature = "kill-points")]
            autocheckpoint_before_hook: None,
            _writer_lock: lock,
        })
    }

    /// The start-up is over: the statements that follow are not counted.
    pub fn end_opening(&mut self) -> Result<(), ReadError> {
        self.conn
            .progress_handler(0, None::<fn() -> bool>)
            .map_err(|error| reader::sql_error(&error))
    }

    /// The durable state, with a stable read cause rather than a panic.
    pub fn try_snapshot(&self) -> Result<DurableState, ReadError> {
        self.snapshot()
    }

    /// The durable state without the bytes of its payloads, which may be more
    /// than the memory holds.
    pub fn snapshot_sizes(&self) -> Result<DurableState<PayloadSize>, ReadError> {
        self.read_snapshot(ReadBudget::complete())
            .map_err(|fault| fault.read_error())
    }

    /// Closes SQLite while retaining the exclusive writer lease, allowing
    /// another engine (such as the volatile store) to assume ownership of
    /// the file with no lock gap.
    ///
    /// That engine replaces the database file and deletes its write-ahead
    /// log. The log is therefore emptied into the file first: the close
    /// does it only when no other connection, a reader, is open. A reader
    /// that holds the log back makes the hand-over fail as unavailable.
    fn into_lease(self) -> Result<WriterLease, OpenError> {
        let Self {
            conn, _writer_lock, ..
        } = self;
        let held_back: i64 =
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if held_back != 0 {
            return Err(OpenError::Read(ReadError::Unavailable));
        }
        conn.close().map_err(|(_, error)| OpenError::Sql(error))?;
        Ok(_writer_lock)
    }

    /// Sets the function the store calls at each kill point, or removes it.
    ///
    /// Installation order is explicit: disable SQLite's autocheckpoint,
    /// read back zero, then install the WAL hook. The hook reports the
    /// committed transaction and performs no checkpoint. Removing it first
    /// removes the WAL callback, then restores the saved autocheckpoint
    /// threshold. A PRAGMA alone cannot prove the callback is installed;
    /// the kill-point tests observe actual callback invocations.
    #[cfg(feature = "kill-points")]
    pub fn set_kill_hook(&mut self, hook: Option<kill_points::Hook>) -> Result<(), OpenError> {
        use kill_points::{KillPoint, pass};
        let armed = hook.is_some();
        if armed {
            let threshold = self
                .autocheckpoint_before_hook
                .unwrap_or(self.settings.wal_autocheckpoint);
            self.conn.pragma_update(None, "wal_autocheckpoint", 0)?;
            let read_back: i64 = self
                .conn
                .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))?;
            if read_back != 0 {
                return Err(OpenError::Setting {
                    name: "wal_autocheckpoint",
                    read_back: read_back.to_string(),
                });
            }
            *self
                .kill_hook
                .lock()
                .expect("kill callback is not poisoned") = hook;
            let shared = std::sync::Arc::clone(&self.kill_hook);
            self.conn.wal_hook(Some(
                move |_wal: &mut rusqlite::hooks::Wal, _frames: std::ffi::c_int| {
                    pass(&shared, KillPoint::CommitLogged);
                    Ok(())
                },
            ))?;
            self.autocheckpoint_before_hook = Some(threshold);
            self.settings.wal_autocheckpoint = read_back;
            self.settings.checkpoint_policy = "disabled-while-kill-hook-armed";
        } else {
            self.conn.wal_hook(
                None::<fn(&mut rusqlite::hooks::Wal, std::ffi::c_int) -> rusqlite::Result<()>>,
            )?;
            *self
                .kill_hook
                .lock()
                .expect("kill callback is not poisoned") = None;
            let threshold = self
                .autocheckpoint_before_hook
                .unwrap_or(self.settings.wal_autocheckpoint);
            self.conn
                .pragma_update(None, "wal_autocheckpoint", threshold)?;
            self.settings.wal_autocheckpoint =
                self.conn
                    .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))?;
            self.autocheckpoint_before_hook = None;
            self.settings.checkpoint_policy = "sqlite-autocheckpoint";
        }
        Ok(())
    }

    /// Installs barriers carrying the real control, never a fabricated command.
    #[cfg(feature = "kill-points")]
    pub fn set_receipt_hook(&mut self, hook: Option<receipt_points::Hook>) {
        if let Ok(mut installed) = self.receipt_hook.lock() {
            *installed = hook;
        }
    }

    fn collect_receipts_transaction(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        let failing = self.durability == Durability::Failing;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| reader::sql_error(&error))?;
        let mut meta = read_meta(&tx).map_err(|fault| fault.read_error())?;
        let (reply, changed) =
            receipts::prepare(&tx, &mut meta, collection).map_err(|fault| fault.read_error())?;
        if !changed {
            return Ok(reply);
        }
        let Some(revision) = meta.revision.checked_add(1) else {
            return Ok(ReceiptCollectionReply::Refused(
                mqttiumd_contract::receipts::ReceiptCollectionRefusal::Exhausted,
            ));
        };
        meta.revision = revision;
        write_meta(&tx, &meta).map_err(|fault| fault.read_error())?;
        #[cfg(feature = "kill-points")]
        receipt_points::pass(
            &self.receipt_hook,
            receipt_points::ReceiptPoint::ClosePrepared,
            collection,
        );
        if failing {
            return Ok(ReceiptCollectionReply::PendingOrUnknown);
        }
        if tx.commit().is_err() {
            self.caches.get_mut().clear_receipt_caches();
            return Ok(ReceiptCollectionReply::PendingOrUnknown);
        }
        self.caches.get_mut().clear_receipt_caches();
        #[cfg(feature = "kill-points")]
        receipt_points::pass(
            &self.receipt_hook,
            receipt_points::ReceiptPoint::CloseCommitted,
            collection,
        );
        Ok(reply)
    }

    fn collect_closed_receipts_transaction(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        let failing = self.durability == Durability::Failing;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| reader::sql_error(&error))?;
        let mut meta = read_meta(&tx).map_err(|fault| fault.read_error())?;
        let (reply, changed) = receipts::prepare_closed(&tx, &mut meta, collection)
            .map_err(|fault| fault.read_error())?;
        if !changed {
            return Ok(reply);
        }
        let Some(revision) = meta.revision.checked_add(1) else {
            return Ok(ClosedReceiptReply::Refused(
                mqttiumd_contract::receipts::ReceiptCollectionRefusal::Exhausted,
            ));
        };
        meta.revision = revision;
        write_meta(&tx, &meta).map_err(|fault| fault.read_error())?;
        if failing || tx.commit().is_err() {
            self.caches.get_mut().clear_receipt_caches();
            return Ok(ClosedReceiptReply::PendingOrUnknown);
        }
        self.caches.get_mut().clear_receipt_caches();
        Ok(reply)
    }

    /// The engine and the settings in force, read back at opening.
    #[must_use]
    pub fn effective_settings(&self) -> &Settings {
        &self.settings
    }

    /// For a measurement only: sets `PRAGMA wal_autocheckpoint` on the
    /// writer's connection and reads it back into the settings. A store
    /// keeps the engine's default otherwise; nothing in the product calls
    /// this. Refused while a kill hook is armed: setting the PRAGMA would
    /// replace that hook in SQLite, even if its value stayed zero.
    pub fn set_wal_autocheckpoint_for_measurement(&mut self, pages: i64) -> Result<i64, OpenError> {
        #[cfg(feature = "kill-points")]
        if self.autocheckpoint_before_hook.is_some() {
            return Err(OpenError::Setting {
                name: "wal_autocheckpoint_while_kill_hook_armed",
                read_back: self.settings.wal_autocheckpoint.to_string(),
            });
        }
        self.conn.pragma_update(None, "wal_autocheckpoint", pages)?;
        let read_back: i64 = self
            .conn
            .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))?;
        self.settings.wal_autocheckpoint = read_back;
        Ok(read_back)
    }

    /// Sets whether the medium accepts writes. While it fails, every
    /// transaction is rolled back instead of committed.
    pub fn set_durability(&mut self, durability: Durability) {
        self.durability = durability;
    }

    /// Runs one write transaction. `prepare` reads and writes rows and the
    /// decoded `meta`; on success `meta` is written one revision later and
    /// the transaction committed, unless the medium fails.
    fn transact<T, E>(
        &mut self,
        prepare: impl FnOnce(&Connection, &mut Meta) -> Result<T, Abort<E>>,
    ) -> Txn<T, E> {
        let failing = self.durability == Durability::Failing;
        let caches = self.caches.get_mut();
        let mut staged = None;
        let mut passes = false;
        let result = (|| {
            let tx: Transaction<'_> = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| {
                    passes = matches!(
                        error.sqlite_error_code(),
                        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                    );
                    Halt::Unwritten(UnknownCause::Begin)
                })?;
            let mut meta = caches
                .sync(&tx)
                .and_then(|()| read_meta(&tx))
                .map_err(|fault| Halt::Read(fault.read_error()))?;
            let value = match prepare(&tx, &mut meta) {
                Ok(value) => value,
                // Dropping the transaction rolls it back.
                Err(abort) => {
                    passes = matches!(&abort, Abort::Read(fault) if fault.no_room());
                    return halt(abort).map(Err);
                }
            };
            meta.revision = meta
                .revision
                .checked_add(1)
                .ok_or(Halt::Unwritten(UnknownCause::RevisionExhausted))?;
            write_meta(&tx, &meta).map_err(|fault| {
                passes = fault.no_room();
                Halt::Unwritten(UnknownCause::Read(fault.read_error()))
            })?;
            // K1 `store.commit.prepared`: every row written, `COMMIT` not
            // called; the transaction is open.
            #[cfg(feature = "kill-points")]
            kill_points::pass(&self.kill_hook, kill_points::KillPoint::CommitPrepared);
            if failing {
                return Err(Halt::Unwritten(UnknownCause::FailingMedium));
            }
            staged = Some(meta);
            tx.commit().map_err(|error| {
                passes = error.sqlite_error_code() == Some(ErrorCode::DiskFull);
                Halt::Unwritten(UnknownCause::Commit)
            })?;
            Ok(Ok(value))
        })();
        self.passes = passes;
        if let Some(meta) = staged {
            self.expiry.settle(meta.expiring_staged, result.is_ok());
            self.caches.get_mut().settle_counts(&meta, result.is_ok());
        }
        match result {
            Ok(Ok(value)) => Txn::Committed(value),
            Ok(Err(refusal)) => Txn::Refused(refusal),
            Err(halt) => halt.into(),
        }
    }

    /// The answer to a page of a purge or of an expiry sweep, or to a clock
    /// checkpoint, that `transact` did not commit, for `cause`. Only
    /// `Unavailable` has it sent again: nothing was written, for a cause
    /// that can pass by itself (`passes`, or a medium declared failing).
    /// Any other error ends the run.
    fn page_refused(&mut self, cause: UnknownCause) -> ReadError {
        if self.passes {
            return ReadError::Unavailable;
        }
        match cause {
            UnknownCause::FailingMedium => ReadError::Unavailable,
            UnknownCause::Read(error) if error != ReadError::Unavailable => error,
            // A page may be durable: neither page keeps a receipt to
            // answer its removals again, and the same page sent again
            // finds nothing. The next start counts what is queued. And a
            // medium that takes no write any more refuses every commit.
            UnknownCause::Commit => {
                self.caches.get_mut().clear_after_uncertain_commit();
                ReadError::Io
            }
            // A read calls unavailable what it cannot class, such as a
            // statement the engine cannot run: nothing says it will pass.
            _ => ReadError::Io,
        }
    }

    /// Runs one write transaction with access to connection caches and staged
    /// receipt deltas; commits deltas into `caches` only after `COMMIT` succeeds.
    fn transact_cached<T, E>(
        &mut self,
        prepare: impl FnOnce(
            &Connection,
            &mut Meta,
            &mut StoreCaches,
            &mut TxDelta,
        ) -> Result<T, Abort<E>>,
    ) -> Txn<T, E> {
        let failing = self.durability == Durability::Failing;
        let caches = self.caches.get_mut();
        let mut delta = TxDelta::default();
        let mut staged = None;
        let result = (|| {
            let tx: Transaction<'_> = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Halt::Unwritten(UnknownCause::Begin))?;
            let mut meta = caches
                .sync(&tx)
                .and_then(|()| read_meta(&tx))
                .map_err(|fault| Halt::Read(fault.read_error()))?;
            let value = match prepare(&tx, &mut meta, caches, &mut delta) {
                Ok(value) => value,
                // Dropping the transaction rolls it back.
                Err(abort) => return halt(abort).map(Err),
            };
            meta.revision = meta
                .revision
                .checked_add(1)
                .ok_or(Halt::Unwritten(UnknownCause::RevisionExhausted))?;
            write_meta(&tx, &meta)
                .map_err(|fault| Halt::Unwritten(UnknownCause::Read(fault.read_error())))?;
            // K1 `store.commit.prepared`: every row written, `COMMIT` not
            // called; the transaction is open.
            #[cfg(feature = "kill-points")]
            kill_points::pass(&self.kill_hook, kill_points::KillPoint::CommitPrepared);
            if failing {
                return Err(Halt::Unwritten(UnknownCause::FailingMedium));
            }
            staged = Some(meta);
            tx.commit()
                .map_err(|_| Halt::Unwritten(UnknownCause::Commit))?;
            Ok(Ok(value))
        })();
        if let Some(meta) = staged {
            self.expiry.settle(meta.expiring_staged, result.is_ok());
            caches.settle_counts(&meta, result.is_ok());
        }
        match result {
            Ok(Ok(value)) => {
                delta.commit_into(caches);
                Txn::Committed(value)
            }
            Ok(Err(refusal)) => Txn::Refused(refusal),
            Err(halt) => {
                if matches!(halt, Halt::Unwritten(UnknownCause::Commit)) {
                    caches.clear_after_uncertain_commit();
                }
                halt.into()
            }
        }
    }

    /// Records a certain rejection on a receipt that holds a receipt slot.
    /// Without a slot nothing is written and nothing certain announced.
    fn commit_rejection(
        &mut self,
        recipe: &Recipe,
        operation: OperationId,
        canonical: &[u8],
        reason: RejectReason,
    ) -> Applied {
        let written = self.transact_cached(|conn, meta, _caches, delta| {
            stage_rejection(conn, meta, recipe, operation, canonical, reason, delta)
        });
        rejection_answer(&written, reason)
    }

    /// Read-only recognition fallback used when `BEGIN IMMEDIATE` fails (for
    /// example while another connection holds SQLite's write lock). Returns
    /// `Some(applied)` when the operation is already settled or unreadable, or
    /// `None` when it is genuinely absent and requires a write transaction.
    fn recognise_read_only(&mut self, command: &Command, canonical: &[u8]) -> Option<Applied> {
        let caches = self.caches.get_mut();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .ok()?;
        let meta = match read_meta(&tx) {
            Ok(meta) => meta,
            Err(fault) => return Some(unread(&fault)),
        };
        if let Err(fault) = caches.sync(&tx) {
            caches.clear();
            return Some(unread(&fault));
        }
        let empty_delta = TxDelta::default();
        match recognise_with_meta(&tx, &meta, command, canonical, caches, &empty_delta) {
            Recognised::Settled(applied) => Some(applied),
            Recognised::Absent(_) => None,
        }
    }

    fn read_ledger(&self) -> Result<EpochLedger, ReadError> {
        read_meta(&self.conn)
            .map(|meta| meta.ledger)
            .map_err(|fault| fault.read_error())
    }

    /// The recovery inventory from `start`, at most `count` facts, in the
    /// order of record 0014, each section read with its own bounded query.
    ///
    /// `scan` holds what is known of the state read, which the caller has
    /// checked: the rows of each section, and the key a section stopped
    /// at, from which a page goes on.
    fn inventory(
        conn: &Connection,
        meta: &Meta,
        start: usize,
        count: usize,
        budget: ReadBudget,
        scan: &mut RecoveryScan,
    ) -> Result<(Vec<Result<RecoveredFact, RecoveryRefused>>, bool), Fault> {
        let mut out = Vec::new();
        out.try_reserve_exact(count)
            .map_err(|_| ReadError::AllocationFailed)?;
        let mut meter = reader::Meter::new(budget);
        let mut position = 0usize;
        let wanted = |out: &mut Vec<_>, position: &mut usize| {
            let take = *position >= start && out.len() < count;
            *position = position.checked_add(1).ok_or(ReadError::LimitExceeded)?;
            Ok::<bool, ReadError>(take)
        };
        let refused = |_| RecoveryRefused::Read(ReadError::LimitExceeded);
        let incarnation = meta.ledger.incarnation();
        let open = meta.ledger.open_epoch();
        if let Some(epoch) = open
            && wanted(&mut out, &mut position)?
        {
            meter.charge(128)?;
            out.push(Ok(RecoveredFact::Epoch { incarnation, epoch }));
        }
        if wanted(&mut out, &mut position)? {
            meter.charge(128)?;
            let bound = |value: usize| u32::try_from(value).map_err(refused);
            out.push((|| {
                Ok(RecoveredFact::Limits {
                    max_targets_per_admission: bound(meta.limits.max_targets_per_admission)?,
                    max_topic_bytes: bound(meta.limits.max_topic_bytes)?,
                    max_payload_bytes: PayloadBytes::new(
                        u64::try_from(meta.limits.max_payload_bytes).map_err(refused)?,
                    ),
                })
            })());
        }
        if wanted(&mut out, &mut position)? {
            meter.charge(128)?;
            out.push(Ok(RecoveredFact::RouteTable {
                revision: meta.route_revision,
            }));
        }
        let bounds = InventoryRows::FORMAT;
        let active = session_state_code(SessionState::Active);
        let epoch_bytes = open
            .map(|epoch| epoch.to_be_bytes().to_vec())
            .unwrap_or_default();
        // Each section: its rows from `skip`, at most what is still wanted.
        // A page that starts where the last one stopped in the section goes
        // on from its key; one from another place counts the rows before it.
        let section = |index: usize,
                       scan: &mut RecoveryScan,
                       out: &mut Vec<_>,
                       position: &mut usize,
                       build: &mut BuildFact<'_>|
         -> Result<(), Fault> {
            use rusqlite::types::Value;
            let query = &INVENTORY[index];
            let skip = start.saturating_sub(*position);
            let room = count.saturating_sub(out.len());
            let total = match scan.totals[index] {
                Some(total) => total,
                None => {
                    let bound = section_bound(bounds, index);
                    let total: i64 = conn.prepare_cached(&query.count_sql())?.query_row(
                        params![active, epoch_bytes.as_slice(), past(bound)],
                        |row| row.get(0),
                    )?;
                    let total = usize::try_from(total).map_err(|_| Fault::Corrupt)?;
                    if total > bound {
                        return Err(Fault::Read(ReadError::LimitExceeded));
                    }
                    scan.totals[index] = Some(total);
                    total
                }
            };
            if room > 0 && skip < total {
                let limit = i64::try_from(room).map_err(|_| Fault::Corrupt)?;
                let mut values = vec![
                    Value::Integer(active),
                    Value::Blob(epoch_bytes.clone()),
                    Value::Integer(limit),
                ];
                let resumed = match &scan.resume[index] {
                    Some((read, key)) if *read == skip && skip > 0 => Some(key),
                    _ => None,
                };
                #[cfg(test)]
                recovery_scan_tests::branch(
                    index,
                    usize::from(skip > 0) + usize::from(skip > 0 && resumed.is_none()),
                );
                let sql = if skip == 0 {
                    query.first_sql()
                } else if let Some(key) = resumed {
                    values.extend(key.iter().cloned());
                    query.after_sql()
                } else {
                    values.push(Value::Integer(
                        i64::try_from(skip).map_err(|_| Fault::Corrupt)?,
                    ));
                    query.offset_sql()
                };
                let mut statement = conn.prepare_cached(&sql)?;
                let columns = statement.column_count();
                let mut rows = statement.query(rusqlite::params_from_iter(values))?;
                // The page ends at its last row: the key of that row is kept.
                let end = skip + room.min(total - skip);
                let mut read = skip;
                while let Some(row) = rows.next()? {
                    out.push(build(row)?);
                    read += 1;
                    if read == end {
                        let key = (columns - query.key_count..columns)
                            .map(|column| row.get::<_, Value>(column))
                            .collect::<Result<Vec<_>, _>>()?;
                        scan.resume[index] = Some((read, key));
                    }
                }
            }
            *position = position
                .checked_add(total)
                .ok_or(ReadError::LimitExceeded)?;
            if *position > bounds.facts() {
                return Err(Fault::Read(ReadError::LimitExceeded));
            }
            Ok(())
        };
        section(0, scan, &mut out, &mut position, &mut |row| {
            let topic =
                reader::borrow_blob(row, 0, STORED_TOPIC_BYTES.min(budget.max_field_bytes))?;
            budget.check_field(topic.len())?;
            meter.charge(
                128usize
                    .checked_add(topic.len())
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
            let target = SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            pubsub::route_filter(topic)?;
            let options = pubsub::route_options(row.get(5)?)?;
            let max_qos = code_qos(row.get(2)?)?;
            let revision = reader::optional_blob(row, 3, 8)?;
            let state: Option<i64> = row.get(4)?;
            let Some(revision) = revision.filter(|_| state == Some(active)) else {
                return Ok(Err(RecoveryRefused::Read(ReadError::InvalidData)));
            };
            let Ok(topic) = SharedBytes::copy_from(topic, STORED_TOPIC_BYTES) else {
                return Ok(Err(RecoveryRefused::Read(ReadError::LimitExceeded)));
            };
            Ok(Ok(RecoveredFact::Route {
                topic,
                target,
                target_revision: Revision::new(blob_u64(&revision)?),
                max_qos,
                options,
            }))
        })?;
        section(1, scan, &mut out, &mut position, &mut |row| {
            if code_session_state(row.get(3)?)? != SessionState::Active {
                return Err(Fault::Corrupt);
            }
            let session = SessionId::from_be_slice(reader::borrow_blob(row, 0, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            let bytes =
                reader::borrow_blob(row, 1, MAX_CLIENT_ID_BYTES.min(budget.max_field_bytes))?;
            budget.check_field(bytes.len())?;
            meter.charge(
                128usize
                    .checked_add(bytes.len())
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
            let Ok(client_id) = SharedBytes::copy_from(bytes, MAX_CLIENT_ID_BYTES) else {
                return Ok(Err(RecoveryRefused::Read(ReadError::LimitExceeded)));
            };
            let owner = match sessions::owner(row, 8)? {
                Some(name) => {
                    meter.charge(name.len())?;
                    let Ok(name) = SharedBytes::copy_from(
                        &name,
                        mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES,
                    ) else {
                        return Ok(Err(RecoveryRefused::Read(ReadError::AllocationFailed)));
                    };
                    Some(name)
                }
                None => None,
            };
            Ok(Ok(RecoveredFact::Session {
                owner,
                session,
                client_id,
                revision: Revision::new(blob_u64(reader::borrow_blob(row, 2, 8)?)?),
                expiry: sessions::decode_expiry(row.get(4)?)?,
                opened_by: sessions::attachment(
                    reader::optional_blob(row, 5, 32)?.as_deref(),
                    meta,
                )?,
                detached: sessions::detachment(
                    row,
                    6,
                    7,
                    sessions::decode_expiry(row.get(4)?)?,
                    sessions::attachment(reader::optional_blob(row, 5, 32)?.as_deref(), meta)?,
                    meta,
                )?,
            }))
        })?;
        section(2, scan, &mut out, &mut position, &mut |row| {
            let filter =
                reader::borrow_blob(row, 3, STORED_TOPIC_BYTES.min(budget.max_field_bytes))?;
            budget.check_field(filter.len())?;
            meter.charge(
                128usize
                    .checked_add(filter.len())
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
            let session = SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            let cutoff_rev = Revision::new(blob_u64(reader::borrow_blob(row, 2, 8)?)?);
            // It ends with its subscription, and started with a commit.
            if !row.get::<_, bool>(0)? || cutoff_rev.get() > meta.revision {
                return Ok(Err(RecoveryRefused::Read(ReadError::InvalidData)));
            }
            let Ok(filter) = SharedBytes::copy_from(filter, STORED_TOPIC_BYTES) else {
                return Ok(Err(RecoveryRefused::Read(ReadError::LimitExceeded)));
            };
            Ok(Ok(RecoveredFact::ReplayStream {
                session,
                filter,
                cutoff_rev,
            }))
        })?;
        section(3, scan, &mut out, &mut position, &mut |row| {
            budget.check_field(32)?;
            meter.charge(128)?;
            let packet: i64 = row.get(0)?;
            let packet_id = u16::try_from(packet)
                .ok()
                .and_then(InboundPacketId::new)
                .ok_or(Fault::Corrupt)?;
            Ok(Ok(RecoveredFact::InboundExchange {
                exchange: blob_exchange(reader::borrow_blob(row, 1, 16)?)?,
                packet_id,
                publication: PublicationId::from_be_slice(reader::borrow_blob(row, 2, 32)?)
                    .map_err(|_| Fault::Corrupt)?,
                phase: code_inbound_phase(row.get(3)?)?,
            }))
        })?;
        section(4, scan, &mut out, &mut position, &mut |row| {
            budget.check_field(32)?;
            meter.charge(160)?;
            let delivery = DeliveryId {
                publication: PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                    .map_err(|_| Fault::Corrupt)?,
                index: u32::try_from(row.get::<_, i64>(1)?).map_err(|_| Fault::Corrupt)?,
            };
            let target = SessionId::from_be_slice(reader::borrow_blob(row, 2, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            let target_revision = Revision::new(blob_u64(reader::borrow_blob(row, 3, 8)?)?);
            if code_session_state(row.get(10)?)? != SessionState::Active
                || target_revision.get() != blob_u64(reader::borrow_blob(row, 9, 8)?)?
            {
                return Err(Fault::Corrupt);
            }
            let qos = code_qos(row.get(8)?)?;
            let expiry = message_expiry::decode(row, 11)?;
            let await_pubcomp =
                code_obligation_phase(row.get(15)?)? == ObligationPhase::AwaitPubcomp;
            let claim = match row.get_ref(4)? {
                rusqlite::types::ValueRef::Null if await_pubcomp => return Err(Fault::Corrupt),
                rusqlite::types::ValueRef::Null => None,
                _ => {
                    let operation = OperationId::from_be_slice(reader::borrow_blob(row, 5, 32)?)
                        .map_err(|_| Fault::Corrupt)?;
                    if operation.incarnation() != incarnation
                        || reader::borrow_blob(row, 6, 8)? != target.to_be_bytes()
                        || blob_u64(reader::borrow_blob(row, 7, 8)?)? != target_revision.get()
                    {
                        return Err(Fault::Corrupt);
                    }
                    Some(mqttiumd_contract::pubsub::DeliveryClaim {
                        operation,
                        started: message_expiry::started(row, 14)?,
                        await_pubcomp,
                        packet_id: u16::try_from(row.get::<_, i64>(4)?)
                            .ok()
                            .and_then(OutboundPacketId::new)
                            .ok_or(Fault::Corrupt)?,
                    })
                }
            };
            if claim.is_some_and(|claim| !claim.valid_for(qos, expiry.is_some())) {
                return Err(Fault::Corrupt);
            }
            Ok(Ok(RecoveredFact::OutboundDelivery {
                delivery,
                target,
                target_revision,
                qos,
                expiry,
                started: claim.is_some_and(|c| c.started),
                claim,
                cause: code_cause(row.get(16)?)?,
                order_rev: Revision::new(blob_u64(reader::borrow_blob(row, 17, 8)?)?),
            }))
        })?;
        section(5, scan, &mut out, &mut position, &mut |row| {
            budget.check_field(8)?;
            meter.charge(128)?;
            Ok(Ok(RecoveredFact::ReceiptFrontier(
                receipts::decode_frontier(row, meta)?,
            )))
        })?;
        section(6, scan, &mut out, &mut position, &mut |row| {
            budget.check_field(32)?;
            meter.charge(128)?;
            let operation = OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let knowledge = match decision_of(row, 1)?.decode()? {
                Decision::Committed(facts) => Knowledge::Committed(facts),
                Decision::Rejected(reason) => Knowledge::RejectedCertain(reason),
            };
            Ok(Ok(RecoveredFact::Operation {
                operation,
                knowledge,
            }))
        })?;
        section(7, scan, &mut out, &mut position, &mut |row| {
            budget.check_field(32)?;
            meter.charge(128)?;
            let operation = OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            Ok(Ok(RecoveredFact::Operation {
                operation,
                knowledge: Knowledge::RejectedCertain(RejectReason::Fenced),
            }))
        })?;
        if start > position {
            return Err(Fault::Corrupt);
        }
        let consumed = start
            .checked_add(out.len())
            .ok_or(ReadError::LimitExceeded)?;
        Ok((out, position > consumed))
    }

    /// The bounds of an inventory, and the soundness of the claims and of
    /// the expiries of the stored state: checked before any of its pages.
    fn check_inventory_bounds(&self, conn: &Connection, meta: &Meta) -> Result<(), Fault> {
        check_row_counts(conn, meta)?;
        let orphan: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM outbound c \
             LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
             WHERE o.publication IS NULL LIMIT 1)",
            [],
            |row| row.get(0),
        )?;
        if orphan {
            return Err(Fault::Corrupt);
        }
        let publications = InventoryRows::FORMAT.publications();
        message_expiry::validate(conn, publications, None)?;
        Ok(())
    }

    /// A page of the recovery inventory, read with what `scan` holds of
    /// the state, which it updates. The revision of the cursor is compared
    /// first: a moved frontier is refused before anything else is read.
    fn recover_with_scan(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
        scan: &mut RecoveryScan,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        let refused = RecoveryRefused::Read;
        if limit == 0 {
            return Err(RecoveryRefused::EmptyPage);
        }
        budget.check_field(8).map_err(refused)?;
        let minimum = limit
            .checked_mul(128)
            .ok_or_else(|| refused(ReadError::LimitExceeded))?;
        budget.check_totals(limit, minimum).map_err(refused)?;
        let read = self
            .conn
            .unchecked_transaction()
            .map_err(|error| refused(reader::sql_error(&error)))?;
        #[cfg(test)]
        recovery_scan_tests::seam("before_pin");
        let meta = read_meta(&read).map_err(|fault| refused(fault.read_error()))?;
        #[cfg(test)]
        recovery_scan_tests::seam("pinned");
        let token = ScanToken::read(&read).map_err(|fault| refused(fault.read_error()))?;
        let revision = meta.revision;
        let (number, start) = match cursor {
            Some(cursor) if cursor.revision() != revision => {
                return Err(RecoveryRefused::FrontierMoved);
            }
            Some(cursor) => (cursor.read(), cursor.position()),
            None => (
                scan.issued
                    .map_or(0, |(number, _)| number)
                    .checked_add(1)
                    .ok_or_else(|| refused(ReadError::LimitExceeded))?,
                0,
            ),
        };
        if start > InventoryRows::FORMAT.facts() {
            return Err(refused(ReadError::LimitExceeded));
        }
        let mut facts =
            BoundedVec::with_capacity(limit).map_err(|_| refused(ReadError::AllocationFailed))?;
        let token = ScanToken { revision, ..token };
        // A state not checked yet is checked first: a corrupt one is
        // refused as such, moved or not.
        if scan.validated != Some(token) {
            *scan = RecoveryScan {
                issued: scan.issued,
                ..RecoveryScan::default()
            };
            self.check_inventory_bounds(&read, &meta)
                .map_err(|fault| refused(fault.read_error()))?;
            scan.validated = Some(token);
        }
        // Positions of another state, even with the revision unchanged
        // (another connection's commit), would skip or repeat facts; so
        // would those of a read another one has replaced since.
        if cursor.is_some() && scan.issued != Some((number, token)) {
            return Err(RecoveryRefused::FrontierMoved);
        }
        let (inventory, more) = Self::inventory(&read, &meta, start, limit, budget, scan)
            .map_err(|fault| refused(fault.read_error()))?;
        let count = inventory.len();
        for fact in inventory {
            facts
                .try_push(fact?)
                .map_err(|_| refused(ReadError::LimitExceeded))?;
        }
        let position = start
            .checked_add(count)
            .ok_or_else(|| refused(ReadError::LimitExceeded))?;
        let next = more.then(|| RecoveryCursor::new(number, revision, position));
        read.commit()
            .map_err(|error| refused(reader::sql_error(&error)))?;
        scan.issued = Some((number, token));
        Ok(RecoveryPage { facts, next })
    }

    fn read_snapshot<P: ReadPayload>(&self, budget: ReadBudget) -> Result<DurableState<P>, Fault> {
        // One read transaction for the whole state, even on the writer's
        // own connection: a state read in several snapshots is a trap.
        let read = self.conn.unchecked_transaction()?;
        let state = read_snapshot(&read, budget)?;
        read.commit()?;
        Ok(state)
    }
}

/// Counts every table before any row of it is read into memory: one that
/// holds more rows than the format allows is refused. The messages, the
/// retained ones and the Wills are weighed too, by the lengths their rows give:
/// a file that counted others is damaged.
fn check_row_counts(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let bounds = InventoryRows::FORMAT;
    count_within(conn, "routes", bounds.routes)?;
    count_within(conn, "sessions", bounds.sessions)?;
    count_within(conn, "inbound", bounds.inbound)?;
    count_within(conn, "outbound", bounds.claims)?;
    count_within(conn, "obligations", bounds.obligations)?;
    count_within(conn, "retained", bounds.retained)?;
    count_within(conn, "wills", bounds.wills)?;
    count_within(conn, "replay_streams", bounds.replay_streams)?;
    let receipts = count_within(conn, "operations", bounds.receipts)?;
    count_within(conn, "fences", bounds.receipts - receipts)?;
    count_within(conn, "receipt_origins", bounds.receipt_origins)?;
    let (publications, publication_bytes) = counts::publications(conn, bounds.publications())?;
    if publications > bounds.publications() {
        return Err(Fault::Read(ReadError::LimitExceeded));
    }
    let (payloads, bytes): (i64, i64) = conn
        .prepare_cached(
            "SELECT count(*), coalesce(sum(held), 0) \
             FROM (SELECT length(bytes) AS held FROM payloads LIMIT ?1)",
        )?
        .query_row([past(bounds.obligations)], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    let payloads = u64::try_from(payloads).map_err(|_| Fault::Corrupt)?;
    if payloads > bounds.obligations as u64 {
        return Err(Fault::Read(ReadError::LimitExceeded));
    }
    let (wills, will_bytes) = counts::wills(conn)?;
    let (retained, retained_bytes) = counts::retained(conn)?;
    let counted = Accounts {
        payloads,
        payload_bytes: PayloadBytes::new(u64::try_from(bytes).map_err(|_| Fault::Corrupt)?),
        publication_bytes,
        wills,
        will_bytes,
        retained,
        retained_bytes,
        ..meta.accounts
    };
    if counted == meta.accounts {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// What a read of the whole state takes of each payload.
trait ReadPayload: Sized {
    /// The rows, the identity and the references first.
    const SELECT: &'static str;
    /// The blobs of a row that a read checks, and the longest each may be.
    const BLOBS: &'static [(usize, usize)];

    fn read(row: &rusqlite::Row<'_>, references: u64, budget: ReadBudget) -> Result<Self, Fault>;
}

impl ReadPayload for PayloadRecord {
    const SELECT: &'static str = "SELECT id, refs, bytes FROM payloads";
    const BLOBS: &'static [(usize, usize)] = &[(0, 32), (1, 8), (2, STORED_PAYLOAD_BYTES)];

    fn read(row: &rusqlite::Row<'_>, references: u64, budget: ReadBudget) -> Result<Self, Fault> {
        let most = budget.max_field_bytes;
        let bytes = SharedBytes::tail_of(reader::copy_blob(row, 2, most)?, 0, most)
            .map_err(|_| Fault::Read(ReadError::LimitExceeded))?;
        Ok(Self { bytes, references })
    }
}

/// SQLite finds the length of a value without its pages.
impl ReadPayload for PayloadSize {
    const SELECT: &'static str = "SELECT id, refs, length(bytes) FROM payloads";
    const BLOBS: &'static [(usize, usize)] = &[(0, 32), (1, 8)];

    fn read(row: &rusqlite::Row<'_>, references: u64, _: ReadBudget) -> Result<Self, Fault> {
        let length = u64::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)?;
        if length > STORED_PAYLOAD_BYTES as u64 {
            return Err(Fault::Read(ReadError::LimitExceeded));
        }
        Ok(Self { length, references })
    }
}

/// Every table of the file, decoded, as one `DurableState`. The caller
/// holds the read transaction.
fn read_snapshot<P: ReadPayload>(
    conn: &Connection,
    budget: ReadBudget,
) -> Result<DurableState<P>, Fault> {
    {
        let meta = read_meta(conn)?;
        check_row_counts(conn, &meta)?;
        reader::snapshot::<P>(conn, &meta, budget)?;
        let publications = InventoryRows::FORMAT.publications();
        message_expiry::validate(conn, publications, None)?;
        let mut sessions = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT id, client_id, revision, state, expiry, opened_by, detached_by, deadline, \
                 owner FROM sessions",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                sessions.insert(
                    SessionId::from_be_slice(reader::borrow_blob(row, 0, 8)?)
                        .map_err(|_| Fault::Corrupt)?,
                    SessionRecord {
                        client_id: reader::copy_blob(row, 1, budget.max_field_bytes)?,
                        revision: Revision::new(blob_u64(reader::borrow_blob(row, 2, 8)?)?),
                        state: code_session_state(row.get(3)?)?,
                        expiry: sessions::decode_expiry(row.get(4)?)?,
                        opened_by: sessions::attachment(
                            reader::optional_blob(row, 5, 32)?.as_deref(),
                            &meta,
                        )?,
                        detached: sessions::detachment(
                            row,
                            6,
                            7,
                            sessions::decode_expiry(row.get(4)?)?,
                            sessions::attachment(
                                reader::optional_blob(row, 5, 32)?.as_deref(),
                                &meta,
                            )?,
                            &meta,
                        )?,
                        owner: sessions::owner(row, 8)?,
                    },
                );
            }
        }
        let mut routes: BTreeMap<Vec<u8>, Vec<RouteTarget>> = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT topic, session, qos, options FROM routes ORDER BY topic, position",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let filter =
                    reader::borrow_blob(row, 0, STORED_TOPIC_BYTES.min(budget.max_field_bytes))?;
                pubsub::route_filter(filter)?;
                let options = pubsub::route_options(row.get(3)?)?;
                routes
                    .entry(reader::copy_blob(row, 0, budget.max_field_bytes)?)
                    .or_default()
                    .push(RouteTarget {
                        session: SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?)
                            .map_err(|_| Fault::Corrupt)?,
                        qos: code_qos(row.get(2)?)?,
                        options,
                    });
            }
        }
        let mut operations = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT id, recipe, decision, publication, exchange, reason, resource, facts \
                 FROM operations",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                operations.insert(
                    OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                        .map_err(|_| Fault::Corrupt)?,
                    OperationRecord {
                        recipe: reader::copy_blob(row, 1, budget.max_field_bytes)?,
                        decision: decision_of(row, 2)?.decode()?,
                    },
                );
            }
        }
        let mut fences = BTreeSet::new();
        {
            let mut statement = conn.prepare("SELECT id FROM fences")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                fences.insert(
                    OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                        .map_err(|_| Fault::Corrupt)?,
                );
            }
        }
        let mut publications = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT id, operation, source, topic, qos, retain, payload, retained_version, \
                 expiry_domain, expiry_tick, expiry_interval, properties \
                 FROM publications",
            )?;
            let mut rows = statement.query([])?;
            let max_props = mqttiumd_contract::properties::MAX_CANONICAL_PROPERTY_BYTES;
            while let Some(row) = rows.next()? {
                let properties =
                    match reader::optional_blob(row, 11, max_props.min(budget.max_field_bytes))? {
                        None => None,
                        Some(raw) => {
                            let parsed =
                                mqttiumd_contract::properties::PublishProperties::decode_canonical(
                                    &raw,
                                )
                                .map_err(|_| Fault::Corrupt)?;
                            if parsed.is_empty() {
                                return Err(Fault::Corrupt);
                            }
                            Some(std::sync::Arc::new(parsed))
                        }
                    };
                publications.insert(
                    PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                        .map_err(|_| Fault::Corrupt)?,
                    PublicationRecord {
                        expiry: message_expiry::decode(row, 8)?,
                        properties,
                        retained_version: reader::optional_blob(row, 7, 32)?
                            .as_deref()
                            .map(PublicationId::from_be_slice)
                            .transpose()
                            .map_err(|_| Fault::Corrupt)?,
                        operation: OperationId::from_be_slice(reader::borrow_blob(row, 1, 32)?)
                            .map_err(|_| Fault::Corrupt)?,
                        source: SessionId::from_be_slice(reader::borrow_blob(row, 2, 8)?)
                            .map_err(|_| Fault::Corrupt)?,
                        topic: {
                            reader::topic_name(row, 3, budget.max_field_bytes)?;
                            reader::copy_blob(row, 3, budget.max_field_bytes)?
                        },
                        qos: code_qos(row.get(4)?)?,
                        retain: match row.get::<_, i64>(5)? {
                            0 => false,
                            1 => true,
                            _ => return Err(Fault::Corrupt),
                        },
                        payload: PayloadId::from_be_slice(reader::borrow_blob(row, 6, 32)?)
                            .map_err(|_| Fault::Corrupt)?,
                    },
                );
            }
        }
        let mut payloads = BTreeMap::new();
        {
            let mut statement = conn.prepare(P::SELECT)?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let id = PayloadId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                    .map_err(|_| Fault::Corrupt)?;
                let references = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
                payloads.insert(id, P::read(row, references, budget)?);
            }
        }
        let mut obligations = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT publication, idx, target, target_revision, qos, cause, phase, retain, \
                 order_rev FROM obligations",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let index: i64 = row.get(1)?;
                obligations.insert(
                    DeliveryId {
                        publication: PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                            .map_err(|_| Fault::Corrupt)?,
                        index: u32::try_from(index).map_err(|_| Fault::Corrupt)?,
                    },
                    ObligationRecord {
                        retain: match row.get::<_, i64>(7)? {
                            0 => false,
                            1 => true,
                            _ => return Err(Fault::Corrupt),
                        },
                        target: SessionId::from_be_slice(reader::borrow_blob(row, 2, 8)?)
                            .map_err(|_| Fault::Corrupt)?,
                        target_revision: Revision::new(blob_u64(reader::borrow_blob(row, 3, 8)?)?),
                        qos: code_qos(row.get(4)?)?,
                        cause: code_cause(row.get(5)?)?,
                        phase: code_obligation_phase(row.get(6)?)?,
                        order_rev: Revision::new(blob_u64(reader::borrow_blob(row, 8, 8)?)?),
                    },
                );
            }
        }
        for (delivery, record) in &obligations {
            let publication = publications
                .get(&delivery.publication)
                .ok_or(Fault::Corrupt)?;
            if (record.retain && !publication.retain)
                || (record.cause == mqttiumd_contract::command::DeliveryCause::RetainedReplay
                    && (!record.retain
                        || publication.retained_version.is_none()
                        || publication.retained_version == Some(delivery.publication)))
                || (record.cause == mqttiumd_contract::command::DeliveryCause::LiveExact
                    && publication.retained_version.is_some())
            {
                return Err(Fault::Corrupt);
            }
        }
        let mut outbound = BTreeMap::new();
        {
            let mut statement = conn.prepare(
                "SELECT publication,idx,target,target_revision,packet_id,claim,started \
                 FROM outbound",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let delivery = DeliveryId {
                    publication: PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                        .map_err(|_| Fault::Corrupt)?,
                    index: u32::try_from(row.get::<_, i64>(1)?).map_err(|_| Fault::Corrupt)?,
                };
                let target = SessionId::from_be_slice(reader::borrow_blob(row, 2, 8)?)
                    .map_err(|_| Fault::Corrupt)?;
                let target_revision = Revision::new(blob_u64(reader::borrow_blob(row, 3, 8)?)?);
                let packet_id = u16::try_from(row.get::<_, i64>(4)?)
                    .ok()
                    .and_then(OutboundPacketId::new)
                    .ok_or(Fault::Corrupt)?;
                let claim = OperationId::from_be_slice(reader::borrow_blob(row, 5, 32)?)
                    .map_err(|_| Fault::Corrupt)?;
                let record = OutboundRecord {
                    started: message_expiry::started(row, 6)?,
                    target,
                    target_revision,
                    packet_id,
                    claim,
                };
                if !obligations
                    .get(&delivery)
                    .is_some_and(|obligation: &ObligationRecord| {
                        obligation.target == target
                            && obligation.target_revision == target_revision
                            && obligation.qos != Qos::AtMostOnce
                    })
                    || claim.incarnation() != meta.ledger.incarnation()
                {
                    return Err(Fault::Corrupt);
                }
                outbound.insert(delivery, record);
            }
        }
        if obligations
            .iter()
            .any(|(delivery, obligation): (&DeliveryId, &ObligationRecord)| {
                obligation.phase == ObligationPhase::AwaitPubcomp
                    && (obligation.qos != Qos::ExactlyOnce || !outbound.contains_key(delivery))
            })
        {
            return Err(Fault::Corrupt);
        }
        let mut inbound = BTreeMap::new();
        {
            let mut statement = conn
                .prepare("SELECT session, packet_id, exchange, publication, phase FROM inbound")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let packet: i64 = row.get(1)?;
                inbound.insert(
                    (
                        SessionId::from_be_slice(reader::borrow_blob(row, 0, 8)?)
                            .map_err(|_| Fault::Corrupt)?,
                        u16::try_from(packet)
                            .ok()
                            .and_then(InboundPacketId::new)
                            .ok_or(Fault::Corrupt)?,
                    ),
                    InboundRecord {
                        exchange: blob_exchange(reader::borrow_blob(row, 2, 16)?)?,
                        publication: PublicationId::from_be_slice(reader::borrow_blob(row, 3, 32)?)
                            .map_err(|_| Fault::Corrupt)?,
                        phase: code_inbound_phase(row.get(4)?)?,
                    },
                );
            }
        }
        let mut replay_streams = BTreeMap::new();
        {
            let mut statement = conn
                .prepare("SELECT session, filter, cutoff_rev, after_topic FROM replay_streams")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let session = SessionId::from_be_slice(reader::borrow_blob(row, 0, 8)?)
                    .map_err(|_| Fault::Corrupt)?;
                let filter = reader::copy_blob(row, 1, STORED_TOPIC_BYTES)?;
                pubsub::route_filter(&filter)?;
                replay_streams.insert(
                    (session, filter),
                    ReplayStreamRecord {
                        cutoff_rev: Revision::new(blob_u64(reader::borrow_blob(row, 2, 8)?)?),
                        after_topic: reader::optional_blob(row, 3, STORED_TOPIC_BYTES)?,
                    },
                );
            }
        }
        let session_clock = sessions::clock(conn)?;
        if session_clock.is_none()
            && sessions.values().any(|row| {
                matches!(
                    row.expiry,
                    mqttiumd_contract::session::SessionExpiry::After(_)
                )
            })
        {
            return Err(Fault::Corrupt);
        }
        Ok(DurableState {
            ledger: meta.ledger,
            collected_through: meta.collected_through,
            revision: meta.revision,
            limits: meta.limits,
            accounts: meta.accounts,
            next_session: meta.next_session,
            session_clock,
            route_revision: meta.route_revision,
            sessions,
            routes,
            replay_streams,
            operations,
            fences,
            receipt_frontiers: receipts::all_frontiers(conn, &meta, budget)?,
            retained: retained::snapshot(conn)?,
            wills: will::snapshot(conn, &meta, budget)?,
            publications,
            payloads,
            obligations,
            inbound,
            outbound,
        })
    }
}

impl SqliteStore {
    /// Whether the claim fence of a policy purge is up
    /// (`begin_policy_purge`, until a page answers that none follow): a
    /// claim of a copy its target may no longer read is refused as fenced.
    /// Read from memory, for a trace of the purge.
    #[inline]
    #[must_use]
    pub fn policy_purging(&self) -> bool {
        self.caches.borrow().purging
    }

    /// What a SUBSCRIBE serves itself of its retained replay, from now on, in
    /// place of [`InlineBounds::default`].
    pub fn set_inline_replays(&mut self, bounds: InlineBounds) {
        self.caches.get_mut().inline_replays = bounds;
    }

    /// Whether a message-expiry sweep can find anything: a stored
    /// publication with a Message Expiry Interval, or a data set not yet
    /// checked by one complete pass. Read from memory, without a query.
    #[inline]
    #[must_use]
    pub fn has_expiring_publications(&self) -> bool {
        self.expiry.can_expire()
    }

    /// The stored publications with a Message Expiry Interval, as the
    /// summary counts them; `None` while it owes a pass of the sweep.
    #[must_use]
    pub fn expiring_publications(&self) -> Option<u64> {
        match self.expiry {
            ExpirySummary::Exact(count) => Some(count),
            ExpirySummary::Owed { .. } => None,
        }
    }

    /// The same count read from the file, for a check of the summary.
    pub fn expiring_publications_in_file(&self) -> Result<u64, ReadError> {
        let count: i64 = self
            .conn
            .query_row(
                "SELECT count(expiry_interval) FROM publications",
                [],
                |row| row.get(0),
            )
            .map_err(|error| reader::sql_error(&error))?;
        u64::try_from(count).map_err(|_| ReadError::InvalidData)
    }

    /// Bounded attachment barrier, independent of mutable ClientID caches.
    pub fn has_will_for_client(&self, client: &[u8]) -> Result<bool, ReadError> {
        will::has_client(&self.conn, client).map_err(|e| e.read_error())
    }
}

impl DurableStore for SqliteStore {
    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<mqttiumd_store_api::WillPage, ReadError> {
        let meta = read_meta(&self.conn).map_err(|e| e.read_error())?;
        will::page(&self.conn, &meta, after, limit, budget).map_err(|e| e.read_error())
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        let meta = read_meta(&self.conn).map_err(|e| e.read_error())?;
        will::of(&self.conn, &meta, client).map_err(|e| e.read_error())
    }

    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        let ends_pass = self.expiry.continues(after);
        match self.transact(|conn, meta| {
            let result = message_expiry::sweep(conn, meta, now, after, limit)?;
            // The count after this page's own deletions, as it commits.
            let recount = (ends_pass && !result.more)
                .then(|| {
                    let held = InventoryRows::FORMAT.publications();
                    recount_expiring(conn, held)
                })
                .flatten();
            if result.removed.is_empty() && result.retained_removed == 0 {
                Err(Abort::Refused((result, recount)))
            } else {
                Ok((result, recount))
            }
        }) {
            Txn::Committed((result, recount)) => {
                if result.retained_removed > 0 {
                    self.caches.get_mut().retained = None;
                }
                self.expiry.swept(after, result.next, recount);
                Ok(result)
            }
            Txn::Refused((result, recount)) => {
                self.expiry.swept(after, result.next, recount);
                Ok(result)
            }
            Txn::ReadFailed(error) => Err(self.page_refused(UnknownCause::Read(error))),
            Txn::NotWritten(cause) => Err(self.page_refused(cause)),
        }
    }

    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.caches.get_mut().access = Some(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.caches.get_mut().purging = true;
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &mqttiumd_store_api::PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, ReadError> {
        match self.transact(|conn, meta| {
            let page = policy_purge::purge(conn, meta, policy, scope, after, limit)?;
            // A page that removes nothing writes nothing.
            if page.removed.is_empty() {
                Err(Abort::Refused(page))
            } else {
                Ok(page)
            }
        }) {
            Txn::Committed(page) | Txn::Refused(page) => {
                self.caches.get_mut().purging = page.more;
                Ok(page)
            }
            Txn::ReadFailed(error) => Err(self.page_refused(UnknownCause::Read(error))),
            Txn::NotWritten(cause) => Err(self.page_refused(cause)),
        }
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        let read = self
            .conn
            .unchecked_transaction()
            .map_err(|error| reader::sql_error(&error))?;
        let counts = policy_purge::queued_counts(&read).map_err(|fault| fault.read_error())?;
        read.commit().map_err(|error| reader::sql_error(&error))?;
        Ok(counts)
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        match self.transact(|conn, _meta| {
            let current = sessions::clock(conn)?;
            if current != expected {
                return Err(Abort::Refused(current.ok_or(Corrupt)?));
            }
            let next = SessionClockAnchor::advance(current, reading)?;
            conn.prepare_cached(
                "INSERT INTO session_clock(one,domain,tick,logical) VALUES(1,?1,?2,?3)
                 ON CONFLICT(one) DO UPDATE SET domain=excluded.domain,
                   tick=excluded.tick,logical=excluded.logical",
            )?
            .execute(params![
                reading.domain.as_slice(),
                u64_blob(reading.tick).as_slice(),
                u64_blob(next.logical).as_slice()
            ])?;
            Ok::<_, Abort<SessionClockAnchor>>(next)
        }) {
            Txn::Committed(anchor) | Txn::Refused(anchor) => Ok(anchor),
            Txn::ReadFailed(error) => Err(self.page_refused(UnknownCause::Read(error))),
            Txn::NotWritten(cause) => Err(self.page_refused(cause)),
        }
    }

    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        self.collect_receipts_transaction(collection)
    }

    fn receipt_frontier(&self, origin: ReceiptOrigin) -> Result<Option<ReceiptClosure>, ReadError> {
        let meta = read_meta(&self.conn).map_err(|fault| fault.read_error())?;
        receipts::frontier(&self.conn, &meta, origin).map_err(|fault| fault.read_error())
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        self.collect_closed_receipts_transaction(collection)
    }

    fn ledger(&self) -> Result<EpochLedger, ReadError> {
        self.read_ledger()
    }

    /// Those of this run, which the file holds once its epoch is open.
    fn limits(&self) -> Result<Limits, ReadError> {
        if let Some(limits) = self.next_limits {
            return Ok(limits);
        }
        Ok(read_meta(&self.conn)
            .map_err(|fault| fault.read_error())?
            .limits)
    }

    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError> {
        // The decision is the contract's; only an opening writes.
        if let LedgerOpening::Opens { ledger } = self.read_ledger()?.open(command) {
            let next_limits = self.next_limits;
            match self.transact(|conn, meta| {
                meta.ledger = ledger;
                // They admit what the file holds (`open_under`).
                meta.limits = next_limits.unwrap_or(meta.limits);
                write_run(conn, meta)?;
                will::recover(conn, meta)?;
                sessions::expire(conn, meta)?;
                Ok::<(), Abort<()>>(())
            }) {
                Txn::ReadFailed(error) => return Err(error),
                Txn::Committed(()) => {
                    self.next_limits = None;
                    let caches = self.caches.get_mut();
                    caches.work_verified.clear();
                    caches.active_sessions.clear();
                }
                Txn::NotWritten(UnknownCause::Commit) => {
                    self.caches.get_mut().clear_after_uncertain_commit();
                }
                _ => {}
            }
        }
        // The answer comes from what is durable now.
        Ok(OpeningOutcome::read(&self.read_ledger()?, command))
    }

    fn apply(&mut self, command: &Command) -> Applied {
        enum ApplyStop {
            Settled(Applied),
            Refused(RejectReason),
        }
        let recipe = command.recipe.get();
        let operation = recipe.operation();
        let canonical_buf = command.recipe.to_canonical_bytes();
        let canonical = canonical_buf.as_slice();
        let empty_delta = TxDelta::default();
        let written = self.transact_cached(|conn, meta, caches, delta| {
            let phase =
                match recognise_with_meta(conn, meta, command, canonical, caches, &empty_delta) {
                    Recognised::Settled(applied) => {
                        return Err(Abort::Refused(ApplyStop::Settled(applied)));
                    }
                    Recognised::Absent(phase) => phase,
                };
            if phase != EpochPhase::Open {
                return Err(Abort::Refused(ApplyStop::Refused(
                    RejectReason::PreconditionFailed,
                )));
            }
            stage_command(conn, meta, caches, &empty_delta, delta, command, canonical).map_err(
                |abort| match abort {
                    Abort::Refused(reason) => Abort::Refused(ApplyStop::Refused(reason)),
                    Abort::Read(error) => Abort::Read(error),
                    Abort::Fault => Abort::Fault,
                },
            )
        });
        match written {
            Txn::Committed(facts) => Applied::committed(facts),
            Txn::Refused(ApplyStop::Settled(applied)) => applied,
            Txn::Refused(ApplyStop::Refused(reason)) => {
                self.commit_rejection(recipe, operation, canonical, reason)
            }
            Txn::ReadFailed(error) => Applied::unknown(UnknownCause::Read(error)),
            Txn::NotWritten(UnknownCause::Begin) => {
                // WAL permits read-only recognition while another connection
                // holds the write lock; only genuinely absent operations need
                // `BEGIN IMMEDIATE`.
                self.recognise_read_only(command, canonical)
                    .unwrap_or_else(|| Applied::unknown(UnknownCause::Begin))
            }
            Txn::NotWritten(cause) => Applied::unknown(cause),
        }
    }

    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError> {
        let meta = read_meta(&self.conn).map_err(|fault| fault.read_error())?;
        match established(&self.conn, &meta, operation).map_err(|fault| fault.read_error())? {
            Established::Outcome(outcome) => Ok(Some(outcome)),
            Established::Absent => Ok(None),
        }
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved {
        let settled = |outcome| Resolved {
            outcome,
            fenced_now: false,
        };
        let written = self.transact(|conn, meta| {
            // Read again inside the transaction: the fence is written only
            // on an absence established in it.
            match established(conn, meta, operation)? {
                Established::Outcome(outcome) => return Err(Abort::Refused(Some(outcome))),
                Established::Absent => {}
            }
            if !receipts::capacity(conn, meta, operation, None)? {
                return Err(Abort::Refused(None));
            }
            // A fence holds a receipt slot. Without one no fence is
            // written, and absence proves nothing: unknown.
            charge(meta, Accounts::RECEIPT).map_err(|_| Abort::Refused(None))?;
            conn.prepare_cached("INSERT INTO fences (id) VALUES (?1)")?
                .execute([operation.to_be_bytes().as_slice()])?;
            Ok(())
        });
        match written {
            Txn::Committed(()) => {
                let origin = ReceiptOrigin::of(operation);
                if let Some(entry) = self.caches.get_mut().origin_max_op.get_mut(&origin) {
                    let seq = operation.sequence().get();
                    *entry = Some(entry.map_or(seq, |prev| prev.max(seq)));
                }
                Resolved {
                    outcome: StoreOutcome::RejectedCertain(RejectReason::Fenced),
                    fenced_now: true,
                }
            }
            Txn::Refused(Some(outcome)) => settled(outcome),
            Txn::NotWritten(UnknownCause::Commit) => {
                self.caches.get_mut().clear_after_uncertain_commit();
                settled(StoreOutcome::PendingOrUnknown)
            }
            Txn::Refused(None) | Txn::ReadFailed(_) | Txn::NotWritten(_) => {
                settled(StoreOutcome::PendingOrUnknown)
            }
        }
    }

    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        let clears_receipts = matches!(command, AdminCommand::CollectClosedEpochs { .. });
        let touches_sessions = matches!(
            command,
            AdminCommand::CreateSession { .. } | AdminCommand::DeleteSession { .. }
        );
        match self.transact(|conn, meta| stage_admin(conn, meta, command)) {
            Txn::Committed(done) => {
                let caches = self.caches.get_mut();
                if clears_receipts {
                    caches.clear_receipt_caches();
                }
                if touches_sessions {
                    caches.active_sessions.clear();
                }
                Ok(done)
            }
            Txn::Refused(refusal) => Err(refusal),
            Txn::NotWritten(UnknownCause::Commit) => {
                self.caches.get_mut().clear_after_uncertain_commit();
                Err(AdminRefused::WriteFailed)
            }
            Txn::ReadFailed(_) | Txn::NotWritten(_) => Err(AdminRefused::WriteFailed),
        }
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        let mut scan = self.recovery_scan.borrow_mut().take().unwrap_or_default();
        let page = self.recover_with_scan(cursor, limit, budget, &mut scan);
        // Kept when the page is refused too: what it holds is of the state
        // it names, and a refused page is asked again from the same cursor.
        *self.recovery_scan.borrow_mut() = Some(scan);
        page
    }

    fn read_work_with_budget(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        let mut caches = self.caches.borrow_mut();
        pubsub::work(&self.conn, &mut caches, session, after, limit, budget)
            .map_err(|fault| fault.read_error())
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        self.read_snapshot(budget)
            .map_err(|fault| fault.read_error())
    }
}

#[cfg(test)]
mod writer_lease_tests {
    use super::*;

    #[test]
    fn dropping_the_store_releases_a_lease_even_if_its_descriptor_was_duplicated() {
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-duplicated-writer-lease-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("isolated directory");
        let path = directory.join("store.sqlite");
        let store = SqliteStore::create(
            &path,
            StoreIncarnation::new(1),
            Limits {
                stored_bytes: 4096,
                references: References::new(16),
                exchange_slots: ExchangeSlots::new(4),
                receipt_slots: ReceiptSlots::new(8),
                max_targets_per_admission: 4,
                max_topic_bytes: 256,
                max_payload_bytes: 1024,
                max_sessions: 8,
                max_subscriptions: 16_384,
                max_subscriptions_per_session: 16_384,
                max_route_targets: 4,
                max_retained_topics: 4_096,
                max_wills: 1_024,
            },
        )
        .expect("healthy store");
        let before = store.snapshot().expect("healthy snapshot");
        // A descriptor inherited across fork refers to this same kernel open
        // file description. Keep a safe duplicate beyond the owner's lifetime
        // to make that otherwise narrow scheduling window deterministic.
        let inherited = store
            ._writer_lock
            .file
            .try_clone()
            .expect("duplicated descriptor");
        assert!(matches!(
            SqliteStore::open(&path),
            Err(OpenError::WriterAlive)
        ));
        drop(store);
        let reopened = SqliteStore::open(&path);
        assert!(
            reopened.is_ok(),
            "the store dropped, but an inherited descriptor kept its lease: {reopened:?}"
        );
        let reopened = reopened.expect("the owner released its lease");
        assert_eq!(reopened.snapshot().expect("healthy snapshot"), before);
        drop(inherited);
        assert!(
            matches!(SqliteStore::open(&path), Err(OpenError::WriterAlive)),
            "closing the old duplicate must not release the new owner's lease"
        );
        drop(reopened);
        drop(SqliteStore::open(&path).expect("the next owner also releases its lease"));
        std::fs::remove_dir_all(directory).expect("cleanup");
    }

    /// Without the route through `/proc` the lease reaches its directory by
    /// the canonical path it was taken under: once the directory is renamed
    /// that path reaches nothing, and the removal of its sidecars is
    /// refused, every sidecar kept.
    #[test]
    fn a_lease_without_the_proc_route_refuses_to_remove_sidecars_of_a_moved_directory() {
        NO_PROC_ROUTE.with(|off| off.set(true));
        let root =
            std::env::temp_dir().join(format!("mqttiumd-lease-fallback-{}", std::process::id()));
        let (a, moved) = (root.join("a"), root.join("moved"));
        std::fs::create_dir_all(&a).expect("isolated directory");
        let lease = acquire_writer_lock(&a.join("state.sqlite")).expect("the lease");
        std::fs::rename(&a, &moved).expect("the directory moves");
        let sidecars = [
            moved.join("state.sqlite-wal"),
            moved.join("state.sqlite-shm"),
        ];
        for sidecar in &sidecars {
            std::fs::write(sidecar, b"live").expect("a sidecar");
        }
        let removed = snapshot::remove_state_sidecars(&moved.join("state.sqlite"), &lease);
        assert!(
            matches!(removed, Err(OpenError::WriterLock(_))),
            "the removal is refused: {removed:?}"
        );
        for sidecar in &sidecars {
            assert!(sidecar.exists(), "{} is kept", sidecar.display());
        }
        drop(lease);
        NO_PROC_ROUTE.with(|off| off.set(false));
        std::fs::remove_dir_all(root).expect("cleanup");
    }
}

#[cfg(test)]
mod transaction_read_tests {
    use super::*;
    use mqttiumd_contract::command::{OpeningAttempt, OpeningTicket, StartupNonce};
    use std::cell::Cell;

    std::thread_local! {
        // One-shot fault at the first metadata read *inside* a transaction.
        // Initial and final ledger reads are deliberately healthy.
        static FAILURE: Cell<Option<ReadError>> = const { Cell::new(None) };
    }

    std::thread_local! {
        // How many metadata reads inside a transaction pass before the
        // fault above is taken: a group reads once for each member before
        // its savepoint and once inside it.
        static HEALTHY_READS: Cell<u32> = const { Cell::new(0) };
    }

    pub(crate) fn take_if_transaction(conn: &Connection) -> Option<ReadError> {
        if conn.is_autocommit() || FAILURE.with(|failure| failure.get().is_none()) {
            return None;
        }
        let healthy = HEALTHY_READS.with(Cell::get);
        if healthy > 0 {
            HEALTHY_READS.with(|reads| reads.set(healthy - 1));
            return None;
        }
        FAILURE.with(|failure| failure.take())
    }

    #[test]
    fn an_opening_keeps_the_read_cause_when_only_its_transactional_read_fails() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-opening-read-{}", std::process::id()));
        std::fs::create_dir_all(&directory).expect("test directory");
        let path = directory.join("store.sqlite");
        let mut store = SqliteStore::create(
            &path,
            StoreIncarnation::new(1),
            Limits {
                stored_bytes: 4096,
                references: References::new(16),
                exchange_slots: ExchangeSlots::new(4),
                receipt_slots: ReceiptSlots::new(8),
                max_targets_per_admission: 4,
                max_topic_bytes: 256,
                max_payload_bytes: 1024,
                max_sessions: 8,
                max_subscriptions: 16_384,
                max_subscriptions_per_session: 16_384,
                max_route_targets: 4,
                max_retained_topics: 4_096,
                max_wills: 1_024,
            },
        )
        .expect("healthy store");
        let before = store.snapshot().expect("healthy initial snapshot");
        let command = OpenEpoch {
            attempt: OpeningAttempt {
                startup: StartupNonce::new([3; 16]),
                ticket: OpeningTicket::new(1),
            },
            incarnation: before.ledger.incarnation(),
            after: before.ledger.last_opened(),
        };
        for cause in [
            ReadError::InvalidData,
            ReadError::LimitExceeded,
            ReadError::Unavailable,
            ReadError::Io,
            ReadError::AllocationFailed,
        ] {
            FAILURE.with(|failure| failure.set(Some(cause)));
            assert_eq!(store.open_epoch(&command), Err(cause));
            assert_eq!(store.snapshot().expect("fault is one-shot"), before);
        }
        assert!(matches!(
            store.open_epoch(&command),
            Ok(OpeningOutcome::Committed(_))
        ));
        drop(store);
        std::fs::remove_dir_all(directory).expect("cleanup");
    }

    /// A member of a group whose transactional read fails is answered as
    /// `apply` answers it, unknown, and leaves nothing; the members around
    /// it are committed with the group (record 0045).
    #[test]
    fn a_member_whose_read_fails_is_unknown_and_the_group_still_commits() {
        use mqttiumd_lab::store::conformance::{World, fixture_limits};

        // The reads of a group of three inside its transaction, in order:
        // before and inside the savepoint of each member.
        for (healthy, failed) in [(0, 0), (1, 0), (2, 1), (3, 1), (4, 2), (5, 2)] {
            let directory = std::env::temp_dir().join(format!(
                "mqttiumd-group-read-{}-{healthy}",
                std::process::id()
            ));
            std::fs::create_dir_all(&directory).expect("test directory");
            let path = directory.join("store.sqlite");
            let mut world = World::with_limits(
                &|incarnation, limits| {
                    SqliteStore::create(&path, incarnation, limits).expect("healthy store")
                },
                fixture_limits(),
            );
            let commands = [
                world.admission(1, 7, b"payload", &[world.b, world.c]),
                world.admission(2, 8, b"payload", &[world.b]),
                world.admission(3, 9, b"payload", &[world.c]),
            ];
            let members: Vec<&Command> = commands.iter().collect();
            HEALTHY_READS.with(|reads| reads.set(healthy));
            FAILURE.with(|failure| failure.set(Some(ReadError::Io)));
            let replies = world.store.apply_group(&members);
            assert_eq!(
                FAILURE.with(|failure| failure.take()),
                None,
                "read {healthy} of the group took the fault"
            );
            let replies = replies.expect("within the bound");
            let mut expected = [true; 3];
            expected[failed] = false;
            assert_eq!(
                replies
                    .iter()
                    .map(|applied| applied.committed_now())
                    .collect::<Vec<_>>(),
                expected,
                "fault at read {healthy}"
            );
            assert_eq!(
                replies[failed],
                Applied::unknown(UnknownCause::Read(ReadError::Io))
            );
            let state = world.store.snapshot().expect("healthy snapshot");
            assert_eq!(state.operations.len(), 2);
            assert_eq!(state.publications.len(), 2);
            let absent = commands[failed].recipe.get().operation();
            assert!(!state.operations.contains_key(&absent));
            assert_eq!(world.store.established(absent), Ok(None));
            // Submitted again, it is decided as a first submission.
            assert!(world.store.apply(&commands[failed]).committed_now());
            drop(world);
            std::fs::remove_dir_all(directory).expect("cleanup");
        }
    }
}

#[cfg(test)]
mod counts_tests;

#[cfg(test)]
mod retained_cache_tests;

#[cfg(test)]
mod review_tests {
    use super::*;
    use mqttiumd_contract::command::FrozenRecipe;
    use mqttiumd_contract::ids::LogicalOwnerId;
    use mqttiumd_contract::outcome::StoreReply;
    use mqttiumd_lab::store::conformance::{
        INCARNATION, World, fixture_limits, operation_id, publication_id,
    };

    struct WitnessBudgetGuard;
    impl Drop for WitnessBudgetGuard {
        fn drop(&mut self) {
            retained::set_witness_budget_for_test(None);
        }
    }

    fn roomy() -> Limits {
        Limits {
            stored_bytes: 1 << 20,
            references: References::new(1024),
            exchange_slots: ExchangeSlots::new(256),
            receipt_slots: ReceiptSlots::new(1024),
            ..fixture_limits()
        }
    }

    #[test]
    fn cold_witness_live_publication_collision_records_certain_rejection_above_budget() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-cold-witness-live-pk-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        // Keep publication P (seq 1) live and accumulate 5 receipts in the
        // origin without collecting them.
        for seq in 1..=5u64 {
            let cmd = world.admission(seq, u16::try_from(seq).expect("fits"), b"live", &[world.b]);
            assert!(world.store.apply(&cmd).committed_now());
        }
        let epoch = world.epoch;
        let colliding_pub = publication_id(epoch, 1);
        let base = world.admission(10, 10, b"fresh-payload", &[world.b]);
        let mut admit = match Recipe::decode_canonical(&base.recipe.to_canonical_bytes(), 16, 256)
            .expect("decode")
        {
            Recipe::AdmitPublication(admit) => admit,
            other => panic!("expected AdmitPublication, got {other:?}"),
        };
        admit.publication = colliding_pub;
        let targets: Vec<_> = admit
            .targets
            .as_slice()
            .iter()
            .copied()
            .map(|mut t| {
                t.delivery.publication = colliding_pub;
                t
            })
            .collect();
        admit.targets = BoundedVec::from_slice(&targets, 16).expect("fits").into();
        let reusing = Command {
            recipe: FrozenRecipe::freeze(Recipe::AdmitPublication(admit)).expect("valid"),
            payload: base.payload.clone(),
        };
        drop(world);

        // Reopen so the origin witness is cold, then reduce the witness row
        // budget below the 5 stored receipts.
        let mut reopened = SqliteStore::open(&path).expect("reopen");
        retained::set_witness_budget_for_test(Some(ReadBudget {
            max_rows: 2,
            ..ReadBudget::SNAPSHOT
        }));
        let _guard = WitnessBudgetGuard;

        let reply = reopened.apply(&reusing);
        assert_eq!(
            reply.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        );
        assert!(reply.wrote(), "durable rejection receipt must be recorded");
        assert_eq!(
            reopened.established(reusing.recipe.operation()),
            Ok(Some(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            )))
        );

        drop(_guard);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fence_max_load_failure_still_recognises_existing_operation_receipt() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-fence-max-fallback-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        let cmd1 = world.admission(1, 1, b"first", &[world.b]);
        let first = world.store.apply(&cmd1);
        assert!(first.committed_now());
        let epoch = world.epoch;
        drop(world);

        // Reopen with cold caches, then inject a malformed unrelated fence key
        // in the same origin's key range from a second raw connection (which
        // also advances `PRAGMA data_version`).
        let mut reopened = SqliteStore::open(&path).expect("reopen");
        let mut bad_fence = Vec::with_capacity(33);
        bad_fence.extend_from_slice(&INCARNATION.to_be_bytes());
        bad_fence.extend_from_slice(&epoch.to_be_bytes());
        bad_fence.extend_from_slice(&LogicalOwnerId::new(0).to_be_bytes());
        bad_fence.extend_from_slice(&[0x80; 9]);
        let raw = Connection::open(&path).expect("raw connection");
        raw.execute_batch("PRAGMA ignore_check_constraints = ON;")
            .expect("ignore checks");
        raw.execute("INSERT INTO fences(id) VALUES(?1)", [&bad_fence])
            .expect("insert malformed fence");
        drop(raw);

        // Retrying cmd1 must still recognise its committed receipt without
        // letting the unrelated fence-maximum load failure block exact lookup.
        let retry = reopened.apply(&cmd1);
        assert_eq!(retry.reply(), first.reply());
        assert!(!retry.wrote());

        // Sanity: the valid operation id itself is unaffected.
        let _ = operation_id(epoch, 1);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn negative_origin_caches_stay_bounded_across_distinct_owners_in_closed_epoch() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-bounded-origin-caches-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        let epoch1 = world.epoch;
        let cmd_ep1 = world.admission(1, 1, b"ep1", &[world.b]);
        let first_ep1 = world.store.apply(&cmd_ep1);
        assert!(first_ep1.committed_now());

        let fenced_ep1_op = operation_id(epoch1, 5);
        assert!(world.store.resolve_and_fence(fenced_ep1_op).fenced_now);

        // Open epoch 2, leaving epoch 1 closed and uncollected.
        world.epoch = mqttiumd_lab::store::conformance::open(&mut world.store);
        let cmd_ep2 = world.admission(1, 2, b"ep2", &[world.b]);
        assert!(world.store.apply(&cmd_ep2).committed_now());

        let release_for = |owner: u64, seq: u64| Command {
            recipe: FrozenRecipe::freeze(Recipe::ReleaseInbound(ReleaseInbound {
                operation: OperationId::new(
                    INCARNATION,
                    epoch1,
                    LogicalOwnerId::new(owner),
                    OperationSeq::new(seq),
                ),
                source_session: world.producer,
                packet_id: InboundPacketId::new(1).expect("non-zero"),
                exchange: mqttiumd_contract::ids::ExchangeId {
                    session: world.producer,
                    generation: mqttiumd_contract::ids::ExchangeGeneration::new(1),
                },
            }))
            .expect("valid"),
            payload: None,
        };

        for owner in 1..=600u64 {
            let cmd = release_for(owner, 1);
            let reply = world.store.apply(&cmd);
            assert_eq!(
                reply.reply(),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::EpochClosed))
            );
            assert!(!reply.wrote());
        }

        let caches = world.store.caches.get_mut();
        assert!(
            caches.frontiers.len() <= 256,
            "frontiers cache grew unboundedly: {}",
            caches.frontiers.len()
        );
        assert!(
            caches.origin_max_op.len() <= 256,
            "origin_max_op cache grew unboundedly: {}",
            caches.origin_max_op.len()
        );

        // Existing replies in closed epoch 1 stay unchanged.
        let retry_ep1 = world.store.apply(&cmd_ep1);
        assert_eq!(retry_ep1.reply(), first_ep1.reply());
        assert!(!retry_ep1.wrote());

        let fenced_reply = world.store.apply(&release_for(0, 5));
        assert_eq!(
            fenced_reply.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
        );
        assert!(!fenced_reply.wrote());

        let closed_again = world.store.apply(&release_for(1, 1));
        assert_eq!(
            closed_again.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::EpochClosed))
        );
        assert!(!closed_again.wrote());

        drop(world);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[allow(clippy::too_many_arguments)]
    fn retained_pub(
        world: &World<SqliteStore>,
        seq: u64,
        pub_seq: u64,
        pay_seq: u64,
        source_rev: u64,
        route_rev: Revision,
        topic: &[u8],
        payload: &[u8],
        targets: &[SessionId],
    ) -> mqttiumd_contract::retained::RetainedPublication {
        use mqttiumd_contract::command::{
            AdmitPublication, Costs, DeliveryCause, PayloadRef, Source, Target, TargetVec,
        };
        use mqttiumd_contract::ids::{
            DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, PayloadId, PayloadSeq,
            RequestId, RequestSeq,
        };
        use mqttiumd_contract::retained::{RetainMask, RetainedPublication};

        let owner = LogicalOwnerId::new(0);
        let op = operation_id(world.epoch, seq);
        let publication = publication_id(world.epoch, pub_seq);
        let length = PayloadBytes::new(payload.len() as u64);
        let refs = targets.len() as u64 + u64::from(!payload.is_empty());
        let target_items: Vec<Target> = targets
            .iter()
            .enumerate()
            .map(|(i, &session)| Target {
                delivery: DeliveryId {
                    publication,
                    index: i as u32,
                },
                session,
                session_revision: Revision::new(1),
                effective_qos: Qos::AtLeastOnce,
                cause: DeliveryCause::LiveExact,
            })
            .collect();
        RetainedPublication {
            admission: AdmitPublication {
                operation: op,
                request: RequestId::new(INCARNATION, world.epoch, owner, RequestSeq::new(seq)),
                publication,
                source: Source {
                    session: world.producer,
                    session_revision: Revision::new(source_rev),
                    packet_id: InboundPacketId::new(((seq % 60_000) + 1) as u16).expect("nz"),
                    exchange: ExchangeId {
                        session: world.producer,
                        generation: ExchangeGeneration::new(seq),
                    },
                },
                route_revision: route_rev,
                qos: Qos::AtLeastOnce,
                retain: true,
                topic: SharedBytes::copy_from(topic, 256).expect("fits"),
                payload: PayloadRef {
                    id: PayloadId::new(INCARNATION, world.epoch, owner, PayloadSeq::new(pay_seq)),
                    length,
                },
                costs: Costs {
                    payload_bytes: length,
                    references: References::new(refs),
                    exchange_slots: ExchangeSlots::new(0),
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: TargetVec::from_slice(&target_items, 8).expect("fits"),
            },
            retain_targets: RetainMask::EMPTY,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn retained_cmd(
        world: &World<SqliteStore>,
        seq: u64,
        pub_seq: u64,
        pay_seq: u64,
        source_rev: u64,
        route_rev: Revision,
        topic: &[u8],
        payload: &[u8],
        targets: &[SessionId],
    ) -> Command {
        let ret = retained_pub(
            world, seq, pub_seq, pay_seq, source_rev, route_rev, topic, payload, targets,
        );
        Command {
            recipe: FrozenRecipe::freeze(Recipe::RetainedPublication(ret)).expect("valid"),
            payload: Some(SharedBytes::copy_from(payload, 1024).expect("fits")),
        }
    }

    fn replay_sub_cmd(
        world: &World<SqliteStore>,
        op_seq: u64,
        first_pub_seq: u64,
        session: SessionId,
        route_rev: Revision,
        filter: &[u8],
    ) -> Command {
        use mqttiumd_contract::capacity::BoundedVec;
        use mqttiumd_contract::command::UpdateSubscriptions;
        use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
        use mqttiumd_contract::retained::ReplaySubscriptions;

        Command {
            recipe: FrozenRecipe::freeze(Recipe::ReplaySubscriptions(ReplaySubscriptions {
                update: UpdateSubscriptions {
                    operation: operation_id(world.epoch, op_seq),
                    session,
                    session_revision: Revision::new(1),
                    route_revision: route_rev,
                    changes: BoundedVec::from_slice(
                        &[GrantedSubscriptionChange {
                            topic: SharedBytes::copy_from(filter, 256).expect("fits"),
                            granted: Some(Qos::AtLeastOnce),
                            options: SubscriptionOptions::DEFAULT,
                        }],
                        8,
                    )
                    .expect("fits"),
                },
                first_publication: publication_id(world.epoch, first_pub_seq),
            }))
            .expect("valid"),
            payload: None,
        }
    }

    #[test]
    fn retained_cache_overlay_in_apply_group_and_savepoint_rollback() {
        let dir =
            std::env::temp_dir().join(format!("mqttiumd-ret-group-overlay-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        // Seed topic `a/1` and warm retained cache.
        let seed = retained_cmd(
            &world,
            1,
            1,
            1,
            1,
            world.route_revision,
            b"a/1",
            b"initial",
            &[],
        );
        assert!(world.store.apply(&seed).committed_now());

        // One apply_group:
        // 1. Overwrite `a/1` with "v2" (pub 2) -> commits
        // 2. Install `a/2` with "v3" (pub 3) -> commits
        // 3. Refused overwrite of `a/1` (bad source_rev=99 -> rolled back savepoint!)
        // 4. Subscribe `world.b` to `a/+` -> must replay pub 2 ("v2") and pub 3 ("v3"), NOT refused pub 4!
        // 5. Clear `a/1` -> commits
        // 6. Subscribe `world.c` to `a/+` -> must replay only pub 3 ("v3")!
        let m1 = retained_cmd(
            &world,
            2,
            2,
            2,
            1,
            world.route_revision,
            b"a/1",
            b"v2-payload",
            &[],
        );
        let m2 = retained_cmd(
            &world,
            3,
            3,
            3,
            1,
            world.route_revision,
            b"a/2",
            b"v3-payload",
            &[],
        );
        let m3_refused = retained_cmd(
            &world,
            4,
            4,
            4,
            99,
            world.route_revision,
            b"a/1",
            b"bad-refused",
            &[],
        );
        let m4_sub_b = replay_sub_cmd(&world, 5, 100_000, world.b, world.route_revision, b"a/+");
        let rev_after_b = Revision::new(world.route_revision.get() + 1);
        let m5_clear = retained_cmd(&world, 6, 6, 6, 1, rev_after_b, b"a/1", b"", &[]);
        let m6_sub_c = replay_sub_cmd(&world, 7, 200_000, world.c, rev_after_b, b"a/+");

        let replies = world
            .store
            .apply_group(&[&m1, &m2, &m3_refused, &m4_sub_b, &m5_clear, &m6_sub_c])
            .expect("group");
        assert!(replies[0].committed_now());
        assert!(replies[1].committed_now());
        assert_eq!(
            replies[2].reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        );
        assert!(replies[3].committed_now());
        assert!(replies[4].committed_now());
        assert!(replies[5].committed_now());

        let snap = world.store.snapshot().expect("snapshot");
        assert_eq!(snap.retained.len(), 1);
        assert_eq!(
            snap.retained[b"a/2".as_slice()].publication,
            publication_id(world.epoch, 3)
        );
        // world.b got 2 replayed obligations (pub 100_000 and 100_001); world.c got 1 (pub 200_000).
        let b_obls: Vec<_> = snap
            .obligations
            .values()
            .filter(|o| o.target == world.b)
            .collect();
        let c_obls: Vec<_> = snap
            .obligations
            .values()
            .filter(|o| o.target == world.c)
            .collect();
        assert_eq!(b_obls.len(), 2);
        assert_eq!(c_obls.len(), 1);
        assert_eq!(
            snap.publications[&publication_id(world.epoch, 100_000)].payload,
            mqttiumd_contract::ids::PayloadId::new(
                INCARNATION,
                world.epoch,
                LogicalOwnerId::new(0),
                mqttiumd_contract::ids::PayloadSeq::new(2),
            )
        );
        assert_eq!(
            snap.publications[&publication_id(world.epoch, 200_000)].payload,
            mqttiumd_contract::ids::PayloadId::new(
                INCARNATION,
                world.epoch,
                LogicalOwnerId::new(0),
                mqttiumd_contract::ids::PayloadSeq::new(3),
            )
        );

        drop(world);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retained_overwrite_reusing_replaced_publication_or_payload_id_is_refused() {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-ret-reuse-replaced-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        let seed = retained_cmd(
            &world,
            1,
            10,
            20,
            1,
            world.route_revision,
            b"t/reuse",
            b"original",
            &[],
        );
        assert!(world.store.apply(&seed).committed_now());
        // Warm retained cache with a second topic.
        let other = retained_cmd(
            &world,
            2,
            11,
            21,
            1,
            world.route_revision,
            b"t/other",
            b"other",
            &[],
        );
        assert!(world.store.apply(&other).committed_now());

        // Attempt to overwrite `t/reuse` reusing old publication id 10 (fresh op 3, fresh payload 22).
        let reuse_pub = retained_cmd(
            &world,
            3,
            10,
            22,
            1,
            world.route_revision,
            b"t/reuse",
            b"replacement",
            &[],
        );
        let r1 = world.store.apply(&reuse_pub);
        assert_eq!(
            r1.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        );

        // Attempt to overwrite `t/reuse` reusing old payload id 20 (fresh op 4, fresh pub 12).
        let reuse_pay = retained_cmd(
            &world,
            4,
            12,
            20,
            1,
            world.route_revision,
            b"t/reuse",
            b"replacement2",
            &[],
        );
        let r2 = world.store.apply(&reuse_pay);
        assert_eq!(
            r2.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        );

        let snap = world.store.snapshot().expect("snapshot");
        assert_eq!(
            snap.retained[b"t/reuse".as_slice()].publication,
            publication_id(world.epoch, 10)
        );

        drop(world);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retained_overwrite_while_subscriber_holds_obligation_preserves_shared_payload() {
        use mqttiumd_contract::command::{ClaimDelivery, FinishDelivery};
        use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId};

        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-ret-shared-payload-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        // Install retained message on `t/shared` with 1 subscriber obligation (refs = 2).
        let first = retained_cmd(
            &world,
            1,
            1,
            1,
            1,
            world.route_revision,
            b"t/shared",
            b"shared-bytes",
            &[world.b],
        );
        assert!(world.store.apply(&first).committed_now());

        // Overwrite `t/shared` BEFORE subscriber ACKs -> DELETE WHERE refs=1 must fall back
        // to decrementing refs 2 -> 1 without deleting the payload!
        let second = retained_cmd(
            &world,
            2,
            2,
            2,
            1,
            world.route_revision,
            b"t/shared",
            b"newer-bytes",
            &[],
        );
        assert!(world.store.apply(&second).committed_now());

        let snap_mid = world.store.snapshot().expect("mid snapshot");
        let pay1 = mqttiumd_contract::ids::PayloadId::new(
            INCARNATION,
            world.epoch,
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::PayloadSeq::new(1),
        );
        assert_eq!(snap_mid.payloads[&pay1].references, 1);
        assert_eq!(snap_mid.payloads[&pay1].bytes.as_slice(), b"shared-bytes");

        // Subscriber claims and finishes delivery -> pub 1 and pay 1 now disappear cleanly.
        let delivery = DeliveryId {
            publication: publication_id(world.epoch, 1),
            index: 0,
        };
        let claim_op = operation_id(world.epoch, 3);
        let claim = Command {
            recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
                operation: claim_op,
                delivery,
                target: world.b,
                target_revision: Revision::new(1),
                packet_id: OutboundPacketId::new(7).expect("nz"),
            }))
            .expect("valid"),
            payload: None,
        };
        assert!(world.store.apply(&claim).committed_now());
        let finish = Command {
            recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
                operation: operation_id(world.epoch, 4),
                delivery,
                target: world.b,
                target_revision: Revision::new(1),
                packet_id: OutboundPacketId::new(7).expect("nz"),
                claim: claim_op,
            }))
            .expect("valid"),
            payload: None,
        };
        assert!(world.store.apply(&finish).committed_now());

        let snap_end = world.store.snapshot().expect("end snapshot");
        assert!(!snap_end.payloads.contains_key(&pay1));
        assert!(
            !snap_end
                .publications
                .contains_key(&publication_id(world.epoch, 1))
        );
        assert_eq!(
            snap_end.retained[b"t/shared".as_slice()].publication,
            publication_id(world.epoch, 2)
        );

        drop(world);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retained_cache_invalidates_on_expire_external_write_and_failing_durability() {
        let dir =
            std::env::temp_dir().join(format!("mqttiumd-ret-invalidation-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("store.sqlite");

        let mut world = World::with_limits(
            &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("create"),
            roomy(),
        );
        let t0 = MessageTime {
            domain: [1; 32],
            tick: 1_000_000_000,
        };
        let t_expired = MessageTime {
            domain: [1; 32],
            tick: 5_000_000_000,
        };
        world
            .store
            .checkpoint_session_clock(
                None,
                mqttiumd_store_api::SessionClockReading {
                    domain: t0.domain,
                    tick: t0.tick,
                },
            )
            .expect("clock");

        // Install an expiring retained topic `e/1` (interval = 1s) and a durable one `e/2`.
        let ret_inner = retained_pub(
            &world,
            1,
            1,
            1,
            1,
            world.route_revision,
            b"e/1",
            b"expiring",
            &[],
        );
        let exp_cmd = Command {
            recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(
                mqttiumd_contract::message_expiry::ExpiringPublication {
                    admission: ExpiringAdmission::Qos12(ret_inner),
                    expiry: MessageExpiry {
                        observed: t0,
                        interval: 1,
                    },
                },
            ))
            .expect("valid"),
            payload: Some(SharedBytes::copy_from(b"expiring", 1024).expect("fits")),
        };
        assert!(world.store.apply(&exp_cmd).committed_now());

        let durable = retained_cmd(
            &world,
            2,
            2,
            2,
            1,
            world.route_revision,
            b"e/2",
            b"durable",
            &[],
        );
        assert!(world.store.apply(&durable).committed_now());

        // 1. Expire `e/1` via expire_messages -> cache must invalidate so subscribe sees only `e/2`.
        let sweep = world
            .store
            .expire_messages(t_expired, None, 4)
            .expect("expire");
        assert_eq!(sweep.retained_removed, 1);
        assert!(world.store.caches.get_mut().retained.is_none());

        let sub1 = replay_sub_cmd(&world, 3, 100_000, world.b, world.route_revision, b"e/+");
        assert!(world.store.apply(&sub1).committed_now());
        let rev1 = Revision::new(world.route_revision.get() + 1);
        let snap1 = world.store.snapshot().expect("snap1");
        assert_eq!(
            snap1
                .obligations
                .values()
                .filter(|o| o.target == world.b)
                .count(),
            1,
            "expired retained topic e/1 must not be replayed from stale cache"
        );

        // 2. Failing durability on a retained overwrite must NOT poison the cache.
        world.store.set_durability(Durability::Failing);
        let fail_cmd = retained_cmd(&world, 4, 4, 4, 1, rev1, b"e/2", b"uncommitted", &[]);
        assert_eq!(
            world.store.apply(&fail_cmd),
            Applied::unknown(UnknownCause::FailingMedium)
        );
        world.store.set_durability(Durability::Available);
        let sub2 = replay_sub_cmd(&world, 5, 200_000, world.c, rev1, b"e/+");
        assert!(world.store.apply(&sub2).committed_now());
        let snap2 = world.store.snapshot().expect("snap2");
        assert_eq!(
            snap2.publications[&publication_id(world.epoch, 200_000)].payload,
            mqttiumd_contract::ids::PayloadId::new(
                INCARNATION,
                world.epoch,
                LogicalOwnerId::new(0),
                mqttiumd_contract::ids::PayloadSeq::new(2),
            )
        );

        // 3. External SQLite mutation advances `PRAGMA data_version` -> invalidates cache.
        let raw = Connection::open(&path).expect("raw");
        raw.execute("DELETE FROM retained WHERE topic=?1", [b"e/2".as_slice()])
            .expect("external delete");
        drop(raw);
        let rev2 = Revision::new(rev1.get() + 1);
        let clear_after_ext = retained_cmd(&world, 6, 6, 6, 1, rev2, b"e/2", b"", &[]);
        assert!(world.store.apply(&clear_after_ext).committed_now());
        assert!(
            world
                .store
                .caches
                .get_mut()
                .retained
                .as_ref()
                .expect("reloaded")
                .topics
                .is_empty()
        );

        drop(world);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod recovery_scan_tests {
    use super::*;
    use mqttiumd_contract::ids::{LogicalOwnerId, PayloadSeq, PublicationSeq};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    type Seam = Box<dyn FnMut(&'static str)>;

    thread_local! {
        /// What a test does at a seam of a recovery page: `before_pin`,
        /// once its read transaction began and before its first read;
        /// `pinned`, once that read fixed its snapshot.
        static SEAM: std::cell::RefCell<Option<Seam>> = const { std::cell::RefCell::new(None) };
    }

    thread_local! {
        /// Per section, the pages that read its first rows, went on after
        /// a key, or counted rows from its start.
        static BRANCHES: std::cell::RefCell<[[usize; 3]; SECTIONS]> =
            const { std::cell::RefCell::new([[0; 3]; SECTIONS]) };
    }

    pub(super) fn branch(section: usize, taken: usize) {
        BRANCHES.with(|branches| branches.borrow_mut()[section][taken] += 1);
    }

    pub(super) fn seam(at: &'static str) {
        SEAM.with(|seam| {
            if let Some(action) = seam.borrow_mut().as_mut() {
                action(at);
            }
        });
    }

    /// Runs `action` once, at the seam `at` of the next recovery page.
    fn at_seam(at: &'static str, mut action: impl FnMut() + 'static) {
        let mut done = false;
        SEAM.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |reached| {
                if reached == at && !done {
                    done = true;
                    action();
                }
            }));
        });
    }

    fn clear_seam() {
        SEAM.with(|seam| *seam.borrow_mut() = None);
    }

    const ORPHAN: &str = "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
                          VALUES (zeroblob(32), 0, zeroblob(8), zeroblob(8), 1, zeroblob(32))";

    /// A commit of another connection after a page began and before its
    /// read fixed the snapshot, on the last page: that page sees it, and
    /// checks the state again; nothing comes after it to catch it.
    #[test]
    fn a_commit_before_the_last_page_pins_its_snapshot_is_checked() {
        let (_scratch, path) = fixture("seam-before-pin");
        let store = SqliteStore::open(&path).expect("store");
        let first = store.recover(None, 1).expect("a page");
        let changed = path.clone();
        at_seam("before_pin", move || change(&changed, ORPHAN));
        let last = store.recover(first.next, 997);
        clear_seam();
        assert_eq!(last, Err(RecoveryRefused::Read(ReadError::InvalidData)));
    }

    /// A replay belongs to a subscription and starts with a commit: one of no
    /// subscription, or of a commit to come, is damage.
    #[test]
    fn a_replay_without_its_subscription_or_its_commit_is_damage() {
        for (filter, cutoff, sound) in [
            ("topic", "(SELECT revision FROM meta)", true),
            ("x'ff'", "(SELECT revision FROM meta)", false),
            ("topic", "x'ffffffffffffffff'", false),
        ] {
            let (_scratch, path) = fixture("replay-damage");
            change(
                &path,
                &format!(
                    "INSERT INTO replay_streams(session,filter,cutoff_rev) \
                     SELECT session, {filter}, {cutoff} FROM routes LIMIT 1"
                ),
            );
            let store = SqliteStore::open(&path).expect("store");
            let page = store.recover(None, 997);
            if sound {
                assert!(page.is_ok(), "{page:?}");
            } else {
                assert_eq!(page, Err(RecoveryRefused::Read(ReadError::InvalidData)));
            }
        }
    }

    /// A commit after the read of a page fixed its snapshot is not that
    /// page's: the next page sees a moved state and checks it again.
    #[test]
    fn a_commit_after_a_page_pins_its_snapshot_is_checked_by_the_next() {
        let (_scratch, path) = fixture("seam-pinned");
        let store = SqliteStore::open(&path).expect("store");
        let first = store.recover(None, 1).expect("a page");
        let changed = path.clone();
        at_seam("pinned", move || change(&changed, ORPHAN));
        let second = store.recover(first.next, 1);
        clear_seam();
        let second = second.expect("the snapshot before the commit");
        let third = store.recover(second.next, 997);
        assert_eq!(third, Err(RecoveryRefused::Read(ReadError::InvalidData)));
    }

    /// The keys of the rows of a cursor statement: a publication, and the
    /// index of an obligation when the statement has one.
    type Keys = Vec<(Vec<u8>, Option<i64>)>;

    /// What a statement of a cursor costs on the store's connection: the
    /// rows it returns, the steps of its program and the rows a full scan
    /// visited, for a first page, a late cursor and an empty range.
    fn cost(conn: &Connection, sql: &str, values: &[rusqlite::types::Value]) -> (Keys, i32, i32) {
        use rusqlite::StatementStatus;
        let mut statement = conn.prepare_cached(sql).expect("statement");
        statement.reset_status(StatementStatus::VmStep);
        statement.reset_status(StatementStatus::FullscanStep);
        let keyed = statement.column_count() > 1;
        let rows = statement
            .query_map(rusqlite::params_from_iter(values.iter()), |row| {
                Ok((row.get(0)?, if keyed { Some(row.get(1)?) } else { None }))
            })
            .expect("rows")
            .collect::<Result<Vec<_>, _>>()
            .expect("keys");
        (
            rows,
            statement.get_status(StatementStatus::VmStep),
            statement.get_status(StatementStatus::FullscanStep),
        )
    }

    /// The expiry sweep's and the policy purge's cursors on the store's
    /// connection, whose plans are fixed at their first compilation: a
    /// late cursor or an empty range visits no prefix of the table.
    #[test]
    fn a_cursor_statement_visits_only_its_range() {
        use rusqlite::types::Value;
        let (_scratch, path) = fixture("cursor-plans");
        change(&path, BULK);
        let store = SqliteStore::open(&path).expect("store");
        let ids: Vec<Vec<u8>> = store
            .conn
            .prepare("SELECT id FROM publications ORDER BY id")
            .expect("ids")
            .query_map([], |row| row.get(0))
            .expect("rows")
            .collect::<Result<_, _>>()
            .expect("ids");
        assert!(ids.len() >= 1500);
        let keys: Keys = store
            .conn
            .prepare("SELECT publication, idx FROM obligations ORDER BY publication, idx")
            .expect("keys")
            .query_map([], |row| Ok((row.get(0)?, Some(row.get(1)?))))
            .expect("rows")
            .collect::<Result<_, _>>()
            .expect("keys");
        let last = ids[ids.len() - 3].clone();
        // The cursor is the first of the two obligations of a publication:
        // the second comes first after it.
        assert_eq!(keys.iter().filter(|key| key.0 == last).count(), 2);
        let late = Value::Blob(last.clone());
        let past = Value::Blob(vec![0xff; 32]);
        let publications: Keys = ids.iter().map(|id| (id.clone(), None)).collect();
        let after = |all: &[(Vec<u8>, Option<i64>)], from: &(Vec<u8>, Option<i64>), limit| {
            all.iter()
                .filter(|key| *key > from)
                .take(limit)
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut found = Vec::new();
        let mut over = Vec::new();
        for limit in [1usize, 64] {
            let bound = Value::Integer(i64::try_from(limit).expect("small"));
            let cursor = (last.clone(), None);
            let obligation = (last.clone(), Some(0));
            let end = (vec![0xff; 32], Some(0));
            for (name, sql, values, expected) in [
                (
                    "expiry first",
                    message_expiry::FIRST,
                    vec![bound.clone()],
                    publications[..limit].to_vec(),
                ),
                (
                    "expiry late",
                    message_expiry::AFTER,
                    vec![late.clone(), bound.clone()],
                    after(&publications, &cursor, limit),
                ),
                (
                    "expiry empty",
                    message_expiry::AFTER,
                    vec![past.clone(), bound.clone()],
                    Vec::new(),
                ),
                (
                    "purge first",
                    policy_purge::PAGE_FIRST,
                    vec![bound.clone()],
                    keys[..limit].to_vec(),
                ),
                (
                    "purge late",
                    policy_purge::PAGE_AFTER,
                    vec![late.clone(), Value::Integer(0), bound.clone()],
                    after(&keys, &obligation, limit),
                ),
                (
                    "purge empty",
                    policy_purge::PAGE_AFTER,
                    vec![past.clone(), Value::Integer(0), bound.clone()],
                    after(&keys, &end, limit),
                ),
            ] {
                let (rows, steps, scanned) = cost(&store.conn, sql, &values);
                assert_eq!(rows, expected, "{name}, limit {limit}");
                let line = format!(
                    "{name} {limit}: {} rows, {steps} steps, {scanned} scanned",
                    rows.len()
                );
                if scanned > 64 || steps > 64 * i32::try_from(rows.len() + 1).expect("small") {
                    over.push(line.clone());
                }
                found.push(line);
            }
        }
        eprintln!("{found:#?}");
        assert!(over.is_empty(), "{over:?}");
    }

    /// Receipt origins, operations and fences, the sections after the
    /// obligations: their rows are written here and their facts expected
    /// from what was written, not from the store's own section queries.
    /// Fences have lower identities than operations; one operation is
    /// consumed by its origin's frontier and is no fact; they are of epoch
    /// 1, and epoch 2 is open. With `operations`
    /// false the middle section is empty.
    fn tail_sections(path: &Path, operations: bool) -> Vec<RecoveredFact> {
        let raw = Connection::open(path).expect("raw writer");
        // The fixture's epoch 1 is open: its operations are the run's own,
        // not facts of an older epoch. Epoch 2 is opened in its place.
        raw.execute_batch("UPDATE meta SET last_opened = unhex('0000000000000002')")
            .expect("epoch 2");
        let incarnation: Vec<u8> = raw
            .query_row("SELECT incarnation FROM meta", [], |row| row.get(0))
            .expect("incarnation");
        let meta = read_meta(&raw).expect("meta");
        let id = |epoch: u64, owner: u64, seq: u64| {
            let mut id = incarnation.clone();
            id.extend_from_slice(&epoch.to_be_bytes());
            id.extend_from_slice(&owner.to_be_bytes());
            id.extend_from_slice(&seq.to_be_bytes());
            id
        };
        let origins = [
            (1u64, 3u64, 5u64, 2u64, 4u64),
            (1, 7, 0, 0, 0),
            (1, 11, 0, 0, 0),
        ];
        let written = [(3u64, 5u64), (3, 6), (7, 1), (7, 2), (9, 1)];
        let fences = [(1u64, 1u64), (1, 2), (2, 9)];
        for (epoch, owner, through, publication, payload) in origins {
            raw.execute(
                "INSERT INTO receipt_origins VALUES (?1,?2,?3,?4,?5)",
                params![
                    epoch.to_be_bytes().as_slice(),
                    owner.to_be_bytes().as_slice(),
                    through.to_be_bytes().as_slice(),
                    publication.to_be_bytes().as_slice(),
                    payload.to_be_bytes().as_slice()
                ],
            )
            .expect("origin");
        }
        if operations {
            for (owner, seq) in written {
                raw.execute(
                    "INSERT INTO operations(id,decision,reason,recipe) VALUES (?1,3,1,x'')",
                    [id(1, owner, seq)],
                )
                .expect("operation");
            }
        }
        for (owner, seq) in fences {
            raw.execute("INSERT INTO fences VALUES (?1)", [id(1, owner, seq)])
                .expect("fence");
        }
        let operation = |bytes: Vec<u8>, reason| RecoveredFact::Operation {
            operation: OperationId::from_be_slice(&bytes).expect("identity"),
            knowledge: Knowledge::RejectedCertain(reason),
        };
        let mut expected: Vec<RecoveredFact> = origins
            .iter()
            .map(|&(epoch, owner, through, publication, payload)| {
                RecoveredFact::ReceiptFrontier(ReceiptClosure {
                    origin: ReceiptOrigin {
                        incarnation: meta.ledger.incarnation(),
                        epoch: RunEpoch::new(epoch),
                        owner: LogicalOwnerId::new(owner),
                    },
                    through: OperationSeq::new(through),
                    publication_through: PublicationSeq::new(publication),
                    payload_through: PayloadSeq::new(payload),
                })
            })
            .collect();
        if operations {
            // (3, 5) is within the frontier of origin 3: consumed.
            for (owner, seq) in written.into_iter().filter(|w| *w != (3, 5)) {
                expected.push(operation(
                    id(1, owner, seq),
                    RejectReason::PreconditionFailed,
                ));
            }
        }
        for (owner, seq) in fences {
            expected.push(operation(id(1, owner, seq), RejectReason::Fenced));
        }
        expected
    }

    /// The facts after the obligations in pages of every size, among them
    /// 1, a page that ends exactly on the last operation and one that
    /// begins with the first fence; with and without operations. Every
    /// page is the slice its cursor names, every cursor counts the facts
    /// read before it, and the last page has none.
    #[test]
    fn the_sections_after_the_obligations_page_as_written() {
        for operations in [true, false] {
            let (_scratch, path) = fixture("tail-sections");
            let expected = tail_sections(&path, operations);
            let store = SqliteStore::open(&path).expect("store");
            let whole = store.recover(None, 997).expect("one page");
            assert!(whole.next.is_none());
            let whole = whole.facts.as_slice().to_vec();
            let tail = &whole[whole.len() - expected.len()..];
            assert_eq!(tail, expected.as_slice(), "operations: {operations}");
            assert!(!matches!(
                whole[whole.len() - expected.len() - 1],
                RecoveredFact::ReceiptFrontier(_) | RecoveredFact::Operation { .. }
            ));
            let fences = 3;
            let first_fence = whole.len() - fences;
            let mut limits: Vec<usize> = (1..=whole.len()).collect();
            // The first page ends on the last operation, or on the last
            // receipt origin without operations, the next starts on a fence.
            limits.push(first_fence);
            for limit in limits {
                let mut read = Vec::new();
                let mut cursor = None;
                loop {
                    let page = store.recover(cursor, limit).expect("a page");
                    assert_eq!(cursor.map_or(0, RecoveryCursor::position), read.len());
                    let facts = page.facts.as_slice();
                    assert_eq!(
                        facts,
                        &whole[read.len()..(read.len() + limit).min(whole.len())]
                    );
                    read.extend_from_slice(facts);
                    cursor = page.next;
                    match cursor {
                        None => break,
                        Some(next) => assert_eq!(next.position(), read.len(), "limit {limit}"),
                    }
                }
                assert_eq!(read, whole, "limit {limit}, operations: {operations}");
            }
            // A first page of exactly the facts before the first fence.
            let first = store.recover(None, first_fence).expect("a page");
            let next = first.next.expect("fences left");
            assert_eq!(next.position(), first_fence);
            let rest = store.recover(Some(next), 997).expect("the fences");
            assert_eq!(rest.facts.as_slice(), &expected[expected.len() - fences..]);
            assert!(rest.next.is_none());
        }
    }

    /// Pages read in turn go on after the key of the last row in every
    /// section: each section's first rows are read once, and no page counts
    /// rows from the start of a section.
    #[test]
    fn pages_in_turn_go_on_by_key_in_every_section() {
        let (_scratch, path) = fixture("branches");
        change(&path, BULK);
        tail_sections(&path, true);
        let store = SqliteStore::open(&path).expect("store");
        BRANCHES.with(|branches| *branches.borrow_mut() = [[0; 3]; SECTIONS]);
        let (facts, _) = paged(&store, 2, false);
        assert!(facts.len() > 9_000, "{}", facts.len());
        let taken = BRANCHES.with(|branches| *branches.borrow());
        for (section, [first, after, offset]) in taken.into_iter().enumerate() {
            assert_eq!(
                (first, after > 0, offset),
                (1, true, 0),
                "section {section}: {taken:?}"
            );
        }
    }

    /// A cursor of a traversal given up, used again on the same store after
    /// another connection's commit and a first page of a new traversal: it
    /// counts positions in the state before the commit, and is refused.
    /// With the new traversal's first page of another length, or of the
    /// same, whose cursor then differs from the old one by its read only.
    #[test]
    fn an_old_cursor_after_a_new_first_page_is_refused() {
        for same_length in [false, true] {
            let (_scratch, path) = fixture("old-cursor");
            change(&path, FOUR_ROUTES);
            let store = SqliteStore::open(&path).expect("store");
            let whole = store.recover(None, 997).expect("one page");
            let a = whole
                .facts
                .as_slice()
                .iter()
                .position(|fact| route_topics(std::slice::from_ref(fact)) == ["zz/a"])
                .expect("route A");
            let first = store.recover(None, a + 2).expect("a page");
            change(
                &path,
                "DELETE FROM routes WHERE topic = CAST('zz/a' AS BLOB)",
            );
            let length = if same_length { a + 2 } else { 1 };
            let again = store.recover(None, length).expect("a new first page");
            let (old, new) = (first.next.expect("a cursor"), again.next.expect("a cursor"));
            assert_eq!(old.revision(), new.revision());
            assert_eq!(old.position() == new.position(), same_length);
            assert_ne!(old, new);
            let old = store.recover(first.next, 997);
            assert_eq!(
                old.as_ref().map(|page| route_topics(page.facts.as_slice())),
                Err(&RecoveryRefused::FrontierMoved),
                "same length: {same_length}"
            );
        }
    }

    /// The last read number is used, and none after it: a first page is
    /// then refused, and the current read goes on.
    #[test]
    fn an_exhausted_read_number_refuses_a_new_read() {
        let (_scratch, path) = fixture("read-number");
        let store = SqliteStore::open(&path).expect("store");
        store.recover(None, 1).expect("a page");
        if let Some((number, _)) = &mut store
            .recovery_scan
            .borrow_mut()
            .as_mut()
            .expect("kept")
            .issued
        {
            *number = u64::MAX - 1;
        }
        let last = store.recover(None, 1).expect("the last read");
        assert_eq!(last.next.map(RecoveryCursor::read), Some(u64::MAX));
        assert_eq!(
            store.recover(None, 1),
            Err(RecoveryRefused::Read(ReadError::LimitExceeded))
        );
        store.recover(last.next, 1).expect("the read goes on");
    }

    /// Four routes A, B, C, D of one session, after the fixture's.
    const FOUR_ROUTES: &str = "
        INSERT INTO routes(topic,position,session,qos,options)
          SELECT CAST(t.topic AS BLOB), unhex('00000000000f0000'), s.id, 1, 0
            FROM sessions s, (SELECT 'zz/a' AS topic UNION ALL SELECT 'zz/b'
                              UNION ALL SELECT 'zz/c' UNION ALL SELECT 'zz/d') t
           WHERE s.client_id = CAST('p1-b' AS BLOB);
    ";

    fn route_topics(facts: &[RecoveredFact]) -> Vec<String> {
        facts
            .iter()
            .filter_map(|fact| match fact {
                RecoveredFact::Route { topic, .. } => {
                    let topic: &[u8] = std::borrow::Borrow::borrow(topic);
                    Some(String::from_utf8_lossy(topic).into_owned())
                }
                _ => None,
            })
            .filter(|topic| topic.starts_with("zz/"))
            .collect()
    }

    /// Routes A and B read, then a change of another connection that
    /// leaves the revision as it was: A deleted, or a route inserted
    /// before B; with the scan kept, or none. The next page is refused:
    /// read on, it would omit C or repeat B.
    #[test]
    fn an_external_commit_between_pages_moves_the_frontier() {
        for (between, evicted) in [
            (
                "DELETE FROM routes WHERE topic = CAST('zz/a' AS BLOB)",
                false,
            ),
            (
                "INSERT INTO routes(topic,position,session,qos,options) \
                 SELECT CAST('zz/a5' AS BLOB), position, session, qos, options \
                 FROM routes WHERE topic = CAST('zz/a' AS BLOB)",
                false,
            ),
            (
                "DELETE FROM routes WHERE topic = CAST('zz/a' AS BLOB)",
                true,
            ),
        ] {
            let (_scratch, path) = fixture("external-frontier");
            change(&path, FOUR_ROUTES);
            let store = SqliteStore::open(&path).expect("store");
            let whole = store.recover(None, 997).expect("one page");
            assert!(whole.next.is_none());
            let a = whole
                .facts
                .as_slice()
                .iter()
                .position(|fact| route_topics(std::slice::from_ref(fact)) == ["zz/a"])
                .expect("route A");
            let first = store.recover(None, a + 2).expect("a page");
            assert_eq!(route_topics(first.facts.as_slice()), ["zz/a", "zz/b"]);
            change(&path, between);
            if evicted {
                *store.recovery_scan.borrow_mut() = None;
            }
            let next = store.recover(first.next, 997);
            assert_eq!(
                next.as_ref()
                    .map(|page| route_topics(page.facts.as_slice())),
                Err(&RecoveryRefused::FrontierMoved),
                "{between}, evicted: {evicted}"
            );
        }
    }

    /// The directory of a fixture, removed when the test ends, passed or
    /// failed. Held until after the store of the test is dropped.
    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A store of the conformance fixture, with limits that admit the rows
    /// of `BULK`, in a directory of its own: one left by an earlier process
    /// of the same identifier is removed first.
    fn fixture(name: &str) -> (Scratch, PathBuf) {
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-recovery-scan-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir(&directory).expect("isolated directory");
        let scratch = Scratch(directory.clone());
        let path = directory.join("store.sqlite");
        let limits = Limits {
            references: References::new(4_096),
            exchange_slots: ExchangeSlots::new(512),
            max_sessions: 4_096,
            ..mqttiumd_lab::store::conformance::fixture_limits()
        };
        let world = mqttiumd_lab::store::conformance::World::with_limits(
            &|incarnation, limits| {
                SqliteStore::create(&path, incarnation, limits).expect("store created")
            },
            limits,
        );
        drop(world);
        (scratch, path)
    }

    fn change(path: &Path, sql: &str) {
        let raw = Connection::open(path).expect("raw writer");
        raw.execute_batch(sql).expect("controlled change");
    }

    /// Thousands of rows in four sections: 3,000 sessions, a route each
    /// on 50 topics (so that topics tie), 3,000 obligations of 1,500
    /// publications, 500 inbound exchanges.
    const BULK: &str = "
        CREATE TEMP TABLE n(i INTEGER PRIMARY KEY);
        WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 3000)
        INSERT INTO n SELECT i FROM c;
        INSERT INTO sessions(id,revision,state,expiry,opened_by,detached_by,deadline,owner,client_id)
          SELECT unhex(printf('%016x', 1000 + i)), t.revision, t.state, t.expiry, t.opened_by,
                 t.detached_by, t.deadline, t.owner, CAST('bulk-' || i AS BLOB)
            FROM n, (SELECT * FROM sessions WHERE client_id = CAST('p1-b' AS BLOB)) t;
        INSERT INTO routes(topic,position,session,qos,options)
          SELECT CAST('bulk/' || (i % 50) AS BLOB), unhex(printf('%016x', 100000 + i)),
                 unhex(printf('%016x', 1000 + i)), 1, 0 FROM n;
        INSERT INTO replay_streams(session,filter,cutoff_rev)
          SELECT unhex(printf('%016x', 1000 + i)), CAST('bulk/' || (i % 50) AS BLOB),
                 (SELECT revision FROM meta) FROM n;
        INSERT INTO publications(id,operation,source,qos,retain,payload,topic)
          SELECT CAST((SELECT incarnation FROM meta) || (SELECT last_opened FROM meta)
                 || unhex('0000000000000004') || unhex(printf('%016x', i)) AS BLOB),
                 CAST((SELECT incarnation FROM meta) || (SELECT last_opened FROM meta)
                 || unhex('0000000000000004') || unhex(printf('%016x', i)) AS BLOB),
                 zeroblob(8), 1, 0, zeroblob(32), x'61' FROM n WHERE i <= 1500;
        UPDATE meta SET used_publication_bytes = unhex(printf('%016x', 1500));
        INSERT INTO obligations(publication,idx,target,target_revision,qos,cause,phase,order_rev)
          SELECT p.id, k.i - 1, unhex(printf('%016x', 1000 + ((2 * n.i + k.i) % 3000) + 1)),
                 (SELECT revision FROM sessions WHERE client_id = CAST('p1-b' AS BLOB)), 1, 1, 1,
                 (SELECT revision FROM meta)
            FROM n JOIN publications p
              ON p.id = CAST((SELECT incarnation FROM meta) || (SELECT last_opened FROM meta)
                 || unhex('0000000000000004') || unhex(printf('%016x', n.i)) AS BLOB),
                 (SELECT 1 AS i UNION ALL SELECT 2) k;
        INSERT INTO inbound(session,packet_id,exchange,publication,phase)
          SELECT unhex(printf('%016x', 1000 + i)), 1,
                 CAST(unhex(printf('%016x', 1000 + i)) || unhex(printf('%016x', i)) AS BLOB),
                 (SELECT id FROM publications LIMIT 1), 1 FROM n WHERE i <= 500;
    ";

    type Paged = (Vec<RecoveredFact>, Vec<Option<RecoveryCursor>>);

    /// A scan that knows nothing but the store's current read and the state
    /// its last page was read in: its pages check it again, count its sections
    /// again and find their rows by offset.
    fn bound(store: &SqliteStore) -> RecoveryScan {
        RecoveryScan {
            issued: store.recovery_scan.borrow().as_ref().and_then(|s| s.issued),
            ..RecoveryScan::default()
        }
    }

    /// The whole inventory in pages of `limit`; with `fresh`, each page is
    /// read as before the scan was kept: checked again, its sections
    /// counted again, its rows found by their offset.
    fn paged(store: &SqliteStore, limit: usize, fresh: bool) -> Paged {
        let mut facts = Vec::new();
        let mut cursors = Vec::new();
        let mut cursor = None;
        let mut issued = None;
        loop {
            let page = if fresh {
                let mut scan = RecoveryScan {
                    issued,
                    ..RecoveryScan::default()
                };
                let page = store
                    .recover_with_scan(cursor, limit, ReadBudget::PAGE, &mut scan)
                    .expect("a page");
                issued = scan.issued;
                page
            } else {
                store.recover(cursor, limit).expect("a page")
            };
            facts.extend_from_slice(page.facts.as_slice());
            cursors.push(page.next);
            cursor = page.next;
            if cursor.is_none() {
                return (facts, cursors);
            }
        }
    }

    #[test]
    fn pages_by_key_return_the_rows_pages_by_offset_returned() {
        let (_scratch, path) = fixture("bulk");
        change(&path, BULK);
        let store = SqliteStore::open(&path).expect("store");
        let (reference, cursors) = paged(&store, 64, true);
        assert!(reference.len() > 9_000, "{}", reference.len());
        assert_eq!(paged(&store, 64, false), (reference.clone(), cursors));
        {
            // The pages went on by key: each section of rows was read to its
            // end, and the next page never counted the rows before it.
            let scan = store.recovery_scan.borrow();
            let scan = scan.as_ref().expect("kept");
            for section in [0, 1, 2, 3] {
                let total = scan.totals[section].expect("counted");
                assert!(total >= 500);
                assert_eq!(scan.resume[section].as_ref().map(|r| r.0), Some(total));
            }
        }
        for limit in [7, 997] {
            assert_eq!(paged(&store, limit, false).0, reference, "pages of {limit}");
        }
        assert_eq!(paged(&store, 997, true).0, reference);
        // Cursors read again, out of turn and at arbitrary positions: each
        // page is the one an offset gives.
        let revision = read_meta(&store.conn).expect("meta").revision;
        for position in [
            64,
            3,
            128,
            64,
            64,
            5000,
            4999,
            4999,
            reference.len() - 1,
            0,
            3003,
        ] {
            let mut known = bound(&store);
            let (read, _) = known.issued.expect("a page was read");
            let cursor = (position > 0).then(|| RecoveryCursor::new(read, revision, position));
            let page = store.recover(cursor, 64).expect("a page");
            let fresh = store
                .recover_with_scan(cursor, 64, ReadBudget::PAGE, &mut known)
                .expect("a page");
            assert_eq!(page, fresh, "at {position}");
            let end = (position + 64).min(reference.len());
            assert_eq!(page.facts.as_slice(), &reference[position..end]);
        }
        // Past the end, as before; refused again from the same cursor.
        let (read, _) = bound(&store).issued.expect("a page was read");
        let past = Some(RecoveryCursor::new(read, revision, reference.len() + 1));
        let refused = store.recover(past, 64);
        assert!(refused.is_err());
        assert_eq!(
            refused,
            store.recover_with_scan(past, 64, ReadBudget::PAGE, &mut bound(&store))
        );
        assert_eq!(store.recover(past, 64), refused);
    }

    /// The steps of the plan of `sql`.
    fn plan(conn: &Connection, sql: &str) -> Vec<String> {
        let mut statement = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("plan");
        let unbound = vec![rusqlite::types::Value::Null; statement.parameter_count()];
        statement
            .query_map(rusqlite::params_from_iter(unbound), |row| row.get(3))
            .expect("rows")
            .collect::<Result<_, _>>()
            .expect("details")
    }

    /// A page after a key seeks the key in the ordering index of its
    /// section: it reads no row before it.
    #[test]
    fn a_page_after_a_key_seeks_it() {
        let (_scratch, path) = fixture("plans");
        let conn = Connection::open(&path).expect("raw reader");
        for section in &INVENTORY {
            let details = plan(&conn, &section.after_sql());
            assert!(
                details
                    .first()
                    .is_some_and(|first| first.starts_with("SEARCH")
                        && !details.iter().any(|d| d.contains("TEMP B-TREE"))),
                "{}: {details:?}",
                section.keys
            );
        }
    }

    /// The count of the queued messages reads every delivery, in the order of
    /// their table and not through an index.
    #[test]
    fn the_queued_messages_are_counted_in_the_order_of_their_table() {
        let (_scratch, path) = fixture("queued-plan");
        let conn = Connection::open(&path).expect("raw reader");
        let details = plan(&conn, policy_purge::QUEUED);
        assert_eq!(details[0], "SCAN o", "{details:?}");
        assert!(
            details[1..].iter().all(|d| d.starts_with("SEARCH")),
            "{details:?}"
        );
    }

    /// The statements of the inventory and of the expiry sweep, each run with
    /// several limits on the store's connection and on one opened as the
    /// store opened its own before: the same rows and the same plans; the
    /// store's are compiled once, the other's again at each new limit.
    #[test]
    fn a_statement_bound_to_another_limit_is_not_compiled_again() {
        use rusqlite::StatementStatus;
        use rusqlite::types::Value;
        let (_scratch, path) = fixture("bound-limits");
        change(&path, BULK);
        let store = SqliteStore::open(&path).expect("store");
        let reference = Connection::open(&path).expect("as before");
        reference.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        assert!(
            !reference
                .db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG)
                .expect("read")
        );
        let active = Value::Integer(session_state_code(SessionState::Active));
        let mut statements: Vec<(String, Vec<Value>)> = Vec::new();
        for section in &INVENTORY {
            let base = vec![active.clone(), Value::Blob(Vec::new())];
            statements.push((section.first_sql(), base.clone()));
            let mut skipped = base;
            skipped.push(Value::Null);
            statements.push((section.offset_sql(), skipped));
        }
        statements.push((message_expiry::FIRST.to_owned(), Vec::new()));
        statements.push((
            message_expiry::AFTER.to_owned(),
            vec![Value::Blob(vec![0; 32])],
        ));
        let limits = [64, 3, 0, 1, 997, 64];
        let mut recompiled = 0;
        for (sql, fixed) in &statements {
            let run = |conn: &Connection, limit: i64| {
                let mut values = fixed.clone();
                let at = if sql.contains("OFFSET") {
                    values.len() - 1
                } else {
                    values.len()
                };
                values.insert(at, Value::Integer(limit));
                if sql.contains("OFFSET") {
                    *values.last_mut().expect("offset") = Value::Integer(limit / 2);
                }
                let mut statement = conn.prepare_cached(sql).expect("statement");
                let rows = statement
                    .query_map(rusqlite::params_from_iter(values.iter()), |row| {
                        (0..row.as_ref().column_count())
                            .map(|column| row.get::<_, Value>(column))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .expect("rows")
                    .collect::<Result<Vec<_>, _>>()
                    .expect("values");
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                    .expect("plan")
                    .query_map(rusqlite::params_from_iter(values.iter()), |row| {
                        row.get::<_, String>(3)
                    })
                    .expect("plan rows")
                    .collect::<Result<Vec<_>, _>>()
                    .expect("details");
                (rows, plan)
            };
            for limit in limits {
                assert_eq!(run(&store.conn, limit), run(&reference, limit), "{sql}");
            }
            let compiled = |conn: &Connection| {
                conn.prepare_cached(sql)
                    .expect("cached")
                    .get_status(StatementStatus::RePrepare)
            };
            assert_eq!(compiled(&store.conn), 0, "{sql}");
            recompiled += compiled(&reference);
        }
        assert!(recompiled >= statements.len() as i32, "{recompiled}");
    }

    /// A write of another connection between two pages, with the revision
    /// moved, still moves the frontier.
    #[test]
    fn an_external_revision_change_between_pages_moves_the_frontier() {
        let (_scratch, path) = fixture("external-revision");
        let store = SqliteStore::open(&path).expect("store");
        let first = store.recover(None, 2).expect("a page");
        let revision = read_meta(&store.conn).expect("meta").revision;
        change(
            &path,
            &format!(
                "UPDATE meta SET revision = x'{:016x}'",
                revision.checked_add(1).expect("small")
            ),
        );
        assert_eq!(
            store.recover(first.next, 2),
            Err(RecoveryRefused::FrontierMoved)
        );
    }

    /// Writes of another connection between two pages that leave the
    /// revision as it was: an orphan claim, a corrupt expiry, each found by
    /// a check of the whole store. The next page is refused, as a page that
    /// checks again refuses it.
    #[test]
    fn an_external_corruption_between_pages_is_refused_by_the_next_page() {
        for corruption in [
            "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
             VALUES (zeroblob(32), 0, zeroblob(8), zeroblob(8), 1, zeroblob(32))",
            "UPDATE publications SET expiry_domain = zeroblob(32), expiry_tick = zeroblob(8), \
             expiry_interval = 1",
        ] {
            let (_scratch, path) = fixture("external-corruption");
            change(&path, BULK);
            let store = SqliteStore::open(&path).expect("store");
            let first = store.recover(None, 64).expect("a page");
            let second = store.recover(first.next, 64).expect("a page");
            change(&path, corruption);
            assert_eq!(
                store.recover(second.next, 64),
                Err(RecoveryRefused::Read(ReadError::InvalidData)),
                "{corruption}"
            );
        }
    }
}
