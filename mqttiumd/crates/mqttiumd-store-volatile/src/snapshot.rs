//! File-backed handle pairing `VolatileStore` with the exclusive
//! writer lease and atomic snapshot writer.

use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mqttiumd_contract::command::{Command, EpochLedger, OpenEpoch};
use mqttiumd_contract::ids::{DeliveryId, OperationId, SessionId, StoreIncarnation};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{OpeningOutcome, StoreOutcome};
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::{
    AdminCommand, AdminDone, AdminRefused, Applied, DurableState, DurableStore, ExpiryCursor,
    Limits, MessageExpirySweep, ReadBudget, ReadError, RecoveryCursor, RecoveryPage,
    RecoveryRefused, Resolved, RunLimits, SessionClockAnchor, SessionClockReading, WillPage,
    WorkPage,
};
use mqttiumd_store_sqlite::{
    OpenError, StoragePolicy, StoredState, WriterLease, acquire_writer_lock, save_state_atomic,
};

use crate::{LogStore, Owners, VolatileStore};

/// Owns a `VolatileStore` alongside an optional exclusive `<path>.writer-lock`
/// lease for periodic or shutdown atomic snapshots.
///
/// Pure in-memory handles created via [`VolatileHandle::in_memory`] never
/// open, load, lock, or modify any database file on disk.
pub struct VolatileHandle {
    store: VolatileStore,
    path: Option<PathBuf>,
    policy: Option<Arc<StoragePolicy>>,
    lease: Option<WriterLease>,
}

impl std::fmt::Debug for VolatileHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VolatileHandle")
            .field("path", &self.path)
            .field("secured", &self.policy.is_some())
            .finish_non_exhaustive()
    }
}

impl VolatileHandle {
    /// Creates a strictly ephemeral in-memory `VolatileStore` with no database
    /// file, no writer lock, and no disk reads or writes.
    pub fn in_memory(
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: Option<StoragePolicy>,
    ) -> Result<Self, OpenError> {
        if let Some(policy) = &policy {
            policy.validate()?;
        }
        let mut store = VolatileStore::create(incarnation, limits);
        let policy = policy.map(Arc::new);
        store.owners = Owners(policy.clone());
        Ok(Self {
            store,
            path: None,
            policy,
            lease: None,
        })
    }

    /// Opens an existing SQLite database into RAM (transferring the writer
    /// lease with no lock gap), or creates an empty `VolatileStore` under the
    /// exclusive writer lease if `path` does not yet exist. One whose log
    /// holds more than the database is refused, and unchanged.
    pub fn open_or_create(
        path: &Path,
        incarnation: StoreIncarnation,
        run: impl Into<RunLimits>,
        policy: Option<StoragePolicy>,
        require_existing: bool,
    ) -> Result<Self, OpenError> {
        let run = run.into();
        let policy = policy.map(Arc::new);
        let exists = path.try_exists().map_err(OpenError::WriterLock)?;
        if exists {
            let (mut store, stored) = StoredState::read(path, policy.as_deref(), |rows| {
                LogStore::holds_no_more(path)?;
                VolatileStore::of_rows(rows)
            })?;
            store.owners = Owners(policy.clone());
            store.adopt(&run)?;
            let lease = stored.into_lease()?;
            Ok(Self {
                store,
                path: Some(path.to_path_buf()),
                policy,
                lease: Some(lease),
            })
        } else if require_existing {
            Err(OpenError::Read(ReadError::Unavailable))
        } else {
            if let Some(policy) = &policy {
                policy.validate()?;
            }
            let lease = acquire_writer_lock(path)?;
            LogStore::holds_no_more(path)?;
            let mut store = VolatileStore::create(incarnation, run.limits);
            store.owners = Owners(policy.clone());
            Ok(Self {
                store,
                path: Some(path.to_path_buf()),
                policy,
                lease: Some(lease),
            })
        }
    }

    /// Atomically snapshots the current in-memory state to `self.path` as a
    /// valid SQLite database.
    pub fn save_snapshot(&mut self) -> Result<(), OpenError> {
        let (Some(path), Some(lease)) = (&self.path, &self.lease) else {
            return Err(OpenError::Read(ReadError::Unavailable));
        };
        let state = self.store.rows().map_err(OpenError::Read)?;
        save_state_atomic(path, &state, self.policy.as_deref(), lease)
    }

    /// Snapshot target path, when backed by a disk snapshot target.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

impl Deref for VolatileHandle {
    type Target = VolatileStore;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl DerefMut for VolatileHandle {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.store
    }
}

impl DurableStore for VolatileHandle {
    /// The store under the handle holds the policy.
    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.store.set_access_policy(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.store.begin_policy_purge();
    }

    #[inline]
    fn read_wills(
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, now, limit, budget)
    }

    #[inline]
    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        self.store.read_will_of(client)
    }

    #[inline]
    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        self.store.expire_messages(now, after, limit)
    }

    #[inline]
    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        self.store.checkpoint_session_clock(expected, reading)
    }

    #[inline]
    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        self.store.collect_receipts(collection)
    }

    #[inline]
    fn receipt_frontier(&self, origin: ReceiptOrigin) -> Result<Option<ReceiptClosure>, ReadError> {
        self.store.receipt_frontier(origin)
    }

    #[inline]
    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        self.store.collect_closed_receipts(collection)
    }

    #[inline]
    fn ledger(&self) -> Result<EpochLedger, ReadError> {
        self.store.ledger()
    }

    #[inline]
    fn limits(&self) -> Result<Limits, ReadError> {
        self.store.limits()
    }

    #[inline]
    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError> {
        self.store.open_epoch(command)
    }

    #[inline]
    fn apply(&mut self, command: &Command) -> Applied {
        self.store.apply(command)
    }

    #[inline]
    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError> {
        self.store.established(operation)
    }

    #[inline]
    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved {
        self.store.resolve_and_fence(operation)
    }

    #[inline]
    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        self.store.admin(command)
    }

    #[inline]
    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        self.store.recover_with_budget(cursor, limit, budget)
    }

    #[inline]
    fn read_work_within(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        until: Option<DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        self.store
            .read_work_within(session, after, until, limit, bytes)
    }

    #[inline]
    /// The retained replay of the store it holds serves under the policy.
    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        self.store.snapshot_with_budget(budget)
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &mqttiumd_store_api::PurgeScope,
        after: Option<mqttiumd_contract::ids::DeliveryId>,
        limit: usize,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, ReadError> {
        self.store.purge_unreadable(policy, scope, after, limit)
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        self.store.queued_counts()
    }
}
