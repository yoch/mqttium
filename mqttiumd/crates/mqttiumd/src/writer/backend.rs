//! The stores a writer may serve, behind one type.

use super::*;

#[allow(clippy::large_enum_variant)]
pub(super) enum StoreBackend {
    /// The store of the `durable` and `log` modes.
    Log(LogStore),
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
    pub(super) fn refuse_writes(&mut self, refused: bool) {
        let Self::Log(store) = self else {
            panic!("the durable store");
        };
        store.set_durability(if refused {
            mqttiumd_store_api::Durability::Failing
        } else {
            mqttiumd_store_api::Durability::Available
        });
    }

    #[inline]
    pub(super) fn has_expiring_publications(&self) -> bool {
        match self {
            Self::Log(s) => s.store().has_expiring_publications(),
            Self::Volatile { handle, .. } => handle.has_expiring_publications(),
        }
    }

    /// `VolatileStore::first_expired`.
    pub(super) fn first_expired(&mut self, now: MessageTime) -> Option<ExpiryCursor> {
        match self {
            Self::Log(s) => s.first_expired(now),
            Self::Volatile { handle, .. } => handle.first_expired(now),
        }
    }

    /// The messages that `usage` counts, from memory.
    #[inline]
    pub(super) fn held(&self) -> Result<Accounts, ReadError> {
        match self {
            Self::Log(s) => Ok(s.store().usage().0),
            Self::Volatile { handle, .. } => Ok(handle.usage().0),
        }
    }

    /// What the store holds of what its limits bound, and these limits.
    pub(super) fn usage(&self) -> Result<(Accounts, Limits), ReadError> {
        match self {
            Self::Log(s) => Ok(s.store().usage()),
            Self::Volatile { handle, .. } => Ok(handle.usage()),
        }
    }

    /// `VolatileStore::values_given_up`.
    pub(super) fn values_given_up(&self) -> u64 {
        match self {
            Self::Log(s) => s.store().values_given_up(),
            Self::Volatile { handle, .. } => handle.values_given_up(),
        }
    }

    #[cfg(feature = "bench-stats")]
    pub(super) fn log_wal_len(&self) -> Option<u64> {
        match self {
            Self::Log(s) => Some(s.wal_len()),
            _ => None,
        }
    }

    pub(super) fn session_clock(&mut self) -> Result<Option<SessionClockAnchor>, OpenError> {
        match self {
            Self::Log(s) => Ok(s.rows()?.meta().session_clock),
            Self::Volatile { handle, .. } => Ok(handle.rows()?.meta().session_clock),
        }
    }

    #[inline]
    pub(super) fn apply_owned(
        &mut self,
        command: mqttiumd_contract::command::Command,
    ) -> mqttiumd_store_api::Applied {
        match self {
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

    pub(super) fn apply_group(
        &mut self,
        commands: &[&mqttiumd_contract::command::Command],
    ) -> Result<Vec<mqttiumd_store_api::Applied>, mqttiumd_store_volatile::GroupRefused> {
        match self {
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
    pub(super) fn snapshot_due(&self) -> Option<Instant> {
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
    pub(super) fn snapshot_state(&self) -> Option<(Instant, Duration, bool)> {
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
            report_log(store, events, now);
        }
    }

    /// The image a stop writes, counted in `ending`: nobody asks it to give
    /// up, whoever waits for it looks at its steps. That it begins is one: a
    /// writer that had nothing to do until now is not a stuck one.
    pub(super) fn last_image(&mut self, events: &Events, ending: &Progress) -> Result<(), Failure> {
        ending.completed();
        ending.watch(|| self.maybe_snapshot(events, true, crate::mono::now()))
    }

    /// Why a store that is `asked` to write its image has none to write:
    /// `None` for one that has.
    fn nothing_to_save(&self) -> Option<&'static str> {
        match self {
            Self::Log(_) => Some("each_change_is_on_disk"),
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
    pub(super) fn periodic_image(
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

    pub(super) fn maybe_snapshot(
        &mut self,
        events: &Events,
        force: bool,
        now: Instant,
    ) -> Result<(), Failure> {
        self.report_stall(events, now);
        match self {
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
                        report_log(store, events, now);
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

    /// Tests: `hook` hears of the steps of each write of a store on disk.
    #[cfg(feature = "test-hooks")]
    pub(super) fn set_write_hook(&mut self, hook: Option<WriteHook>) {
        if let Self::Log(s) = self {
            s.set_write_hook(hook);
        }
    }
}

#[cfg(feature = "test-hooks")]
pub(super) type WriteHook = Box<dyn FnMut(LogWritePoint) + Send>;

/// Tests: a `log` store's checkpoint size read from
/// `<hooks>/log-checkpoint-bytes`, and its image worker held while
/// `<hooks>/hold-log-image` exists (a minute at most).
#[cfg(feature = "test-hooks")]
pub(super) fn log_test_controls(store: &mut StoreBackend, hooks: &Hooks) {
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

/// Journals what `store` has to tell the operator, in the order it happened.
fn report_log(store: &mut mqttiumd_store_volatile::LogStore, events: &Events, now: Instant) {
    use mqttiumd_store_volatile::log::Report;
    while let Some(report) = store.take_report(now) {
        let (event, details) = match report {
            Report::Stalled => (
                "log_store_stalled",
                json!({"cause":"checkpoint_rename_undetermined","recovery":"reopen"}),
            ),
            Report::Late => (
                "log_checkpoint_stalled",
                json!({"cause":"image_write_pending","recovery":"automatic"}),
            ),
            Report::Failed(cause) => (
                "log_checkpoint_failed",
                json!({"cause":cause,"forced":false}),
            ),
            Report::Refusing { cause, since_ms } => (
                "log_checkpoint_failed",
                json!({"cause":cause,"forced":false,"refusing_since_ms":since_ms}),
            ),
            Report::Recovered => ("log_checkpoint_saved", json!({"forced":false})),
            Report::LeftBeside(images) => (
                "log_store_leftovers",
                json!({"images":images,"cleanup":"operator"}),
            ),
        };
        let _ = events.emit(event, json!({ "details": details }));
    }
}

impl DurableStore for StoreBackend {
    fn read_wills(
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        match self {
            Self::Log(s) => s.read_wills(after, now, limit, budget),
            Self::Volatile { handle, .. } => handle.read_wills(after, now, limit, budget),
        }
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        match self {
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
            Self::Log(s) => s.receipt_frontier(origin),
            Self::Volatile { handle, .. } => handle.receipt_frontier(origin),
        }
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        match self {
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
            Self::Log(s) => s.ledger(),
            Self::Volatile { handle, .. } => handle.ledger(),
        }
    }
    fn limits(&self) -> Result<Limits, ReadError> {
        match self {
            Self::Log(s) => s.limits(),
            Self::Volatile { handle, .. } => handle.limits(),
        }
    }

    fn open_epoch(
        &mut self,
        command: &mqttiumd_contract::command::OpenEpoch,
    ) -> Result<mqttiumd_contract::outcome::OpeningOutcome, ReadError> {
        match self {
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
            Self::Log(s) => s.established(operation),
            Self::Volatile { handle, .. } => handle.established(operation),
        }
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> mqttiumd_store_api::Resolved {
        match self {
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
            Self::Log(s) => s.snapshot_with_budget(budget),
            Self::Volatile { handle, .. } => handle.snapshot_with_budget(budget),
        }
    }

    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        match self {
            Self::Log(s) => s.set_access_policy(policy),
            Self::Volatile { handle, .. } => handle.set_access_policy(policy),
        }
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        match self {
            Self::Log(s) => s.queued_counts(),
            Self::Volatile { handle, .. } => handle.queued_counts(),
        }
    }

    fn begin_policy_purge(&mut self) {
        match self {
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
