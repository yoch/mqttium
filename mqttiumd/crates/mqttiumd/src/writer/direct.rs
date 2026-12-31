//! The store without a thread of its own: the coordinating thread calls it.

use super::*;

/// Single-threaded synchronous store engine for `--storage-mode volatile`
/// (when test-hooks are inactive), eliminating cross-thread channels, mutex
/// handoffs, Condvar wakeups, and `Arc` cache-line bouncing on every durable
/// command while preserving the exact `VolatileStore`, `DurableStore`, and
/// atomic SQLite snapshot semantics.
pub(crate) struct DirectWriter {
    pub(super) store: StoreBackend,
    pub(super) events: Events,
    pub(super) hooks: Hooks,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) state: BusinessState,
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
        let looks = self.state.refusals.due(&self.store);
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
            Self::Direct(direct) => direct.state.refusals.due(&direct.store),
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
