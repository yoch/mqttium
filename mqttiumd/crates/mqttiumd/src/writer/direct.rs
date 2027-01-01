//! The store without a thread of its own: the coordinating thread calls it.

use super::*;

/// Single-threaded synchronous store engine for `--storage-mode volatile`
/// (when test-hooks are inactive), eliminating cross-thread channels, mutex
/// handoffs, Condvar wakeups, and `Arc` cache-line bouncing on every durable
/// command while preserving the exact `VolatileStore`, `DurableStore`, and
/// atomic SQLite snapshot semantics.
pub(crate) struct DirectWriter {
    pub(super) service: Service,
    /// An image is asked for, whatever the interval (`save_now`).
    pub(super) save_asked: bool,
    pub(super) responses: VecDeque<Response>,
    pub(super) control_responses: VecDeque<ControlResponse>,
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
        self.service.store.set_access_policy(access);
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
                service: Service::new(store, events, hooks, cancel),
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
                    if reply == UNDECIDED {
                        self.service.teller.undecided(
                            operation,
                            CommandKind::of(recipe),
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
        let kind = CommandKind::of(command.recipe.get());
        let adds = Adds::of(command.recipe.get());
        // A session command and a Will are told at each level.
        let told = command.recipe.get().is_will()
            || matches!(command.recipe.get(), Recipe::SessionLifecycle(_))
            || self.service.teller.events.records("store_result");
        let pushes_targets = has_targets(command.recipe.get());
        let kept = (told || pushes_targets).then(|| command.recipe.clone());
        #[cfg(feature = "test-hooks")]
        self.service
            .teller
            .pause_before_memory(command.recipe.get());
        let applied = self.service.store.apply_owned(command);
        self.service
            .record_outcome((operation, kind), || adds, &applied, false);
        if let Some(recipe) = &kept {
            let recipe = recipe.get();
            if told {
                self.service.teller.applied(recipe, &applied);
                self.service.teller.result(recipe, &applied);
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
                self.service
                    .teller
                    .undecided(operation, kind, WITHHELD, false);
            }
            return UNDECIDED;
        }
        applied.reply()
    }

    pub(crate) fn exec_request(&mut self, request: Request) {
        let reply = self.service.business(request);
        self.responses.push_back(reply);
    }

    pub(crate) fn exec_control(&mut self, request: ControlRequest) {
        let reply = self.service.control(request);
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
        let manager = &mut self.manager;
        self.service
            .periodic_image(asked, now, |stop| manager.working(Arc::clone(stop)));
    }

    /// What the store owes at `now` without a command: the periodic snapshot,
    /// and the look at the limits that refuse messages.
    pub(crate) fn on_timer(&mut self, now: Instant) {
        self.maybe_periodic_snapshot(now);
        self.service.look(now);
    }

    /// The first instant at which `on_timer` has something to do.
    pub(crate) fn timer_due(&self) -> Option<Instant> {
        self.service.due()
    }

    /// As if the store had refused a message now (tests).
    #[cfg(test)]
    pub(crate) fn refuse_a_message(&mut self) {
        let adds = Adds::Message { retained: false };
        let service = &mut self.service;
        let now = crate::mono::now();
        service
            .refusals
            .refused(adds, None, &service.store, &service.teller, now);
    }

    /// An administration command given to the store outside of the runtime.
    #[cfg(test)]
    pub(crate) fn admin_for_test(
        &mut self,
        command: AdminCommand,
    ) -> Result<AdminDone, mqttiumd_store_api::AdminRefused> {
        self.service.store.admin(command)
    }

    /// The end of the store, its last image counted in `ending`.
    pub(crate) fn finish(mut self, ending: &Progress) -> Result<(), Failure> {
        self.service.last_image(ending)
    }

    /// The messages the store holds.
    pub(crate) fn stored(&self) -> StoredMessages {
        self.service
            .store
            .held()
            .map(Into::into)
            .unwrap_or_default()
    }

    /// Whether the medium of the durable store takes no write (tests).
    #[cfg(test)]
    pub(crate) fn refuse_writes(&mut self, refused: bool) {
        self.service.store.refuse_writes(refused);
    }

    /// The whole in-memory store, for differential runtime tests.
    #[cfg(test)]
    pub(crate) fn store_debug(&self) -> String {
        match &self.service.store {
            StoreBackend::Volatile { handle, dirty, .. } => format!("{:?} dirty={dirty}", **handle),
            _ => String::from("not volatile"),
        }
    }
}
