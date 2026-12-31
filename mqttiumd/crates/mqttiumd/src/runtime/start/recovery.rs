//! What a store holds is brought back before the first connection.
use super::*;

/// Everything that the store holds and that the broker needs before it serves:
/// the state of the sessions, what waits for each, the receipts of the runs
/// before this one, the access policy over all of it, and the clocks.
pub(super) fn bring_back(
    runtime: &mut Runtime<'_>,
    events: &Events,
    cancel: &AtomicBool,
    manager: &ServiceManager,
    collect_closed: bool,
) -> Result<(), Failure> {
    // Each answer of the start is a step the service manager is told.
    let bound = runtime.limits.settings.bounds.startup;
    let advanced = || manager.extend(bound);
    let mut recovery = Recovery::default();
    loop {
        check_startup_cancel(cancel)?;
        let at_once = runtime.writer.exec_recovery(recovery.cursor)?;
        let codes = ("recovery_protocol", "recovery_deadline");
        let response = answer_of_the_store(runtime, at_once, cancel, codes)?;
        advanced();
        if recovery.apply(runtime, response, cancel)? {
            break;
        }
    }
    recovery.finish(runtime)?;
    // The per-session queue bound starts from what the store holds, and
    // the live messages of each session wait for the last row it is owed
    // at QoS 0.
    let at_once = runtime.writer.exec_queued_counts()?;
    let codes = ("queued_counts_protocol", "queued_counts_deadline");
    let response = answer_of_the_store(runtime, at_once, cancel, codes)?;
    let Response::QueuedCounts(counts) = response else {
        return Err(Failure::plain("queued_counts_protocol"));
    };
    let counts = counts.map_err(|e| Failure::read(e, ReadPhase::Recovery))?;
    advanced();
    if runtime.owner.queue_bounded() {
        runtime
            .owner
            .seed_queued_counts(counts.iter().map(|c| (c.target, c.messages)))
            .map_err(|_| Failure::plain("queued_counts_unknown_session"))?;
    }
    for count in counts.iter().filter(|count| count.qos0) {
        runtime.owner.hold_qos0(count.target, true);
    }
    if collect_closed {
        collect_what_is_closed(runtime, events, cancel, &advanced)?;
    }
    // Empty-prefix registration is itself an exact owner transition. No
    // listener or business command exists until its durable reply is applied.
    check_startup_cancel(cancel)?;
    runtime.queue(Input::MaintainReceipts)?;
    let deadline = Instant::now() + runtime.limits.settings.bounds.startup;
    while !runtime.owner.collection_ready() {
        if Instant::now() >= deadline {
            return Err(Failure::plain("receipt_registration_deadline"));
        }
        registration_pass(runtime, cancel)?;
        thread::sleep(Duration::from_millis(1));
    }
    advanced();
    reconcile_at_startup(runtime, cancel, manager)?;
    announce_clocks(runtime, events, runtime.limits, collect_closed)
}

/// The answer of the store to a request of the start: `at_once` when this thread
/// owns the store, awaited from its thread otherwise.
fn answer_of_the_store(
    runtime: &Runtime<'_>,
    at_once: Option<Response>,
    cancel: &AtomicBool,
    (protocol, late): (&'static str, &'static str),
) -> Result<Response, Failure> {
    if let Some(reply) = at_once {
        return Ok(reply);
    }
    let StoreHandle::Threaded(w) = &runtime.writer else {
        return Err(Failure::plain(protocol));
    };
    let deadline = Instant::now() + runtime.limits.settings.bounds.startup;
    startup_reply(&w.receiver, cancel, deadline, late)
}

/// Collects the receipts of the runs before this one, until none is left.
fn collect_what_is_closed(
    runtime: &mut Runtime<'_>,
    events: &Events,
    cancel: &AtomicBool,
    advanced: &impl Fn(),
) -> Result<(), Failure> {
    let mut collector = ClosedCollector::new(
        runtime.epoch,
        runtime.limits.settings.bounds.startup,
        Instant::now(),
    )?;
    loop {
        check_startup_cancel(cancel)?;
        let (collection, deadline) = collector.ask(Instant::now())?;
        let reply = match runtime.writer.exec_closed_collection(collection)? {
            Some(reply) => reply,
            None => {
                let StoreHandle::Threaded(w) = &runtime.writer else {
                    return Err(Failure::plain("startup_collection_protocol"));
                };
                startup_reply(
                    &w.control_receiver,
                    cancel,
                    deadline,
                    "startup_collection_deadline",
                )?
            }
        };
        match collector.answered(events, reply, Instant::now())? {
            CollectionStep::Complete => break,
            CollectionStep::More => advanced(),
            CollectionStep::Undecided => thread::sleep(ClosedCollector::PAUSE),
        }
    }
    Ok(())
}

/// The start-up pass of the access policy over the recovered store, after
/// recovery and receipt registration and before any delivery or listener
/// starts (`Runtime::reload_startup_begin`): bounded by the start-up
/// timeout (`mqttiumd_startup_timeout`), it fails closed.
pub(super) fn reconcile_at_startup(
    runtime: &mut Runtime<'_>,
    cancel: &AtomicBool,
    manager: &ServiceManager,
) -> Result<(), Failure> {
    runtime.reload_startup_begin()?;
    let bound = runtime.limits.settings.bounds.startup;
    let mut deadline = Instant::now() + bound;
    let mut reached = runtime.reload_reached();
    while runtime.reload.event.is_some() {
        // The queues it reads and the sessions it ends are as many as the
        // store holds: it is given up for lack of progress.
        let now = runtime.reload_reached();
        if now != reached {
            reached = now;
            deadline = Instant::now() + bound;
            manager.extend(bound);
        }
        if Instant::now() >= deadline {
            return Err(Failure::plain("startup_reconcile_deadline"));
        }
        registration_pass(runtime, cancel)?;
        runtime.reload_progress(Instant::now())?;
        if runtime.reload.event.is_some() {
            thread::sleep(Duration::from_millis(1));
        }
    }
    Ok(())
}

pub(super) trait StartupRecv<T> {
    fn try_recv_startup(&self) -> Result<T, TryRecvError>;
    fn recv_timeout_startup(
        &self,
        timeout: Duration,
    ) -> Result<T, std::sync::mpsc::RecvTimeoutError>;
}

pub(super) fn startup_reply<T>(
    receiver: &impl StartupRecv<T>,
    cancel: &AtomicBool,
    deadline: Instant,
    code: &'static str,
) -> Result<T, Failure> {
    loop {
        // An already produced typed failure is read before observing the stop
        // flag. Cancelling an outstanding request never calls it rejected.
        match receiver.try_recv_startup() {
            Ok(reply) => return Ok(reply),
            Err(TryRecvError::Disconnected) => return Err(Failure::plain("writer_disconnected")),
            Err(TryRecvError::Empty) => {}
        }
        check_startup_cancel(cancel)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Failure::plain(code));
        }
        match receiver.recv_timeout_startup(remaining.min(Duration::from_millis(10))) {
            Ok(reply) => return Ok(reply),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Failure::plain("writer_disconnected"));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

/// Waits for the writer to open its store, however long that takes while it
/// advances, which `manager` is told: refused with `startup_deadline` once it completed no step for
/// `bound`. A stop asked for meanwhile does not hide what the opening finds:
/// its answer is still awaited, but its steps no longer extend the wait.
pub(in crate::runtime) fn opened_store<T>(
    receiver: &std::sync::mpsc::Receiver<T>,
    opening: &mqttiumd_store_api::progress::Progress,
    cancel: &AtomicBool,
    bound: Duration,
    manager: &ServiceManager,
) -> Result<T, Failure> {
    const LOOK: Duration = Duration::from_millis(100);
    let mut steps = opening.steps();
    let mut deadline = Instant::now() + bound;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match receiver.recv_timeout(left.min(LOOK)) {
            Ok(opened) => return Ok(opened),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Failure::plain("startup_deadline"));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
        let now = Instant::now();
        let reached = opening.steps();
        if reached != steps && !cancel.load(Ordering::Relaxed) {
            steps = reached;
            deadline = now + bound;
            manager.extend(bound);
        }
        if now >= deadline {
            check_startup_cancel(cancel)?;
            return Err(Failure::plain("startup_deadline"));
        }
    }
}

/// What start-up has read of the recovery so far: where the next page
/// starts, the facts counted, and whether the run's own epoch was among
/// them.
#[derive(Default)]
pub(in crate::runtime) struct Recovery {
    pub(in crate::runtime) cursor: Option<mqttiumd_store_api::RecoveryCursor>,
    pub(super) rows: usize,
    pub(super) saw_epoch: bool,
}

impl Recovery {
    /// Applies the writer's answer to one recovery request: the page is
    /// refused unless it is within the bound and its epoch is the run's,
    /// then the owner takes it whole. Whether it was the last page.
    pub(in crate::runtime) fn apply(
        &mut self,
        runtime: &mut Runtime<'_>,
        response: Response,
        cancel: &AtomicBool,
    ) -> Result<bool, Failure> {
        let Response::Recovery(page) = response else {
            return Err(Failure::plain("recovery_protocol"));
        };
        let page = page.map_err(|refused| match refused {
            mqttiumd_store_api::RecoveryRefused::Read(e) => Failure::read(e, ReadPhase::Recovery),
            _ => Failure::plain(refused.code()),
        })?;
        check_startup_cancel(cancel)?;
        self.rows = self
            .rows
            .checked_add(page.facts.as_slice().len())
            .filter(|rows| *rows <= mqttiumd_store_api::InventoryRows::FORMAT.facts())
            .ok_or_else(|| Failure::read(ReadError::LimitExceeded, ReadPhase::Recovery))?;
        for fact in page.facts.as_slice() {
            if let RecoveredFact::Epoch {
                incarnation: found,
                epoch: found_epoch,
            } = fact
            {
                if *found != runtime.incarnation || *found_epoch != runtime.epoch {
                    return Err(Failure::plain("recovered_epoch_mismatch"));
                }
                self.saw_epoch = true;
            }
        }
        let last = page.next.is_none();
        self.cursor = page.next;
        runtime.queue(Input::Recovery {
            facts: page.facts,
            last,
        })?;
        runtime.drain_inputs()?;
        if runtime.inputs.total() != 0 {
            return Err(Failure::plain("recovery_incomplete"));
        }
        Ok(last)
    }

    /// After the last page: the run's epoch was read and the owner left
    /// recovery.
    pub(in crate::runtime) fn finish(&self, runtime: &Runtime<'_>) -> Result<(), Failure> {
        if !self.saw_epoch || runtime.owner.is_recovering() {
            return Err(Failure::plain("recovery_incomplete"));
        }
        Ok(())
    }
}

/// The start-up collection of the receipts of every epoch before the run's,
/// asked again as long as the store holds more. Its number of passes is not
/// bounded here: each removes some of the receipts and origins the store
/// holds, or is the last one. One whose outcome is unknown removed nothing
/// that is known, and does not move the deadline.
pub(in crate::runtime) struct ClosedCollector {
    pub(super) collection: ClosedReceiptCollection,
    pub(super) bound: Duration,
    pub(super) deadline: Instant,
}

/// What an answer to the start-up collection leaves to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum CollectionStep {
    Complete,
    /// Ask again: some were removed, more are left.
    More,
    /// Ask again after a pause: the outcome is unknown.
    Undecided,
}

impl ClosedCollector {
    /// The pause before a pass whose outcome is unknown is asked again.
    pub(in crate::runtime) const PAUSE: Duration = Duration::from_millis(2);

    pub(in crate::runtime) fn new(
        epoch: mqttiumd_contract::ids::RunEpoch,
        bound: Duration,
        now: Instant,
    ) -> Result<Self, Failure> {
        Ok(Self {
            collection: ClosedReceiptCollection {
                through: mqttiumd_contract::ids::RunEpoch::new(
                    epoch
                        .get()
                        .checked_sub(1)
                        .ok_or_else(|| Failure::plain("epoch_underflow"))?,
                ),
                limit: mqttiumd_contract::receipts::MAX_COLLECTION_ROWS,
            },
            bound,
            deadline: now + bound,
        })
    }

    /// The next pass to ask for, and when its answer is given up.
    pub(in crate::runtime) fn ask(
        &self,
        now: Instant,
    ) -> Result<(ClosedReceiptCollection, Instant), Failure> {
        if now >= self.deadline {
            return Err(Failure::plain("startup_collection_deadline"));
        }
        Ok((self.collection, self.deadline))
    }

    /// The writer's answer to the pass asked for, journalled.
    pub(in crate::runtime) fn answered(
        &mut self,
        events: &Events,
        reply: ControlResponse,
        now: Instant,
    ) -> Result<CollectionStep, Failure> {
        let step = closed_collection_reply(events, self.collection, reply)?;
        if step == CollectionStep::More {
            self.deadline = now + self.bound;
        }
        Ok(step)
    }
}

/// The writer's answer to one step of the start-up collection of closed
/// receipts, journalled. One that removed nothing and leaves more would be
/// asked again for ever: it is refused.
pub(super) fn closed_collection_reply(
    events: &Events,
    collection: ClosedReceiptCollection,
    reply: ControlResponse,
) -> Result<CollectionStep, Failure> {
    let ControlResponse::Closed {
        collection: found,
        result,
    } = reply
    else {
        return Err(Failure::plain("startup_collection_protocol"));
    };
    if found != collection {
        return Err(Failure::plain("startup_collection_protocol"));
    }
    match result? {
        ClosedReceiptReply::Applied {
            through,
            removed,
            removed_origins,
            retained,
            more,
        } => {
            events
                .emit(
                    "closed_receipts_collected",
                    json!({
                        "details": {
                            "through": through.get().to_string(),
                            "removed": removed,
                            "removed_origins": removed_origins,
                            "retained": retained.to_string(),
                            "more": more,
                        },
                    }),
                )
                .map_err(event_failure)?;
            if !more {
                Ok(CollectionStep::Complete)
            } else if removed > 0 || removed_origins > 0 {
                Ok(CollectionStep::More)
            } else {
                Err(Failure::plain("startup_collection_stalled"))
            }
        }
        ClosedReceiptReply::PendingOrUnknown => Ok(CollectionStep::Undecided),
        ClosedReceiptReply::Refused(_) => Err(Failure::plain("startup_collection_refused")),
    }
}

/// The clocks of the run and the receipt policy, journalled once the
/// coordinator's receipts are registered and before it listens.
pub(in crate::runtime) fn announce_clocks(
    runtime: &mut Runtime<'_>,
    events: &Events,
    limits: Limits,
    collect_closed: bool,
) -> Result<(), Failure> {
    runtime.emit_session_clock_anchor()?;
    let now = runtime.message_now()?;
    events
        .emit(
            "message_expiry_clock",
            json!({
                "details": {
                    "logical": now.logical.to_string(),
                    "policy": "broker-time",
                    "time_unit": "nanoseconds",
                    "scan_ms": 100,
                    "batch": super::message_sweep::PAGE_SIZE,
                    "started_proof": "positive-socket-write-then-durable-marker",
                    "terminal_input_slots": limits.terminal_inputs,
                    "socket_write_receipt_slots": net::WRITTEN_SLOTS,
                },
            }),
        )
        .map_err(event_failure)?;
    events.emit("receipt_policy",json!({
        "details": {
            "receipt_window": mqttiumd_contract::receipts::RECEIPT_WINDOW,
            "receipt_data_window": mqttiumd_contract::receipts::RECEIPT_DATA_WINDOW,
            "receipt_control_reserve": mqttiumd_contract::receipts::RECEIPT_CONTROL_RESERVE,
            "receipt_collection_rows": mqttiumd_contract::receipts::MAX_COLLECTION_ROWS,
            "receipt_collection_bytes": mqttiumd_store_api::ReadBudget::COLLECTION.max_bytes,
            "receipt_collection_field_bytes": mqttiumd_store_api::ReadBudget::COLLECTION.max_field_bytes,
            "receipt_collection_trigger": mqttiumd_contract::receipts::RECEIPT_COLLECTION_TRIGGER,
            "max_receipt_origins": mqttiumd_contract::receipts::MAX_RECEIPT_ORIGINS,
            "startup_origins_trigger": 32,
            "startup_receipts_trigger": 4096,
            "startup_closed_collection": collect_closed,
            "control_request_slots": crate::writer::CONTROL_QUEUE,
            "control_reply_slots": crate::writer::CONTROL_QUEUE,
            "control_input_slots": crate::writer::CONTROL_QUEUE,
        },
    })).map_err(event_failure)?;
    Ok(())
}

/// One pass of the coordinator while it waits for its own receipt
/// registration: no listener and no business command exist yet.
pub(in crate::runtime) fn registration_pass(
    runtime: &mut Runtime<'_>,
    cancel: &AtomicBool,
) -> Result<(), Failure> {
    runtime.writer_results()?;
    check_startup_cancel(cancel)?;
    runtime.due_deadlines()?;
    runtime.drain_inputs()?;
    runtime.dispatch()
}

/// The refusals of a start whose store completed no step for its bound.
pub(super) const STORE_GAVE_NO_ANSWER: [&str; 6] = [
    "startup_deadline",
    "recovery_deadline",
    "queued_counts_deadline",
    "startup_collection_deadline",
    "receipt_registration_deadline",
    "startup_reconcile_deadline",
];
