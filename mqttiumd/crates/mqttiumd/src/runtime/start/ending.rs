//! The end of a run: the acceptors, the store and the journal, within one bound.
use super::*;

/// The steps of the end of a threaded run, each journalled as a
/// `shutdown_step` when it is reached (Lot 14, slice 1). A clean stop of a
/// writer that entered its loop has reached all five; any other is
/// incomplete. A writer that ended in its start-up took no command: its
/// Stop has nothing to answer for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::runtime) struct StopSteps {
    /// Compatibility marker for a shutdown step that is now vacuous.
    pub(in crate::runtime) shards_joined: bool,
    /// The coordinator asked the writer to stop.
    pub(in crate::runtime) requested: bool,
    /// The writer's request lane took `Request::Stop`, behind the work it
    /// had already accepted.
    pub(in crate::runtime) accepted: bool,
    /// The writer read Stop and answered `Response::Stopped`.
    pub(in crate::runtime) consumed: bool,
    /// The writer thread was joined.
    pub(in crate::runtime) writer_joined: bool,
}

impl StopSteps {
    pub(super) fn reach(&mut self, events: &Events, step: &'static str) {
        let flag = match step {
            "shards_joined" => &mut self.shards_joined,
            "writer_stop_requested" => &mut self.requested,
            "writer_stop_accepted" => &mut self.accepted,
            "writer_stop_consumed" => &mut self.consumed,
            _ => &mut self.writer_joined,
        };
        if !*flag {
            *flag = true;
            let _ = events.emit("shutdown_step", json!({"details": {"step": step}}));
        }
    }

    /// Whether the stop is clean, for a writer that `entered` its loop or
    /// not: an unanswered Stop leaves unknown only the outcome of what a
    /// writer that entered its loop may have accepted.
    pub(super) fn clean(self, entered: bool) -> bool {
        self.shards_joined
            && self.requested
            && self.writer_joined
            && (!entered || (self.accepted && self.consumed))
    }
}

/// The end of a run on the writer thread: the writer is stopped after the
/// work it accepted, joined, and `stopped` is journalled only for a clean
/// release.
#[cfg(test)]
pub(in crate::runtime) fn finish_threaded(
    writer: &mut Writer,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
) -> Result<(), Failure> {
    let mut stop = StopWait::for_test(events, stop_bound_for_test());
    stop.follow(&StoreHandle::Threaded(writer));
    finish_threaded_within(writer, events, cancel, result, &mut stop)
}

/// [`finish_threaded`], the writer awaited as `stop` says.
pub(in crate::runtime) fn finish_threaded_within(
    writer: &mut Writer,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    if let Err(failure) = &result {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    // A start refused because the store gave no answer for a whole bound:
    // the same store is not waited for another.
    if matches!(&result, Err(failure) if STORE_GAVE_NO_ANSWER.contains(&failure.code)) {
        stop.store_is_silent();
    }
    cancel.store(true, Ordering::Relaxed);
    stop.enter(StopPhase::Writer);
    let mut steps = StopSteps::default();
    // A phase left incomplete was reported: the writer joining after it
    // does not make the stop clean.
    let whole = stop.is_clean();
    steps.reach(events, "shards_joined");
    steps.reach(events, "writer_stop_requested");
    // Stop is queued after already accepted work. No accepted command is called rejected.
    let drain = |writer: &mut Writer, steps: &mut StopSteps| {
        while let Ok(response) = writer.receiver.try_recv() {
            if matches!(response, Response::Stopped) {
                steps.reach(events, "writer_stop_consumed");
            }
        }
        while writer.control_receiver.try_recv().is_ok() {}
    };
    while !writer.is_finished() && stop.goes_on(writer.ending.steps(), 1) {
        if !steps.accepted && writer.sender.try_send(Request::Stop).is_ok() {
            steps.reach(events, "writer_stop_accepted");
        }
        drain(writer, &mut steps);
        stop_wait_pause();
    }
    #[cfg(test)]
    if let Some(seam) = AT_WRITER_DEADLINE.with(|seam| seam.borrow_mut().take()) {
        seam(writer);
    }
    if !writer.is_finished() {
        let _ = events.emit(
            "shutdown_incomplete",
            json!({"details":{"code":"writer_deadline","accepted_outcome":"unknown"}}),
        );
        // A failure of the run, journalled above before the stop began,
        // stays its outcome: the writer left behind is reported after it,
        // never in its place.
        return result.and(Err(Failure::plain("writer_shutdown_deadline")));
    }
    let writer_result = writer.join_finished();
    // The answer to Stop may still be in the lane of the writer that ended:
    // read once it is joined, so every reply it published is seen, even
    // one published after the last read of the loop.
    drain(writer, &mut steps);
    steps.reach(events, "writer_joined");
    // Read once the writer is joined: its last word on its start-up.
    let clean = steps.clean(writer.entered_its_loop());
    let writer_result = settle_journal(events, writer_result);
    if writer_result.is_ok() && clean && whole {
        let stopped = journal_stopped(events);
        if let Err(failure) = stopped {
            // The first refusal stays the run's result.
            return result.and(Err(failure));
        }
    } else if writer_result.is_ok() && !clean {
        // The writer ended without answering the Stop it was given: what it
        // had accepted before it is not known to be done.
        let _ = events.emit(
            "shutdown_incomplete",
            json!({"details":{"code":"writer_stop_unconsumed","accepted_outcome":"unknown"}}),
        );
        return result.and(Err(Failure::plain("writer_stop_unconsumed")));
    }
    // Here `stopped` was written exactly when the stop was clean.
    result.and(writer_result)
}

/// The journal's record of a phase of the stop that is complete.
pub(super) fn step(events: &Events, step: &str) {
    let _ = events.emit("shutdown_step", json!({"details": {"step": step}}));
}

/// Gives up a phase of the stop with `left` things it waited for, which
/// hold no command of the store.
pub(super) fn incomplete(stop: &mut StopWait, events: &Events, code: &str, left: usize) {
    stop.given_up();
    let _ = events.emit(
        "shutdown_incomplete",
        json!({"details": {"code": code, "left": left}}),
    );
}

/// Ends the accept threads. One that does not end (no local connection
/// reaches its socket) holds nothing of a client or of the store: it is
/// given a look, left to the end of the process, and said.
pub(super) fn stop_acceptors(acceptors: Vec<Acceptor>, events: &Events, stop: &mut StopWait) {
    stop.enter(StopPhase::Listeners);
    let mut accepting: Vec<_> = acceptors.into_iter().map(Acceptor::stop).collect();
    let mut fewest = Fewest::new();
    loop {
        for ended in accepting.extract_if(.., |handle| handle.is_finished()) {
            let _ = ended.join();
        }
        let left = accepting.len();
        if left == 0 || !stop.goes_on(fewest.steps([left]), left) {
            let _ = events.emit(
                "shutdown_step",
                json!({"details": {"step": "listeners_stopped", "left": left}}),
            );
            return;
        }
        thread::sleep(Duration::from_millis(2));
    }
}

/// The end of a run on the direct store: the run's refusal, if any, then
/// the store's finish and the journal's last records.
pub(in crate::runtime) fn finish_direct(
    direct: DirectWriter,
    events: &Events,
    cancel: &AtomicBool,
    result: Result<(), Failure>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    if let Err(failure) = &result {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    cancel.store(true, Ordering::Relaxed);
    stop.enter(StopPhase::Writer);
    // The last image is written on this thread, which no wait can give up:
    // another one says how it advances, to the operator and to the service
    // manager, which ends a run that no longer does.
    let ending = Progress::default();
    let finished = beside(
        || {
            stop.goes_on(ending.steps(), 1);
        },
        || direct.finish(&ending),
    );
    let writer_result = settle_journal(events, finished);
    // The first refusal stays the run's result, whichever record of the
    // end then fails.
    let stopped = if writer_result.is_ok() && stop.is_clean() {
        journal_stopped(events)
    } else {
        Ok(())
    };
    result.and(writer_result).and(stopped)
}

/// The journal before `stopped`: what the writer counted while it stopped,
/// then the drops the sinks owe, are written first; a journal that lost a
/// record, whoever wrote it, is not a clean stop, and its refusal is
/// journalled.
pub(super) fn settle_journal(
    events: &Events,
    writer_result: Result<(), Failure>,
) -> Result<(), Failure> {
    let tallies = events.flush_tallies().map_err(event_failure);
    events.announce_owed_drops();
    let settled = writer_result.and(tallies).and(journal_complete(events));
    if let Err(failure) = &settled {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    settled
}

/// The clean stop's last record. A `stopped` the journal failed to write,
/// or written by a journal that lost a record, is not a clean stop: no
/// destination receives it, and they receive the refusal instead.
pub(super) fn journal_stopped(events: &Events) -> Result<(), Failure> {
    let mut details = serde_json::Map::new();
    details.insert("writer_released".into(), true.into());
    details.insert("accepted_commands_certainly_rejected".into(), false.into());
    let stopped = events.emit_stopped(details).map_err(event_failure);
    if let Err(failure) = &stopped {
        let _ = events.emit("startup_or_runtime_refused", failure.fields());
    }
    stopped
}

pub(super) fn journal_complete(events: &Events) -> Result<(), Failure> {
    if events.lost_records() {
        Err(Failure::plain("events_unavailable"))
    } else {
        Ok(())
    }
}

/// The bound of a test's stop: shorter than `STOP_BOUND`, for the tests
/// that hold a thread past it.
#[cfg(test)]
pub(super) fn stop_bound_for_test() -> Duration {
    WRITER_STOP_BUDGET
        .with(std::cell::Cell::get)
        .unwrap_or(Duration::from_secs(5))
}

/// What a test does at the writer's stop deadline (`AT_WRITER_DEADLINE`).
#[cfg(test)]
pub(in crate::runtime) type WriterDeadlineSeam = Box<dyn FnOnce(&Writer)>;

/// Retires the boot-time timer and waits, as `stop` says, for the closing
/// transports to finish and for the timer's task to release it. The task
/// ends at its loop's next turn: in the single-owner mode, a drive of this
/// wait, before the thread that owns the loop returns to the caller. A
/// transport left unfinished fails the stop, and so does a timer still
/// held: the caller's thread may keep the descriptor after the run.
pub(in crate::runtime) fn release_at_stop(
    runtime: &mut Runtime<'_>,
    stop: &mut StopWait,
) -> Result<(), Failure> {
    runtime.session_deadlines.retire_boot_timer();
    stop.enter(StopPhase::Transports);
    let mut fewest = Fewest::new();
    loop {
        let left = runtime.retiring.iter().filter(|p| !p.is_finished()).count()
            + usize::from(!runtime.session_deadlines.boot_timer_released());
        if left == 0 || !stop.goes_on(fewest.steps([left]), left) {
            break;
        }
        // The single-owner mode drives the closing transports meanwhile.
        crate::net::pause(Duration::from_millis(2));
    }
    let mut held = 0;
    for mut p in std::mem::take(&mut runtime.retiring) {
        held += usize::from(!p.join_finished());
    }
    if held != 0 {
        incomplete(stop, &runtime.events, "socket_deadline", held);
        return Err(Failure::plain("socket_shutdown_deadline"));
    }
    if !runtime.session_deadlines.boot_timer_released() {
        incomplete(stop, &runtime.events, "boot_timer_deadline", 1);
        return Err(Failure::plain("boot_timer_shutdown_deadline"));
    }
    Ok(())
}

/// Keep the first failure in shutdown order, starting with the run itself.
pub(in crate::runtime) fn run_outcome(
    result: Result<(), Failure>,
    session_result: Result<(), Failure>,
    socket_result: Result<(), Failure>,
    flushed: Result<(), Failure>,
) -> Result<(), Failure> {
    result.and(session_result).and(socket_result).and(flushed)
}

#[cfg(test)]
thread_local! {
    /// What a test runs in place of one 2 ms sleep of a stop wait of its
    /// thread (`stop_wait_pause`): a replay steps its actors there.
    pub(crate) static STOP_WAIT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// One poll interval of a stop wait: the coordinator waiting for the writer
/// to finish sleeps 2 ms between two checks.
#[cfg(not(test))]
#[inline(always)]
pub(crate) fn stop_wait_pause() {
    thread::sleep(Duration::from_millis(2));
}

/// One poll interval of a stop wait, or what a test runs in its place.
#[cfg(test)]
pub(crate) fn stop_wait_pause() {
    let seam = STOP_WAIT.with(|seam| seam.borrow_mut().take());
    match seam {
        Some(mut seam) => {
            seam();
            STOP_WAIT.with(|slot| {
                let mut slot = slot.borrow_mut();
                if slot.is_none() {
                    *slot = Some(seam);
                }
            });
        }
        None => thread::sleep(Duration::from_millis(2)),
    }
}
