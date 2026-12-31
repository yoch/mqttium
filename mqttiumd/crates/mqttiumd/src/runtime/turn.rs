//! A turn of the coordinator: its phases in their order, and how it ends.
use super::*;

/// How a pass of the coordinator's served loop ends (`Runtime::after_pass`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PassEnd {
    /// Something runnable is left: another pass at once.
    Again(Runnable),
    /// Every input left waits for a resource whose release signals the
    /// coordinator's `Wake`, the first named; the wait ends at a signal or
    /// at the instant, if any. Named only by the tests of the decision
    /// (`after_pass`): the served loop's wait ends the same way.
    #[cfg(test)]
    WaitFor(Blocked, Option<Instant>),
    /// Nothing is left: the wait ends at a signal or at the instant.
    WaitUntil(Option<Instant>),
}

impl PassEnd {
    /// The wait from `now`: `None` for another pass at once,
    /// `Duration::MAX` for a wait only a signal ends. Tests.
    #[cfg(test)]
    pub(crate) fn timeout(self, now: Instant) -> Option<Duration> {
        self.wait_until()
            .map(|until| crate::wake::wait_left(until, now))
    }

    /// The wait: `None` for another pass at once, `Some(None)` for a wait
    /// only a signal ends, `Some(Some(instant))` for a wait that ends at the
    /// instant at the latest. The served loop and the replay harness both
    /// measure the time left from it (`wake::wait_left`).
    pub(crate) fn wait_until(self) -> Option<Option<Instant>> {
        match self {
            Self::Again(_) => None,
            #[cfg(test)]
            Self::WaitFor(_, until) => Some(until),
            Self::WaitUntil(until) => Some(until),
        }
    }
}

/// Why a pass is followed by another at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Runnable {
    /// A message-expiry page or a session-expiry batch can go on, or a
    /// policy reload's step can act (`Runtime::reload_immediate_work`).
    ScanLeft,
    /// The pass made progress and left work, or a report came that woke
    /// nobody (`Runtime::tell_if_room_waits`).
    Progress,
    /// An input no attempt refused since the last productive pass.
    Untried,
}

/// What the work a waiting pass left waits for, the first found (tests).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Blocked {
    /// The core refused an input for this resource.
    Core(Resource),
    /// Inputs behind one refused, or packets deferred for a credit.
    Inputs,
    /// Replies of the store readable in the writer's lanes, for which the
    /// coordinator's lanes have no admission room: the coordinator's own
    /// steps free it.
    WriterReplies,
    /// Effects an adapter refused (a writer lane, an output queue, a limit
    /// of requests in flight).
    Submission,
    /// Retained output waiting for its connection's output queue.
    Output,
    /// Work turns waiting for room in the ordinary lane.
    OrdinaryRoom,
    /// Connections with input or work left (`pending_peers`).
    Peers,
    /// CONNECTs waiting for their Will barrier.
    WillBarrier,
    /// A message-expiry sweep the writer's control lane refused.
    WriterControlLane,
}

/// A summary of the observations counted is written this long after the
/// first pass that found one unwritten.
pub(super) const COUNTERS_INTERVAL: Duration = Duration::from_secs(1);

impl Runtime<'_> {
    /// One pass over every source, in the fixed order of the reactor, at
    /// `now`, read once by the caller for the whole pass: the served loop
    /// reuses it for its own interval checks.
    pub(super) fn turn_at(&mut self, now: Instant) -> Result<(), Failure> {
        self.pass_now = Some(now);
        let before = self.progress;
        let turned = self.turn_from(now).and_then(|()| self.counters_at(now));
        if self.alive_due.get().is_some_and(|due| now >= due) {
            self.alive_due.set(self.manager.alive(now));
        }
        self.pass_now = None;
        if self.progress != before {
            self.forget_refusals();
        }
        turned
    }

    /// The counters summary after a pass at `now`: owed from the first
    /// pass that finds a count unwritten, whichever thread made it (its
    /// announcement signalled this coordinator, `events::Tallies`); written
    /// when due; owed again only if a count was made since its drain.
    pub(super) fn counters_at(&mut self, now: Instant) -> Result<(), Failure> {
        if self.counters_due.get().is_none() && self.events.tallies_dirty() {
            self.counters_due.defer(now, now + COUNTERS_INTERVAL);
        }
        if self.counters_due.get().is_some_and(|due| now >= due) {
            self.local_tallies.add_into_shared();
            self.events.flush_tallies().map_err(event_failure)?;
            // A count made between the drain's clear and its take of that
            // counter is written by this flush, yet its announcement raised
            // `dirty`: one more summary is owed, finds nothing and writes no
            // record; nothing is owed after it. Accepted: one redundant
            // deadline per such race, never a count left unwritten.
            if self.events.tallies_dirty() {
                self.counters_due.defer(now, now + COUNTERS_INTERVAL);
            } else {
                self.counters_due.set(None);
            }
        }
        Ok(())
    }

    pub(super) fn turn_from(&mut self, now: Instant) -> Result<(), Failure> {
        // However many lanes the turn serves, each reactor thread is woken
        // once, when the turn ends.
        let _wakes = net::hold_wakes();
        if now.saturating_duration_since(self.last_message_clock_sync) >= IDLE_TICK {
            self.message_clock_needed = true;
        }
        // Before any channel, reload, outbox effect or input is read: every
        // CONNECT past its budget at `now` is decided here, whatever the
        // steps below and the drains nested in them would have read for it.
        // Its deadline is in the index, so with no entry due nothing is.
        // Tests check, by a scan of every connection on every turn, that a
        // guard saying nothing is due is right.
        let any_due = self.peer_deadlines.earliest().is_some_and(|at| at <= now);
        if any_due {
            self.expire_overdue_connects(now)?;
            // Once every CONNECT past its budget is decided: none of them
            // takes the place another gave back.
            self.promote_checks_owed()?;
        } else {
            #[cfg(test)]
            self.assert_no_connect_overdue(now);
        }
        self.writer_results()?;
        // No password check queued since the lane was last read: nothing is
        // on it that would serve a CONNECT, or fill it.
        if self.auth.lane_due() {
            self.drain_auth_results()?;
        }
        self.answer_signals()?;
        self.promote_checks_owed()?;
        if !self.owner.outbox_is_empty() {
            self.dispatch()?;
        }
        #[cfg(feature = "model-trace")]
        self.trace_head();
        #[cfg(test)]
        if let Some(hook) = self.reload.test_mid_pass {
            hook(self);
        }
        if self.reload.event.is_some() {
            self.reload_progress(now)?;
        }
        #[cfg(feature = "model-trace")]
        self.trace_step();
        self.connections_at(now)?;
        self.wills_come_due()?;
        self.discover_work_at(now);
        self.drain_pending_work();
        self.sys_topics_at(now)?;
        self.expire_messages_at(now)?;
        self.expire_sessions()?;
        self.due_deadlines_at(now)?;
        #[cfg(feature = "test-hooks")]
        self.controls()?;
        self.drain_inputs()?;
        self.dispatch()?;
        // The pass closed a connection whose check had a place in the pool:
        // nothing else would tell the coordinator, once it sleeps, that the
        // place is free.
        while self.auth.promote_needed() {
            self.promote_checks()?;
            self.drain_inputs()?;
            self.dispatch()?;
        }
        self.writer.on_timer(now);
        self.settle_peer_deadlines(now);
        #[cfg(test)]
        self.assert_closing_abandoned();
        #[cfg(test)]
        self.will_connects.check_consistent(&self.session_requests);
        self.session_deadlines.next_will = self.owner.next_will();
        if !self.session_deadlines.at_rest() {
            self.session_deadlines.settle(&self.clock, &self.wake);
            if let Some(fallback) = self.session_deadlines.fallback_changed(&self.clock) {
                self.report_timer_fallback(fallback)?;
            }
        }
        Ok(())
    }

    /// Journals that the wait entered the boot-time timer's fallback, for
    /// its cause, or left it (`TIMER_FALLBACK_RECHECK`).
    #[cold]
    fn report_timer_fallback(
        &self,
        fallback: Option<session_deadlines::Fallback>,
    ) -> Result<(), Failure> {
        let details = match fallback {
            Some(cause) => json!({"state": "entered", "cause": cause.code()}),
            None => json!({"state": "left"}),
        };
        self.events
            .emit("session_timer_fallback", json!({ "details": details }))
            .map_err(event_failure)
    }

    /// Ends a pass's work on the connections' deadlines: arms those owed
    /// by the connections the pass left pending (whatever changed a
    /// connection's state after its visit lists it there: a close begun,
    /// a credit awaited, a publication deferred, a grace entered), then
    /// revalidates the entries past. The wait that follows a pass settles
    /// the earliest entry first (`settle_wait`).
    pub(super) fn settle_peer_deadlines(&mut self, now: Instant) {
        #[cfg(test)]
        SETTLE_WALKED.with(|walked| walked.set(walked.get() + self.pending_peers.slots() as u64));
        for generation in self.pending_peers.iter() {
            if let Some(peer) = self.peers.get_mut(generation) {
                self.peer_deadlines
                    .arm(*generation, peer, self.started, self.progress_at);
            }
        }
        self.peer_deadlines
            .prune(now, &mut self.peers, self.started, self.progress_at);
    }

    /// Before a wait after a pass at `now`: the earliest connection
    /// deadline is settled, exact or less than a cell of `SETTLE_GRID`
    /// early, so that the wait ends at its instant or within its cell, not
    /// at an older one that activity has moved a cell or more
    /// (`PeerDeadlines::settle`). A wait that ends early within the cell
    /// finds nothing due and moves the entry to its instant.
    pub(super) fn settle_wait(&mut self, now: Instant) {
        self.peer_deadlines
            .settle(now, &mut self.peers, self.started, self.progress_at);
    }

    /// `settled` but for the peers listed as pending: in the single-owner
    /// mode they are visited on the next pass, at most `DEFERRED_WAIT`
    /// later.
    pub(super) fn settled_but_peers(&self) -> bool {
        self.settled_core()
    }

    /// Whether the pass that just ran left nothing that only another pass
    /// would find. The served loop then waits at once instead of making a
    /// pass that confirms idleness: whatever a producer publishes after its
    /// source was read sets the wake's `pending` flag, which `Wake::wait`
    /// consumes under its lock (model `MWake`), so the wait returns at once.
    /// What no producer announces must be absent: the core's input queues
    /// and retries, queued work, the outbox and retained output, answers of
    /// the direct store, peers with unread input or pending work (a per-peer
    /// budget leaves them in `pending_peers`), pending will connects and the
    /// stale-frame sweep. A threaded writer, unit tests
    /// (whose std-channel peers are polled every pass) and file-polled test
    /// controls keep the confirming pass. Wall-clock work is bounded by
    /// `idle_wait`, as after an idle pass.
    pub(super) fn settled(&self) -> bool {
        self.pending_peers.is_empty() && self.settled_core()
    }

    fn settled_core(&self) -> bool {
        #[cfg(feature = "test-hooks")]
        if self.hooks.directory.is_some() {
            return false;
        }
        #[cfg(test)]
        if !SETTLES_IN_TESTS.with(std::cell::Cell::get) {
            return false;
        }
        // A parked input whose release has not come is no work: the step
        // or the producer that releases it signals (`lane::Releases`).
        !self.writer.results_pending()
            && self.selectable(&self.inputs) == 0
            && self.inputs_released_aside() == 0
            && self.selectable(&self.ack_inputs) == 0
            && self.control_inputs.is_empty()
            && self.closing_inputs.is_empty()
            && self.terminal_inputs.is_empty()
            && self.lifecycle.is_empty()
            && self.message_sweep.removed.is_none()
            && !self.reload_immediate_work()
            && self.deferred_inputs.retries() == 0
            && self.deferred_packets() == 0
            && self.pending_work.is_empty()
            && self.will_connects.is_empty()
            && self.owner.outbox_is_empty()
            && self.retained_output.is_empty()
    }

    /// How the pass that just ran ends (model `MDeadlineWait`, repaired
    /// decision). Another pass at once while something is runnable: a
    /// productive pass that left work, an expiry scan that can go on (no
    /// producer announces it), or an input no attempt refused since the
    /// last productive pass (a budget of the drain left it untried, or it
    /// was queued after the drain). Otherwise a wait that a signal ends:
    /// every input left was refused for a resource whose release signals
    /// the coordinator's `Wake` (`WaitFor`, the first such remainder
    /// named), or nothing is left (`WaitUntil`); the earliest core
    /// deadline bounds both, and so does the tick or the boot-time timer's
    /// fallback (`tick_bound`). `idle`: the pass
    /// made no progress; `now` is its clock reading.
    #[cfg(test)]
    pub(super) fn after_pass(&self, idle: bool, accepts_drained: bool, now: Instant) -> PassEnd {
        if let Some(runnable) = self.pass_runnable(idle, accepts_drained) {
            return PassEnd::Again(runnable);
        }
        let until = self.wait_end(now);
        match self.remainder() {
            Some(blocked) => PassEnd::WaitFor(blocked, until),
            None => PassEnd::WaitUntil(until),
        }
    }

    /// `after_pass` for the served loop, which then waits: what is
    /// runnable is decided once, and a pass that waits first settles the
    /// earliest connection deadline (`settle_wait`). Its wait carries no
    /// remainder: only the tests of the decision name one (`after_pass`),
    /// and a wait for a resource and a wait for nothing both end at the
    /// same signal or instant.
    pub(super) fn end_pass(&mut self, idle: bool, accepts_drained: bool, now: Instant) -> PassEnd {
        if let Some(runnable) = self.pass_runnable(idle, accepts_drained) {
            return PassEnd::Again(runnable);
        }
        if self.wide_line_moves() || self.owner.publishers_are_woken() || self.tell_if_room_waits()
        {
            return PassEnd::Again(Runnable::Progress);
        }
        self.settle_wait(now);
        PassEnd::WaitUntil(self.wait_end(now))
    }

    /// Before a wait: tells the transports whether something waits for what a
    /// written message gives back. Its report ends the wait only then
    /// (`net::WriteReport::Room`). Returns whether one may have come before
    /// they were told, for another pass.
    ///
    /// It gives back two things: the bytes of its content, which a read of
    /// stored messages waits for, or a message for sessions in memory, and its
    /// place among `frames`, which an effect waits for in the box or in
    /// `retained_output`. An input that the core refused waits for one of these
    /// effects, or for something else.
    pub(super) fn tell_if_room_waits(&mut self) -> bool {
        let line = self.owner.lines_lack_room().is_some();
        let wanted = line
            || self.owner.reads_may_wait()
            || !self.owner.outbox_is_empty()
            || !self.retained_output.is_empty();
        let told = std::mem::replace(&mut self.room_wanted, wanted);
        // What a message in memory gave back before is in no report.
        told != wanted && self.ready_peers.want_room(wanted) && wanted
            || line && !self.owner.lines_know(self.ready_peers.want_live())
    }

    /// How a pass of the served loop ends (`runtime/start.rs`; the
    /// replay's coordinator makes the same decision): a signal raised
    /// during the pass would end the wait at once (`Wake::wait_until`
    /// consumes it first), so it is consumed here, whatever the pass left,
    /// and the next pass follows without the wait's decision and bound
    /// (`None`); otherwise `end_pass`.
    #[inline]
    pub(super) fn served_end(
        &mut self,
        idle: bool,
        accepts_drained: bool,
        now: Instant,
    ) -> Option<PassEnd> {
        if self.wake.take_pending() {
            #[cfg(feature = "model-trace")]
            self.trace_drain(now, None);
            return None;
        }
        let end = self.end_pass(idle, accepts_drained, now);
        #[cfg(feature = "model-trace")]
        self.trace_drain(now, Some(&end));
        Some(end)
    }

    /// The bound of the wait after a pass at `now` that leaves nothing
    /// runnable (`after_pass`), with its oracles in a test build.
    #[inline]
    fn wait_end(&self, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        self.check_peer_deadlines(now);
        #[cfg(test)]
        self.check_session_deadlines(now);
        let until = self.wait_bound(now);
        #[cfg(test)]
        self.check_scalar_deadlines(now, until);
        #[cfg(test)]
        if !self.ticked() {
            let bound = match (self.tick_obligation(), until) {
                (Some(obligation), _) => obligation,
                (None, Some(_)) => "deadline",
                (None, None) => "signal",
            };
            WAIT_BOUNDS.with(|bounds| *bounds.borrow_mut().entry(bound).or_default() += 1);
        }
        until
    }

    /// What ends a pass in another pass at once (`after_pass`), decided
    /// without the wait's bound, which only a pass that waits needs.
    #[inline]
    pub(super) fn pass_runnable(&self, idle: bool, accepts_drained: bool) -> Option<Runnable> {
        if self.message_sweep.goes_on()
            || self.session_scan_left
            || self.reload_immediate_work()
            || self.visits.are_left()
        {
            return Some(Runnable::ScanLeft);
        }
        if !idle && !(accepts_drained && self.settled()) {
            return Some(Runnable::Progress);
        }
        if self.untried_inputs() != 0 {
            return Some(Runnable::Untried);
        }
        None
    }

    /// The first kind of work a pass left, whatever the test overrides of
    /// `settled` say: `None` when nothing is left.
    #[cfg(test)]
    pub(super) fn remainder(&self) -> Option<Blocked> {
        let queued = self.queued_inputs();
        let deferred = self.deferred_packets();
        if let Some(resource) = self.last_refusal
            && queued + deferred != 0
        {
            return Some(Blocked::Core(resource));
        }
        if queued != 0 || deferred != 0 {
            return Some(Blocked::Inputs);
        }
        if self.writer.replies_queued() {
            return Some(Blocked::WriterReplies);
        }
        if !self.owner.outbox_is_empty() {
            return Some(Blocked::Submission);
        }
        if !self.retained_output.is_empty() {
            return Some(Blocked::Output);
        }
        if !self.pending_work.is_empty() {
            return Some(Blocked::OrdinaryRoom);
        }
        if !self.pending_peers.is_empty() {
            return Some(Blocked::Peers);
        }
        if !self.will_connects.is_empty() {
            return Some(Blocked::WillBarrier);
        }
        if self.message_sweep.blocked {
            return Some(Blocked::WriterControlLane);
        }
        None
    }
}
