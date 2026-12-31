//! One drain of the inputs: in which order their lanes give them, how many it
//! takes, and the steps of the core that they make.
use super::dispatch::Window;
use super::*;
use mqttiumd_core::owner::StepResult;

/// What a drain may still take. Each lane has its turn in every round, and no
/// drain steps more than `most` inputs, the rest of one lifecycle set apart.
struct Drain {
    most: usize,
    /// How many it may take in all, as counted so far.
    steps: usize,
    taken: usize,
    /// How many of these lanes this round takes: an input handed back for want
    /// of capacity waits for the next one, and the lanes behind it, which may
    /// hold the fact that releases it, have their turn. For the facts of the
    /// transports it is work per pass, not a capacity: each can leave an effect
    /// in the box of the core, which the dispatch after the step empties.
    control: usize,
    closing: usize,
    terminal: usize,
    /// The message expiry, as a control input, has one turn in a round.
    expiry: bool,
    /// The input taken last had waited for a capacity.
    from_retry: bool,
    window: Window,
    /// The mode of the writer, fixed for the run.
    direct_writer: bool,
    /// Without the record, a step only marks the cardinality, and the end of
    /// the drain clears the mark.
    records_cardinality: bool,
}

impl Drain {
    fn goes_on(&self) -> bool {
        self.taken < self.steps
    }

    /// Inputs that were not counted.
    fn grow(&mut self, more: usize) {
        self.steps = self.steps.saturating_add(more).min(self.most);
    }

    /// A new round of the lanes, over what waits in them; `beside`: the steps of
    /// the others.
    fn round(&mut self, runtime: &Runtime<'_>, beside: usize) {
        let facts = runtime.limits.pass_facts;
        self.control = runtime.control_inputs.len();
        self.closing = runtime.closing_inputs.len().min(facts);
        self.terminal = runtime.terminal_inputs.len().min(facts);
        self.expiry = runtime.message_sweep.removed.is_some();
        self.steps = self.taken;
        self.grow(
            runtime.inputs.len()
                + runtime.ack_inputs.len()
                + self.control
                + self.closing
                + self.terminal
                + runtime.deferred_inputs.retries()
                + beside,
        );
        self.window = Window::opened(&runtime.owner);
    }
}

/// What the taking of an input means for the generation that it closes.
#[derive(Default)]
pub(super) struct Closing {
    /// The input is of a sealed generation.
    sealed: bool,
    /// The generation whose record retires once it is applied.
    retires: Option<ConnectionGeneration>,
    /// The generation whose close intent it carries.
    intent_of: Option<ConnectionGeneration>,
}

/// What the sink left of a step that dispatched its own effects.
#[derive(Default)]
struct Inline {
    done: bool,
    accepted: usize,
    changed: Option<AppliedSessionChange>,
    error: Option<Failure>,
}

/// What the owner says of the step it applied, read at once: the dispatch can
/// close a connection and drain the inputs again, and each step nested there
/// replaces it.
#[derive(Default)]
struct Applied {
    /// A stale, repeated or unretained result: it returned nothing that anyone
    /// waits for.
    absorbed: bool,
    /// It may give a session work to do: `ready`, then `ready_extra`.
    unblocks: bool,
    ready: Option<SessionId>,
    ready_extra: Vec<SessionId>,
}

/// The live lifecycle across a step outside the data plane.
struct LiveLifecycle {
    before: usize,
    watched: bool,
    #[cfg(test)]
    checked: usize,
    #[cfg(test)]
    may_raise: bool,
}

impl Runtime<'_> {
    pub(super) fn drain_inputs(&mut self) -> Result<(), Failure> {
        self.owner.live_freed(self.ready_peers.live.freed());
        self.publishers_go();
        self.step_inputs()?;
        self.settle_admitted();
        Ok(())
    }

    fn step_inputs(&mut self) -> Result<(), Failure> {
        let most = self.limits.settings.max_queued_messages;
        self.queue_dropped
            .write_due(&mut self.owner, &self.events, most)?;
        // A permit free while a session waits for one (returned outside a
        // disposition, or a limit raised): the session is offered its work.
        self.offer_first_reader();
        self.look_at_wide_line();
        // Clock observations support actual work; an empty or blocked ready
        // set must not manufacture owner transitions on every reactor poll.
        // Work that appears later in the drain (a retry its own dispatch
        // grants) reads it before the round that selects it.
        let mut clock_read = false;
        // An input released from aside is taken back by the first round:
        // work of this drain like the queued ones.
        if !(self.only_ordinary_inputs()
            && self.inputs.is_empty()
            && self.ack_inputs.is_empty()
            && self.inputs_released_aside() == 0)
        {
            clock_read = true;
            self.refresh_message_clock()?;
        }
        #[cfg(test)]
        if !self.answer_permits.is_empty() {
            // Every answer queued is tried again in this drain.
            self.check_reply_permits("retry");
        }
        let mut drain = Drain {
            most: self.limits.drain_steps,
            steps: 0,
            taken: 0,
            control: 0,
            closing: 0,
            terminal: 0,
            expiry: false,
            from_retry: false,
            window: Window::opened(&self.owner),
            direct_writer: self.writer.is_direct(),
            records_cardinality: self.events.records("session_cardinality"),
        };
        // The lifecycle queue is offered once at least: a set it admits is
        // stepped whole, beyond the budget (`planned_len`).
        drain.round(
            self,
            usize::from(!self.lifecycle.is_empty())
                + usize::from(self.message_sweep.removed.is_some())
                + usize::from(self.reload_expired_ready()),
        );
        #[cfg(test)]
        let first_budget = drain.steps;
        loop {
            let progress_before = self.progress;
            if !self.inputs.aside().is_empty() {
                let free = self.owner.outbox().free_slots();
                let releases = &self.releases;
                // The inputs back from aside are this round's work too.
                drain.grow(
                    self.inputs
                        .release_aside(|park| park_released(releases, free, park)),
                );
            }
            // A set the lifecycle queue admitted is stepped whole, member
            // by member, before any dispatch (ADR 0069): the budget does
            // not cut it.
            while drain.goes_on() || self.lifecycle.planned_len() != 0 {
                if !self.step_next(&mut drain)? {
                    break;
                }
            }
            if self.timers_dirty {
                self.drop_ended_timers();
            }
            self.dispatch()?;
            self.look_for_room();
            if !drain.direct_writer || self.progress == progress_before {
                break;
            }
            self.writer_results()?;
            drain.round(self, self.lifecycle_untried());
            if !drain.goes_on() {
                break;
            }
            if !clock_read {
                clock_read = true;
                self.refresh_message_clock()?;
            }
        }
        // Once, not at each round: the connections are read between two
        // loads of turns.
        self.drain_pending_work();
        #[cfg(test)]
        DRAIN_BUDGET.with(|budget| budget.set((first_budget, drain.steps)));
        #[cfg(test)]
        self.check_lifecycle_idle();
        if self.inputs.total() == 0 {
            self.inputs.clear();
        }
        if self.terminal_inputs.is_empty() {
            self.terminal_inputs.clear();
        }
        self.schedule_maintenance();
        self.tell_will_deferred()?;
        self.emit_session_cardinality()
    }

    /// Whether every lane ahead of the ordinary ones is empty.
    #[inline]
    fn only_ordinary_inputs(&self) -> bool {
        self.deferred_inputs.retries() == 0
            && self.control_inputs.is_empty()
            && self.closing_inputs.is_empty()
            && self.terminal_inputs.is_empty()
            && self.lifecycle.is_empty()
            && self.message_sweep.removed.is_none()
            && !self.reload_expired_ready()
    }

    /// Takes one input and steps it, or disposes of it; `false` when no lane
    /// gives any.
    fn step_next(&mut self, drain: &mut Drain) -> Result<bool, Failure> {
        drain.taken += 1;
        drain.from_retry = false;
        // The input is popped once, straight into the slot the core steps in
        // place: every check below borrows it there.
        let mut slot = if self.only_ordinary_inputs() {
            self.pop_ordinary_input()
        } else {
            self.pop_selected_input(drain)?
        };
        #[cfg(test)]
        if self.test_controls.holds_back(&mut slot) {
            return Ok(true);
        }
        let Some(input) = slot.as_mut() else {
            return Ok(false);
        };
        let closing = if self.closing_generations.is_empty() {
            Closing::default()
        } else if let Some(closing) = self.closing_input_taken(input) {
            closing
        } else {
            return Ok(true);
        };
        if !drain.from_retry
            && let Some(connection) = deferral_connection(input)
            && self.deferred_inputs.holds_packets_of(connection)
            && self.waits_behind_deferred(connection, input)
        {
            let input = slot.take().expect("taken above");
            self.push_deferred_back(input);
            return Ok(true);
        }
        // One classification of the input: the data plane in line, every
        // other input out of line. Its admission first (an input of a closed
        // connection is disposed of here), then the rooms its step needs,
        // then what the loop reads of it.
        let mut facts = StepFacts::default();
        if !self.classify_input(&mut slot, closing.sealed, &mut facts)? {
            // A member of a planned set disposed of before its step (its
            // connection closed, or its takeover blocked again): it leaves the
            // queue; the last of a set ends the set, dispatched before
            // anything else steps.
            if self.lifecycle.member_disposed() {
                drain.window = self.dispatch_in_drain()?;
            }
            return Ok(true);
        }
        #[cfg(test)]
        let traced_input = (self.test_controls.selection_trace.is_some())
            .then(|| format!("{:?}", slot.as_ref().expect("classified")));
        #[cfg(feature = "model-trace")]
        if let Some(input) = slot.as_ref() {
            facts.traced_result = trace_open_result(&self.owner, input);
            facts.takeover_input = self.takeover_input(input);
        }
        let work_limit = if facts.unbounded_work {
            WorkUnits::new(u64::MAX)
        } else {
            self.limits.turn_work
        };
        let inputs_before = self.inputs.len();
        #[cfg(test)]
        let forced = slot
            .as_ref()
            .and_then(|input| self.test_controls.refusal(input));
        #[cfg(not(test))]
        let forced: Option<(Resource, WakeCondition)> = None;
        let reader = facts.reader.filter(|_| forced.is_none());
        let page_grant = reader.and_then(|session| self.page_read_admitted(session));
        let live = self.live_lifecycle(&facts, slot.as_ref());
        let mut inline = Inline::default();
        let outcome = if let Some((resource, wake)) = forced {
            StepResult::NeedCapacity {
                need: mqttiumd_contract::capacity::CapacityNeed {
                    resource,
                    amount: 1,
                    wake,
                },
                work_used: WorkUnits::new(0),
            }
        } else if self.dispatches_inline(&facts, drain) {
            self.step_and_dispatch(&mut slot, work_limit, &mut inline)?
        } else {
            self.owner
                .step_in_place(&mut slot, TurnGrant { work_limit })
        };
        #[cfg(test)]
        if let Some(input) = traced_input {
            self.trace_selection(input, format!("{outcome:?}"));
        }
        self.live_lifecycle_after(&live, &facts, matches!(outcome, StepResult::Applied { .. }));
        // Read at once: a nested step replaces the owner's hints.
        let page_refused = reader.is_some() && self.owner.last_step_page_refused();
        if let Some(session) = reader {
            self.page_read_began(session, page_grant);
        }
        let applied = match outcome {
            StepResult::Applied { .. } => {
                Some(self.step_applied(drain, &mut slot, &mut facts, &closing)?)
            }
            StepResult::NeedCapacity { need, .. } => {
                let input = slot.take().expect("input retained on NeedCapacity");
                if !self.step_needs_capacity(
                    input,
                    need,
                    work_limit,
                    page_refused,
                    &facts,
                    drain.from_retry,
                )? {
                    return Ok(true);
                }
                None
            }
            StepResult::Exhausted { .. } => return Err(core_exhausted()),
            StepResult::Fatal(fault) => return Err(self.core_fault(fault)),
        };
        if inline.done {
            let accepted = inline.accepted;
            let changes = self.after_dispatch(accepted, inline.changed, inline.error)?;
            if accepted != 0 || changes {
                self.session_cardinality_dirty = true;
                if drain.records_cardinality {
                    self.emit_session_cardinality()?;
                }
            }
            drain.window = Window::closed(&self.owner, accepted);
        } else if self.dispatches_now(&facts, applied.is_some(), drain) {
            drain.window = self.dispatch_in_drain()?;
        }
        if let Some(applied) = applied {
            self.step_settled(&facts, applied, reader)?;
            // What it queued is work of this drain.
            drain.grow(self.inputs.len().saturating_sub(inputs_before));
        }
        Ok(true)
    }

    /// Whether the step of an input submits its effects itself: nothing waits in
    /// the box before them, and nothing that the sink reads can change by it.
    #[inline]
    fn dispatches_inline(&self, facts: &StepFacts, drain: &Drain) -> bool {
        !cfg!(feature = "test-hooks")
            && !self.effects_held()
            && !facts.zero_effect_step
            && (!facts.fast_batch_step || drain.direct_writer)
            && self.owner.outbox_is_empty()
            && !self.sessions.bindings_moved()
            && !self.timers_dirty
            && facts.opening.is_none()
            && facts.lifecycle_result.is_none()
            && !facts.will_progress
            && !facts.may_change_bindings
            && self.owner.lifecycle_count() == 0
    }

    /// Whether the box goes to the writer after a step that did not dispatch.
    /// While members of a planned set remain, nothing does: the set goes whole,
    /// and at once when it ends, whatever its members: no other input steps
    /// between them and the dispatch.
    #[inline]
    fn dispatches_now(&mut self, facts: &StepFacts, applied: bool, drain: &Drain) -> bool {
        let set_ends = self.lifecycle.take_set_end();
        (!applied || self.lifecycle.planned_len() == 0)
            && (set_ends
                || !applied
                || !facts.fast_batch_step
                || self.owner.queued_qos0_ready()
                || self.single_step_hooks()
                || drain.window.is_full(&self.owner))
    }

    /// A step of the core that hands its effects to their owners itself.
    #[inline]
    fn step_and_dispatch(
        &mut self,
        slot: &mut Option<Input>,
        work_limit: WorkUnits,
        inline: &mut Inline,
    ) -> Result<StepResult, Failure> {
        inline.done = true;
        // Each consumer drains its vector after the step that filled
        // it, also when it stops on an error, and a dispatch takes
        // its vectors before anything can drain the inputs again:
        // a step nested there finds them empty. Checked in every
        // build: a nested step that met another dispatch's closes
        // or notifications would apply them out of their order.
        if !self.handed.is_empty() {
            return Err(Failure::plain("inline_dispatch_reentered"));
        }
        // The sink is dropped where it is built, at the end of
        // this block: moved into a drop, its whole value would
        // be copied at every step.
        let (outcome, wake_control) = {
            let mut sink = sink_of!(self, &[]);
            let mut replay_sink = self.retained_output.sink(&mut sink);
            let (outcome, accepted) = self.owner.step_and_dispatch_in_place(
                slot,
                TurnGrant { work_limit },
                &mut replay_sink,
            );
            inline.accepted = accepted;
            // A session change is rare: its large value is moved
            // out only when there is one.
            if sink.session_change.is_some() {
                inline.changed = sink.session_change.take();
            }
            inline.error = sink.error.take();
            (outcome, sink.wake_control)
        };
        if wake_control {
            self.writer.wake_control();
        }
        // The effects the step submitted inline took their
        // charges without passing through the box: the check
        // of the dispatch runs at their submission too. A step
        // refused submitted none, and its input is in no lane.
        #[cfg(test)]
        if matches!(outcome, mqttiumd_core::owner::StepResult::Applied { .. }) {
            self.check_reservations("inline dispatch");
        }
        Ok(outcome)
    }

    /// A read of stored work is admitted before the core may emit it: the step
    /// takes the page permit first, or the core hands the notification back
    /// before any effect (`Owner::set_page_reads_admitted`).
    fn page_read_admitted(&mut self, session: SessionId) -> Option<crate::writer::ReplyPermit> {
        let grant = if self
            .read_line
            .may_read(session, || self.owner.connection_of(session))
        {
            self.take_page_permit()
        } else {
            None
        };
        self.owner.set_page_reads_admitted(grant.is_some());
        grant
    }

    /// The read that the step emitted holds the permit taken for it.
    fn page_read_began(&mut self, session: SessionId, grant: Option<crate::writer::ReplyPermit>) {
        if let Some(grant) = grant
            && let Some(read) = self.owner.last_page_read()
        {
            self.page_permits.insert(read, grant);
            self.read_line
                .begin(session, self.owner.connection_of(session), read);
            self.owner.set_page_reads_wait(false);
        }
        #[cfg(test)]
        self.check_page_permits("page planning");
    }

    /// The live lifecycle before a step: its transitions write the kept bits of
    /// the lifecycle choice (`lifecycle_stepped`). A step of the data plane
    /// changes no lifecycle flight (checked in test builds). Watched only
    /// outside the data plane, and only while the queue or a live flight is not
    /// quiet, or for a step that may admit one without a plan: one test
    /// otherwise.
    #[inline]
    #[cfg_attr(not(test), allow(unused_variables))]
    fn live_lifecycle(&self, facts: &StepFacts, input: Option<&Input>) -> LiveLifecycle {
        let before = if facts.other {
            self.owner.lifecycle_count()
        } else {
            0
        };
        LiveLifecycle {
            before,
            watched: facts.other && (facts.may_raise_lifecycle || !self.lifecycle.quiet(before)),
            #[cfg(test)]
            checked: self.owner.lifecycle_count(),
            #[cfg(test)]
            may_raise: self.lifecycle.current_class().is_some()
                || matches!(input, Some(Input::Deadline { .. })),
        }
    }

    /// Only a planned member, or a fenced end issued again at its deadline, may
    /// raise the live lifecycle (checked in test builds, for every step).
    #[inline]
    #[cfg_attr(not(test), allow(unused_variables))]
    fn live_lifecycle_after(&mut self, live: &LiveLifecycle, facts: &StepFacts, applied: bool) {
        if live.watched {
            self.lifecycle_stepped(live.before, applied);
        }
        #[cfg(test)]
        {
            let now = self.owner.lifecycle_count();
            assert!(
                live.may_raise || now <= live.checked,
                "lifecycle_admitted_outside_the_plan: {} -> {now} by a step that is no planned member",
                live.checked,
            );
            if facts.other {
                self.check_lifecycle_held();
            } else {
                assert_eq!(now, live.checked, "lifecycle_changed_by_a_data_plane_step");
            }
        }
    }

    /// What a step that was applied changes in the runtime, before its effects
    /// go.
    #[inline]
    fn step_applied(
        &mut self,
        drain: &mut Drain,
        slot: &mut Option<Input>,
        facts: &mut StepFacts,
        closing: &Closing,
    ) -> Result<Applied, Failure> {
        if drain.from_retry {
            self.progress_at.line = crate::mono::now();
            self.line_packet_went();
        }
        if facts.other {
            self.applied_other_first(facts)?;
            // An answer, a deadline or a lifecycle step may
            // resolve a session's release: a close waiting
            // unsettled may now hold its condition.
            if self.lifecycle.has_unsettled() {
                self.lifecycle_settle_due = true;
            }
        }
        if let Some((connection, order)) = facts.packet {
            self.packet_admitted(connection, order);
        }
        if facts.stepped_release && self.owner.release_wake_owed() {
            self.release_requested();
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_owner_result(&self.owner, facts.traced_result));
        #[cfg(feature = "model-trace")]
        self.trace_owner_takeover(facts.takeover_input.take());
        let mut applied = Applied {
            absorbed: self.owner.last_step_absorbed(),
            ..Applied::default()
        };
        // An answer of the store (a lifecycle, business,
        // Will or receipt answer) may admit the lifecycle
        // member refused before it.
        if facts.reply_input
            || facts.answer_effect.is_some()
            || facts.is_receipt_collected
            || facts.lifecycle_answered
        {
            self.lifecycle.clear_latch();
        }
        // What parked inputs wait for (`lane::Releases`):
        // nothing an absorbed input returned.
        if !applied.absorbed {
            self.releases.result("applied step")?;
            if facts.is_receipt_collected || facts.is_recovery {
                self.releases.receipt("receipt collection")?;
            }
            if facts.wakes_business || facts.returns_credit {
                self.releases.resource("credit returned")?;
            }
        }
        debug_assert!(
            !self.owner.outbox().has_live_reservations(),
            "a reservation outlived the step that took it"
        );
        applied.unblocks = self.owner.last_step_may_unblock_work();
        if applied.unblocks {
            applied.ready = self.owner.last_inline_ready_target();
            if applied.ready.is_some() && !self.owner.last_inline_ready_extra().is_empty() {
                applied.ready_extra = self.owner.last_inline_ready_extra().to_vec();
            }
        } else if let Some(refused) = self.owner.take_refused_publish() {
            self.journal_publish_refused(&refused)?;
        }
        self.progress = self.progress.wrapping_add(1);
        if facts.is_receipt_collected {
            self.receipt_pressure_blocked = false;
        }
        if self.capacity_waiters != 0
            && let Some(peer) = facts.business.and_then(|key| self.peers.get_mut(&key))
            && let Some(cold) = peer.cold.as_mut()
            && cold.capacity_wait.take().is_some()
        {
            self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
            peer.gc_cold();
        }
        if facts.other {
            self.applied_other_then(facts)?;
        }
        // An absorbed input (a stale, repeated or unretained
        // result) returned nothing anyone waits for.
        if (facts.wakes_business || facts.returns_credit) && !applied.absorbed {
            // Read from the clock, not the pass's reading:
            // a process stopped since that reading would
            // charge the stop to the waiting connections.
            if self.capacity_waiters != 0 {
                self.progress_at.credit = crate::mono::now();
            }
            // What the deferred packets wait for may be there
            // now, whatever receipt pressure another input
            // left: a head waiting for a result slot is
            // released by this step, not by the collection.
            // They are tried again from the oldest, each ahead
            // of later bytes of its connection, until one still
            // cannot be served; that one stops the walk (`defer`),
            // so each such step grants one bounded walk, and
            // only a step that returned something grants one.
            // Control packets can still pass while a durable
            // routing mutation remains unresolved.
            self.retry_deferred();
        }
        // Applied in part: a page of Wills.
        if facts.other
            && let Some(page) = slot.take()
        {
            self.will_page_goes_on(page)?;
            // The rest of the page has its step in this pass:
            // its Wills reach the writer together.
            drain.grow(1);
        }
        if let Some(generation) = closing.intent_of
            && let Some(record) = self.closing_generations.get_mut(&generation)
        {
            // It has entered the lifecycle order, or found nothing left to end:
            // a successor may follow.
            record.intent_queued = false;
        }
        if let Some(generation) = closing.retires {
            self.retire_closing(generation);
        }
        if let Some((connection, packet_id, reason, target)) = facts.observed_puback
            && self.owner.last_observed_puback_ignored()
        {
            self.journal_puback_ignored(
                connection,
                packet_id,
                reason,
                Some(target),
                "no_current_matching_occurrence",
            )?;
        }
        self.session_cardinality_dirty = true;
        if facts.may_change_bindings {
            self.sessions.bindings_may_move();
        }
        // A terminal result is consumed only after the exact input was
        // applied. The timers whose deadline ended are dropped at the
        // end of the pass, or before a dispatch that nears their bound.
        if facts.may_change_timers {
            self.timers_dirty = true;
        }
        if facts.returns_credit || facts.wakes_business {
            drain.window.unblock();
        }
        Ok(applied)
    }

    /// What it changes once its effects went.
    #[inline]
    fn step_settled(
        &mut self,
        facts: &StepFacts,
        applied: Applied,
        reader: Option<SessionId>,
    ) -> Result<(), Failure> {
        if facts.other {
            self.other_input_settled(facts, applied.absorbed)?;
        }
        if applied.unblocks {
            // The session the input names, then every session
            // the step reported: a step whose input names none,
            // or another, can free a window (an expired copy
            // removed, a claim refused).
            if let Some((session, initial)) = facts.ready_work {
                self.rearm_ready_work(session, initial);
            }
            if let Some(first) = applied.ready {
                if facts.ready_work.is_none_or(|(session, _)| session != first) {
                    self.rearm_ready_work(first, false);
                }
                for target in applied.ready_extra {
                    self.rearm_ready_work(target, false);
                }
            }
        }
        if !self.read_line.is_empty() {
            if let Some(session) = reader {
                self.reader_stepped(session);
            }
            self.offer_first_reader();
        }
        Ok(())
    }

    /// The next ordinary input: an observed acknowledgement first, at most
    /// `ACK_SHARE` in a row while an ordinary input may be taken too (the
    /// cursor `ack_streak` carries across passes), then the oldest ordinary
    /// input. A lane whose head is parked gives nothing until the head's
    /// release (`lane::Ordered`). The pop is the value returned: the input
    /// moves once, from its lane to the caller's slot.
    #[inline]
    fn pop_ordinary_input(&mut self) -> Option<Input> {
        let ordinary = self.front_selectable(&self.inputs);
        if (self.ack_streak < ACK_SHARE || !ordinary) && self.front_selectable(&self.ack_inputs) {
            self.ack_streak = self.ack_streak.saturating_add(1);
            return self.ack_inputs.pop_front();
        }
        if !ordinary {
            return None;
        }
        self.ack_streak = 0;
        if let Some(Input::WorkAvailable { session }) = self.inputs.front() {
            let session = *session;
            #[cfg(test)]
            if KEEP_WORK_FLAG_AFTER_POP.with(std::cell::Cell::get) {
                return self.inputs.pop_front();
            }
            self.queued_work_sessions.remove(&session);
            #[cfg(test)]
            WORK_TURNS.with(|turns| turns.borrow_mut().push(session));
        }
        self.inputs.pop_front()
    }

    /// The next input of a pass when a lane ahead of the ordinary ones is
    /// not empty, in their order: a deferred packet a wake retries, a
    /// control input, a transport's close and a terminal input within the
    /// budgets of the pass, the lifecycle set planned now (`lifecycle_plan`),
    /// the message expiry, then the ordinary inputs.
    /// As in [`Self::pop_ordinary_input`], each lane's pop is the value
    /// returned.
    #[inline]
    fn pop_selected_input(&mut self, drain: &mut Drain) -> Result<Option<Input>, Failure> {
        // The members of a set the lifecycle choice admitted go first, one
        // after the other, until the set is stepped (record 0069).
        if !self.lifecycle.is_empty()
            && let Some(member) = self.lifecycle.take_planned()
        {
            return Ok(Some(member));
        }
        // A wake serves the oldest packet that waits, ahead of everything
        // else and without moving the others, but for the lifecycle
        // operations that it lets go. That may hand the box on, which may
        // close a client and serve this line: the wake is read again.
        if self.head_lets_others_go() && self.lifecycle_goes(drain)? {
            return Ok(self.lifecycle.take_planned());
        }
        if self.gives_way_to_live() {
            self.deferred_inputs.rest();
        }
        if self.deferred_inputs.retries() > 0
            && let Some(head) = self.pop_deferred_front()
        {
            self.others_went &= !Self::is_subscription_change(&head);
            drain.from_retry = true;
            // All of those behind it, whenever they came: if it needs no
            // command, no answer comes after it that would wake them.
            self.deferred_inputs.retry();
            self.line_packet_taken(deferral_connection(&head));
            return Ok(Some(head));
        }
        if drain.control > 0 && !self.control_inputs.is_empty() {
            // As at the head of that line.
            if matches!(self.control_inputs.front(), Some(Input::DiscoverWills))
                && self.lifecycle_goes(drain)?
            {
                return Ok(self.lifecycle.take_planned());
            }
            drain.control -= 1;
            return Ok(self.control_inputs.pop_front());
        }
        if drain.closing > 0 {
            drain.closing -= 1;
            let closing = self.pop_closing_input();
            if closing.is_some() {
                return Ok(closing);
            }
        }
        if drain.terminal > 0 {
            drain.terminal -= 1;
            if !self.terminal_inputs.is_empty() {
                return Ok(self.pop_terminal_input());
            }
        }
        // The lifecycle operations: the set `plan` admits now, if any, its
        // first member taken here, the others ahead of everything until
        // the set is stepped.
        if self.lifecycle_goes(drain)? {
            return Ok(self.lifecycle.take_planned());
        }
        if drain.expiry && self.message_sweep.removed.is_some() {
            drain.expiry = false;
            self.scalars_moved();
            return Ok(self.message_sweep.take_removed());
        }
        // The deliveries a policy reload purged, apart from the sweep's.
        if let Some(expired) = self.reload_expired_take() {
            return Ok(Some(expired));
        }
        Ok(self.pop_ordinary_input())
    }

    /// Whether lifecycle operations go now, before what lets them: they are
    /// planned. The members after the first take steps of the drain too, which
    /// grows by them: the inputs already counted keep their places.
    #[cold]
    #[inline(never)]
    fn lifecycle_goes(&mut self, drain: &mut Drain) -> Result<bool, Failure> {
        if self.lifecycle.is_empty() {
            return Ok(false);
        }
        let admitted = self.lifecycle_plan()?;
        drain.grow(admitted.saturating_sub(1));
        Ok(admitted != 0)
    }

    /// An input taken while a generation is closing, before its step
    /// (cold): `None` when it is disposed of here. Already collected TCP facts
    /// of a sealed generation precede its logical close: they are current
    /// until it retires. Its transport is already shut down, and no later
    /// bytes are admitted this way.
    #[cold]
    #[inline(never)]
    fn closing_input_taken(&mut self, input: &Input) -> Option<Closing> {
        let sealed = match self.sealed_input_taken(input) {
            Some(true) => return None,
            Some(false) => true,
            None => false,
        };
        let mut retires = None;
        let mut intent_of = None;
        if Self::closing_input(input) {
            retires = self.terminal_closing_fact(input);
            if !matches!(input, Input::ConnectionClosed { .. }) {
                intent_of = closing_generation(input);
            }
        }
        Some(Closing {
            sealed,
            retires,
            intent_of,
        })
    }
}
