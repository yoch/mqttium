//! The effects of the core go to their owners: when a drain sends them, the sink
//! that takes them, and what it leaves to the runtime.
use super::*;

/// What a sink cannot do itself, for `after_dispatch`. Empty between two
/// dispatches; the vectors are kept for their room.
#[derive(Default)]
pub(super) struct Handed {
    pub(super) close: Vec<(ConnectionGeneration, &'static str)>,
    /// The connections of `close` whose output lane has ended: a
    /// failure of their transport (record 0076), closed after what the
    /// transport decoded (`Runtime::close_at_transport_end`).
    pub(super) output_ended: Vec<ConnectionGeneration>,
    pub(super) mark_pending: Vec<ConnectionGeneration>,
    pub(super) work_targets: Vec<SessionId>,
    /// The operations of the lifecycle, read by a sink from the box.
    pub(super) lifecycle_ops: Vec<OperationId>,
}

impl Handed {
    pub(super) fn is_empty(&self) -> bool {
        self.close.is_empty() && self.mark_pending.is_empty() && self.work_targets.is_empty()
    }
}

/// What the box of the core holds since a drain last dispatched it. The effects
/// of small steps go together.
pub(super) struct Window {
    len: usize,
    /// The dispatch passed nothing: the next one waits for what a step gives
    /// back.
    blocked: bool,
}

impl Window {
    /// The box as it is, before any dispatch.
    pub(super) fn opened(owner: &Owner) -> Self {
        Self {
            len: owner.outbox().len(),
            blocked: false,
        }
    }

    /// The box after a dispatch that passed `accepted` effects.
    pub(super) fn closed(owner: &Owner, accepted: usize) -> Self {
        let len = owner.outbox().len();
        Self {
            len,
            blocked: accepted == 0 && len > 0,
        }
    }

    /// A step gave something back.
    pub(super) fn unblock(&mut self) {
        self.blocked = false;
    }

    /// The effects of small steps wait no longer.
    pub(super) fn is_full(&self, owner: &Owner) -> bool {
        let outbox = owner.outbox();
        outbox.free_slots() < 16 || (!self.blocked && outbox.len().saturating_sub(self.len) >= 32)
    }
}

/// The sink of a dispatch, over the parts of the runtime that it lends. A macro:
/// the core and the output it retains stay free beside it.
macro_rules! sink_of {
    ($runtime:ident, $lifecycle_ops:expr) => {{
        let ordinary_reserved = $runtime.ordinary_reserved();
        Sink {
            writer: &mut $runtime.writer,
            limits: &$runtime.limits,
            peers: &mut $runtime.peers,
            incumbents: &$runtime.incumbents,
            events: $runtime.events.counted(&$runtime.local_tallies),
            inflight: &mut $runtime.inflight,
            lifecycle_inflight: &mut $runtime.lifecycle_inflight,
            reply_pools: &$runtime.reply_pools,
            lifecycle_ops: $lifecycle_ops,
            outbox_lifecycle_resolves: &mut $runtime.outbox_lifecycle_resolves,
            will_reads: &mut $runtime.will_reads,
            work_reads: &mut $runtime.stored_reads.in_flight,
            writer_pending: &mut $runtime.writer_pending,
            #[cfg(feature = "model-trace")]
            sessions: &$runtime.sessions,
            bindings: $runtime.sessions.bindings(),
            #[cfg(feature = "test-hooks")]
            hooks: &$runtime.hooks,
            #[cfg(feature = "test-hooks")]
            emission_barriers: &mut $runtime.held_for_hooks.emission_barriers,
            #[cfg(feature = "test-hooks")]
            releasing_qos0: false,
            timers: &mut $runtime.timers,
            inputs: &mut $runtime.inputs,
            queued_work_sessions: &mut $runtime.queued_work_sessions,
            pending_work: &mut $runtime.pending_work,
            terminal_inputs: &mut $runtime.terminal_inputs,
            terminal_effects: &mut $runtime.terminal_effects,
            will_page_waits: $runtime.deferred_inputs.holds_will_page(),
            ordinary_reserved,
            frames: &mut $runtime.frames,
            live: &$runtime.ready_peers.live,
            close: &mut $runtime.handed.close,
            output_ended: &mut $runtime.handed.output_ended,
            mark_pending_peers: &mut $runtime.handed.mark_pending,
            clock: &$runtime.clock,
            pending_work_targets: &mut $runtime.handed.work_targets,
            wake_control: false,
            session_change: None,
            error: None,
            #[cfg(debug_assertions)]
            budget: $runtime.pass_now.map(|now| {
                (
                    now,
                    $runtime.started,
                    $runtime.limits.settings.bounds.connect,
                )
            }),
        }
    }};
}
pub(super) use sink_of;

impl Runtime<'_> {
    /// Whether a test keeps every effect in the box (`hold_effects`).
    #[inline(always)]
    pub(super) fn effects_held(&self) -> bool {
        #[cfg(test)]
        {
            self.test_controls.hold_effects
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    pub(super) fn dispatch(&mut self) -> Result<(), Failure> {
        let _ = self.dispatch_returning_accepted()?;
        Ok(())
    }

    /// `dispatch`, for a drain that counts what the box holds from here on.
    pub(super) fn dispatch_in_drain(&mut self) -> Result<Window, Failure> {
        let accepted = self.dispatch_returning_accepted()?;
        Ok(Window::closed(&self.owner, accepted))
    }

    /// A run that drives one-shot controls or barriers addresses one command
    /// at a time, as the writer forms no group then (record 0069): it
    /// dispatches after every step. A `test-hooks` build without such hooks
    /// batches like the product; the product never single-steps.
    pub(super) fn single_step_hooks(&self) -> bool {
        #[cfg(feature = "test-hooks")]
        {
            self.hooks.directory.is_some() || !self.hooks.pause.is_empty()
        }
        #[cfg(not(feature = "test-hooks"))]
        {
            false
        }
    }

    pub(super) fn dispatch_returning_accepted(&mut self) -> Result<usize, Failure> {
        #[cfg(test)]
        self.check_reservations("dispatch");
        #[cfg(test)]
        if self.test_controls.hold_effects {
            return Ok(0);
        }
        #[cfg(test)]
        if !self.owner.outbox_is_empty()
            && let Some(trace) = self.test_controls.selection_trace.as_mut()
        {
            trace.push(format!("dispatch {} effects", self.owner.outbox().len()));
        }
        #[cfg(not(feature = "test-hooks"))]
        if self.owner.outbox_is_empty() && self.retained_output.is_empty() {
            return Ok(0);
        }
        if self.timers.crowded(self.limits.timers, self.timers_dirty) {
            self.drop_ended_timers();
        }
        if self.sessions.bindings_moved() {
            self.sessions.refresh_bindings(&mut self.owner);
        }
        self.handed.lifecycle_ops.clear();
        self.handed.lifecycle_ops.extend(self.owner.lifecycle_ops());
        for pending in self.owner.outbox().pending() {
            if let Effect::ResolveAndFence { operation } = pending.effect()
                && (self.handed.lifecycle_ops.contains(operation)
                    || self.owner.is_finished_operation(*operation))
            {
                self.outbox_lifecycle_resolves.insert(pending.id());
            }
        }
        let mut sink = sink_of!(self, &self.handed.lifecycle_ops);
        #[cfg(feature = "test-hooks")]
        sink.release_qos0();
        let retried = self.retained_output.retry(&mut sink);
        let report = self
            .owner
            .dispatch(&mut self.retained_output.sink(&mut sink));
        let changed = sink.session_change.take();
        let error = sink.error.take();
        let wake_control = sink.wake_control;
        drop(sink);
        if wake_control {
            self.writer.wake_control();
        }
        self.after_dispatch(report.accepted + retried, changed, error)?;
        self.session_cardinality_dirty = true;
        self.emit_session_cardinality()?;
        #[cfg(test)]
        self.check_page_permits("dispatch");
        Ok(report.accepted + retried)
    }

    /// What every dispatch leaves to the runtime, in its one order: `accepted`
    /// effects, a change of session, an `error`, and what the sink's vectors
    /// hold. Whether it closed a connection or changed a session.
    #[inline]
    pub(super) fn after_dispatch(
        &mut self,
        accepted: usize,
        changed: Option<AppliedSessionChange>,
        error: Option<Failure>,
    ) -> Result<bool, Failure> {
        // The closes are taken out of the sink's vectors first: a close may
        // drain the inputs again, and a dispatch nested there starts from
        // empty vectors and handles its own. The ended outputs go with them.
        let close = std::mem::take(&mut self.handed.close);
        let ended = std::mem::take(&mut self.handed.output_ended);
        // Published before anything below can drain the inputs again: an
        // input refused there sees it.
        if accepted != 0 {
            self.releases.effect("dispatch")?;
            // A lifecycle member refused for room in the box may go now.
            self.lifecycle.clear_latch();
        }
        // The session change that this dispatch took out of the box is applied
        // before a close can drain the inputs again: a later operation's
        // change applied there would make it stale, and the CONNACK it
        // precedes (still in the box, which the sink stops at a change) would
        // be sent before its session is installed.
        let changes = changed.is_some();
        if error.is_none()
            && let Some(changed) = changed
        {
            self.session_changed(changed)?;
            self.timers_dirty = true;
        }
        if !self.handed.mark_pending.is_empty() {
            self.sink_marked_pending();
        }
        if !self.handed.work_targets.is_empty() {
            self.notify_work_targets()?;
        }
        if accepted != 0 {
            self.progress = self.progress.wrapping_add(1);
            if std::mem::take(&mut self.effects_awaited) {
                // The packets that found the box full are tried again, the
                // oldest first.
                self.retry_deferred();
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        let closes = !close.is_empty();
        if closes {
            self.dispatched_closes(close, ended)?;
        }
        Ok(changes || closes)
    }

    #[cold]
    #[inline(never)]
    fn notify_work_targets(&mut self) -> Result<(), Failure> {
        let mut targets = std::mem::take(&mut self.handed.work_targets);
        let res = targets
            .drain(..)
            .try_for_each(|target| self.notify_work(target));
        if self.handed.work_targets.is_empty() {
            self.handed.work_targets = targets;
        }
        res
    }

    /// The closes that a dispatch orders, each decided by what its transport
    /// tells, then the timers that they end. `ended`: the connections whose
    /// output had ended when the sink ordered their close.
    #[cold]
    #[inline(never)]
    pub(super) fn dispatched_closes(
        &mut self,
        mut close: Vec<(ConnectionGeneration, &'static str)>,
        mut ended: Vec<ConnectionGeneration>,
    ) -> Result<(), Failure> {
        let res = close.drain(..).try_for_each(|(generation, code)| {
            let decided = if code == "outgoing_queue_full" && ended.contains(&generation) {
                // Not when its input is read to the end: what it sent may wait
                // for the frame that its output refused.
                let why = (self.peers.get(&generation))
                    .and_then(|peer| peer.io.terminal_reason())
                    .unwrap_or(code);
                self.close_at_transport_end(generation, why)
            } else if code == "session_taken_over" {
                self.takeover_close(generation)
            } else if broker_own_close(code) {
                self.close_decided(generation, code)
            } else {
                self.close(generation, code)
            };
            // Nothing behind a frame that was refused leaves before its
            // connection closes (`Sink::offer`); a take-over refuses none, and
            // may look at the old connection first.
            debug_assert!(
                decided.is_err()
                    || code == "session_taken_over"
                    || (self.peers.get(&generation)).is_none_or(|p| p.closing().is_some()),
                "connection {} was to close for {code}",
                generation.get()
            );
            decided
        });
        if self.handed.close.is_empty() {
            self.handed.close = close;
        }
        if self.handed.output_ended.is_empty() {
            ended.clear();
            self.handed.output_ended = ended;
        }
        res?;
        if !self.timers.is_empty() {
            self.drop_ended_timers();
        }
        Ok(())
    }

    /// The connections the sink marked: each is visited, and one whose closing
    /// reply it queued (`Peer::set_closing`) is let go.
    #[cold]
    fn sink_marked_pending(&mut self) {
        let mut marked = std::mem::take(&mut self.handed.mark_pending);
        for generation in marked.drain(..) {
            self.pending_peers.insert(generation);
            if (self.peers.get(&generation)).is_some_and(|peer| peer.closing().is_some()) {
                self.settle_closing(generation);
            }
        }
        self.handed.mark_pending = marked;
    }
}
