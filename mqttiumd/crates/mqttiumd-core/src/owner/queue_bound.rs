//! The per-session bound on queued messages (`max_queued_messages`).
//!
//! The coordinator's owner counts, per session, every durable QoS 1/2
//! obligation of the session: those committed and those reserved by an
//! admission not yet answered, in flight included. The bound is an
//! admission threshold, not a hard maximum: a receiver whose count has
//! reached `limit + 2 × W` (W: the outgoing window of the session's current
//! connection, 0 while it has none) is skipped where the receivers of a
//! publication are chosen; the publication goes on for the others and its
//! publisher is answered as usual. A subscription's retained replay is
//! never truncated and is counted at its commits, so it may take a session
//! past the threshold; a detach makes W zero without removing what is
//! queued. Such a session takes no new publication until definitive
//! outcomes bring it below. The count is a reservation: taken
//! when the change that chose the receiver is applied, released one for
//! one by every definitive outcome (a refused admission, a finished or
//! expired delivery, a delivery the expiry sweep removed, the end of the
//! session). Nothing is stored: the count is rebuilt at recovery from the
//! store (`Owner::seed_queued_counts`).
//!
//! A delivery shard's owner holds no count: under a bound, what it
//! finishes it reports (`Owner::take_completions`) and its runtime adds to
//! a counter the coordinator reads through its oracle where it would skip
//! a receiver, and settles when the change is applied. Without a bound it
//! reports nothing (`Owner::report_queue_completions` is not called).
use super::*;
use alloc::boxed::Box;
use alloc::vec::Vec;

/// The owner's state of the bound.
#[derive(Debug)]
pub(super) struct QueueBound {
    /// `max_queued_messages`; 0: no bound.
    limit: u32,
    /// A delivery shard's owner: completions are reported, not counted.
    reports: bool,
    /// The sessions each unanswered admission or Will reserved for.
    reserved: SegmentedMap<OperationId, Box<[SessionId]>>,
    /// Receivers skipped since the runtime last took them, per session.
    dropped: SegmentedMap<SessionId, u64>,
    /// A shard's completions not yet taken by its runtime, per session.
    completed: SegmentedMap<SessionId, u32>,
}

impl QueueBound {
    pub(super) fn new(max_sessions: usize, max_exchanges: usize) -> Self {
        Self {
            limit: 0,
            reports: false,
            reserved: SegmentedMap::with_limit(max_exchanges),
            dropped: SegmentedMap::with_limit(max_sessions),
            completed: SegmentedMap::with_limit(max_sessions),
        }
    }
}

/// What choosing the receivers of one publication did to the bound: the
/// sessions it counts, those it skipped, and the completions of a shard it
/// observed to make room. Applied with the change, never while planning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct QueuePlan {
    pub(super) counted: Vec<SessionId>,
    pub(super) skipped: Vec<SessionId>,
    pub(super) drained: Vec<(SessionId, u32)>,
}

impl QueuePlan {
    pub(super) fn is_empty(&self) -> bool {
        self.counted.is_empty() && self.skipped.is_empty() && self.drained.is_empty()
    }
}

impl Owner {
    /// Sets `max_queued_messages` (0: no bound). The bound is off until
    /// it is set.
    pub fn set_queue_limit(&mut self, limit: u32) {
        self.queue.limit = limit;
    }

    /// Whether a bound is set (`set_queue_limit`): without one, no
    /// receiver is ever skipped.
    #[inline]
    #[must_use]
    pub fn queue_bounded(&self) -> bool {
        self.queue.limit != 0
    }

    /// Marks this owner as the delivery shard of a coordinator with a
    /// bound: its completions are reported (`Self::take_completions`).
    /// Without a bound nobody reads them, and a shard keeps none.
    pub fn report_queue_completions(&mut self) {
        self.queue.reports = true;
    }

    /// The counts recovered from the store: per session, its durable QoS
    /// 1/2 obligations. A session this owner does not hold is a fault.
    pub fn seed_queued_counts(
        &mut self,
        counts: impl IntoIterator<Item = (SessionId, u64)>,
    ) -> Result<(), CoreFault> {
        for (session, messages) in counts {
            let &index = self
                .session_by_id
                .get(&session)
                .ok_or(CoreFault::StalePlan)?;
            self.sessions.as_mut_slice()[index].queued_messages =
                u32::try_from(messages).unwrap_or(u32::MAX);
        }
        Ok(())
    }

    /// The count of `session` (tests and the recovery check).
    #[must_use]
    pub fn queued_count(&self, session: SessionId) -> Option<u32> {
        let &index = self.session_by_id.get(&session)?;
        Some(self.sessions.as_slice()[index].queued_messages)
    }

    /// Moves out the receivers skipped since the last call, per session.
    pub fn take_queue_dropped(&mut self, out: &mut Vec<(SessionId, u64)>) {
        if self.queue.dropped.is_empty() {
            return;
        }
        out.extend(self.queue.dropped.iter().map(|(s, n)| (*s, *n)));
        self.queue.dropped.clear();
    }

    /// Moves out a shard's completions since the last call, per session.
    pub fn take_completions(&mut self, out: &mut Vec<(SessionId, u32)>) {
        if self.queue.completed.is_empty() {
            return;
        }
        out.extend(self.queue.completed.iter().map(|(s, n)| (*s, *n)));
        self.queue.completed.clear();
    }

    /// The bound of the session at `index`: `limit + 2 × W`, or `None`
    /// without a bound.
    fn queue_cap(&self, index: usize) -> Option<u32> {
        if self.queue.limit == 0 {
            return None;
        }
        let window = self.sessions.as_slice()[index]
            .connection
            .and_then(|connection| self.pubsub.connection(connection))
            .map_or(0, |i| {
                u32::from(self.pubsub.connections.as_slice()[i].receive_maximum)
            });
        Some(self.queue.limit.saturating_add(window.saturating_mul(2)))
    }

    /// Drops from `selected` each QoS 1/2 receiver at its bound, and says
    /// what the change will count. A receiver at its bound is tested again
    /// with the completions its shard reported and the coordinator did not
    /// settle yet.
    pub(super) fn plan_queue(
        &self,
        selected: &mut routing::Selection,
        oracle: Option<&dyn InlineClaimOracle>,
    ) -> QueuePlan {
        let mut plan = QueuePlan::default();
        if self.queue.limit == 0 {
            // No bound: nothing is counted, nothing is skipped.
            return plan;
        }
        selected.retain(|target| {
            if target.qos == Qos::AtMostOnce {
                return true;
            }
            let Some(&index) = self.session_by_id.get(&target.session) else {
                return true;
            };
            let held = self.sessions.as_slice()[index].queued_messages;
            let room = match self.queue_cap(index) {
                None => true,
                Some(cap) if held < cap => true,
                Some(cap) => {
                    let done = oracle.map_or(0, |oracle| oracle.completed(target.session));
                    if done > 0 {
                        plan.drained.push((target.session, done));
                    }
                    held.saturating_sub(done) < cap
                }
            };
            if room {
                plan.counted.push(target.session);
            } else {
                plan.skipped.push(target.session);
            }
            room
        });
        plan
    }

    /// Applies what `plan_queue` decided, for the operation `operation`.
    pub(super) fn apply_queue(
        &mut self,
        operation: OperationId,
        plan: QueuePlan,
        oracle: &mut Option<&mut (dyn InlineClaimOracle + '_)>,
    ) {
        for (session, done) in plan.drained {
            self.release_queued(session, done);
            if let Some(oracle) = oracle.as_deref_mut() {
                oracle.consume_completed(session, done);
            }
        }
        for &session in &plan.skipped {
            let n = self.queue.dropped.get_or_insert_default(session);
            *n = n.saturating_add(1);
        }
        if plan.counted.is_empty() {
            return;
        }
        for &session in &plan.counted {
            if let Some(&index) = self.session_by_id.get(&session) {
                let held = &mut self.sessions.as_mut_slice()[index].queued_messages;
                *held = held.saturating_add(1);
            }
        }
        self.queue
            .reserved
            .insert(operation, plan.counted.into_boxed_slice());
    }

    /// The admission or Will `operation` was answered: committed, its
    /// reservations are now committed obligations; refused, they are
    /// released.
    pub(super) fn settle_queue(&mut self, operation: OperationId, committed: bool) {
        let Some(sessions) = self.queue.reserved.remove(&operation) else {
            return;
        };
        if !committed {
            for &session in sessions.iter() {
                self.release_queued(session, 1);
            }
        }
    }

    /// `count` obligations of `session` ended. A shard's owner reports
    /// them instead.
    pub(super) fn release_queued(&mut self, session: SessionId, count: u32) {
        if count == 0 {
            return;
        }
        if self.queue.reports {
            let n = self.queue.completed.get_or_insert_default(session);
            *n = n.saturating_add(count);
            return;
        }
        if let Some(&index) = self.session_by_id.get(&session) {
            let held = &mut self.sessions.as_mut_slice()[index].queued_messages;
            *held = held.saturating_sub(count);
        }
    }

    /// What an applied store answer or sweep changes in the counts: a
    /// finished or expired delivery ends one obligation; the sweep ends
    /// each QoS 1/2 copy it removed (on the coordinator only: a shard is
    /// told of the same removals); a subscription's retained replay, or a
    /// page of one, adds the QoS 1/2 copies it queued.
    pub(super) fn queue_input_applied(&mut self, input: &Input) {
        // Without a bound the counts are never read (`queue_cap`), and the
        // bound is set once, before any traffic; a shard's owner, which has
        // none, still reports its completions to a coordinator with one.
        if self.queue.limit == 0 && !self.queue.reports {
            return;
        }
        match input {
            Input::StoreResult {
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                ..
            } => match *facts {
                CommitFacts::DeliveryFinished { target, .. }
                | CommitFacts::DeliveryExpired { target, .. } => self.release_queued(target, 1),
                CommitFacts::SubscriptionsChanged {
                    session, replayed, ..
                }
                | CommitFacts::ReplayPageServed {
                    session, replayed, ..
                } if replayed > 0 && !self.queue.reports => {
                    if let Some(&index) = self.session_by_id.get(&session) {
                        let held = &mut self.sessions.as_mut_slice()[index].queued_messages;
                        *held = held.saturating_add(replayed);
                    }
                }
                _ => {}
            },
            Input::MessagesExpired { deliveries, .. } if !self.queue.reports => {
                for expired in deliveries.as_slice() {
                    if expired.qos != Qos::AtMostOnce {
                        self.release_queued(expired.target, 1);
                    }
                }
            }
            _ => {}
        }
    }
}
