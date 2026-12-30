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
use super::*;
use alloc::boxed::Box;
use alloc::vec::Vec;

/// The owner's state of the bound.
#[derive(Debug)]
pub(super) struct QueueBound {
    /// `max_queued_messages`; 0: no bound.
    limit: u32,
    /// The sessions each unanswered admission or Will reserved for.
    reserved: ScopedSeqMap<OperationId, Box<[SessionId]>>,
    /// Receivers skipped since the runtime last took them, per session.
    dropped: SegmentedMap<SessionId, u64>,
}

impl QueueBound {
    /// `operations`: the scope of the operations of this run.
    pub(super) fn new(
        operations: (StoreIncarnation, RunEpoch, LogicalOwnerId),
        max_sessions: usize,
        max_exchanges: usize,
    ) -> Self {
        Self {
            limit: 0,
            reserved: ScopedSeqMap::with_scope(operations, max_exchanges),
            dropped: SegmentedMap::with_limit(max_sessions),
        }
    }
}

/// What choosing the receivers of one publication did to the bound: the
/// sessions it counts and those it skipped.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct QueuePlan {
    pub(super) counted: Vec<SessionId>,
    pub(super) skipped: Vec<SessionId>,
}

impl QueuePlan {
    pub(super) fn is_empty(&self) -> bool {
        self.counted.is_empty() && self.skipped.is_empty()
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

    /// Whether receivers wait to be told that they were skipped.
    #[inline]
    #[must_use]
    pub fn has_queue_dropped(&self) -> bool {
        !self.queue.dropped.is_empty()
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

    /// How many times `session` was skipped since they were last taken.
    pub(super) fn queue_drops(&mut self, session: SessionId) -> &mut u64 {
        self.queue.dropped.get_or_insert_default(session)
    }

    /// Moves out the receivers skipped since the last call, per session.
    pub fn take_queue_dropped(&mut self, out: &mut Vec<(SessionId, u64)>) {
        if self.queue.dropped.is_empty() {
            return;
        }
        out.extend(self.queue.dropped.iter().map(|(s, n)| (*s, *n)));
        self.queue.dropped.clear();
    }

    /// The bound of the session at `index`: `limit + 2 × W`, or `None`
    /// without a bound.
    pub(super) fn queue_cap(&self, index: usize) -> Option<u32> {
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
    /// what the change will count. Those whose session is in memory are counted
    /// there (`Owner::take_lines`).
    pub(super) fn plan_queue(&self, selected: &mut routing::Selection) -> QueuePlan {
        let mut plan = QueuePlan::default();
        if self.queue.limit == 0 {
            // No bound: nothing is counted, nothing is skipped.
            return plan;
        }
        selected.retain(|target| {
            if target.qos == Qos::AtMostOnce {
                return true;
            }
            let Some((index, session)) = self.chosen(target) else {
                return true;
            };
            if session.in_memory {
                return true;
            }
            let held = session.queued_messages;
            let room = self.queue_cap(index).is_none_or(|cap| held < cap);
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
    pub(super) fn apply_queue(&mut self, operation: OperationId, plan: QueuePlan) {
        for &session in &plan.skipped {
            let n = self.queue_drops(session);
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

    /// Release obligations when they end.
    pub(super) fn release_queued(&mut self, session: SessionId, count: u32) {
        if count == 0 {
            return;
        }
        if let Some(&index) = self.session_by_id.get(&session) {
            let held = &mut self.sessions.as_mut_slice()[index].queued_messages;
            *held = held.saturating_sub(count);
        }
    }

    /// What an applied store answer or sweep changes in the counts: a
    /// finished or expired delivery ends one obligation; the sweep ends
    /// each QoS 1/2 copy it removed; a page of a replay adds the QoS 1/2
    /// copies it queued.
    pub(super) fn queue_input_applied(&mut self, input: &Input) {
        // Without a bound the counts are never read (`queue_cap`), and the
        if self.queue.limit == 0 {
            return;
        }
        match input {
            Input::StoreResult {
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                ..
            } => match *facts {
                CommitFacts::DeliveryFinished { target, .. }
                | CommitFacts::DeliveryExpired { target, .. } => self.release_queued(target, 1),
                CommitFacts::ReplayPageServed {
                    session, replayed, ..
                } if replayed > 0 => {
                    if let Some(&index) = self.session_by_id.get(&session) {
                        let held = &mut self.sessions.as_mut_slice()[index].queued_messages;
                        *held = held.saturating_add(replayed);
                    }
                }
                _ => {}
            },
            Input::MessagesExpired { deliveries, .. } => {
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
