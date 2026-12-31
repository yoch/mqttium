//! The places for the answers of the store: a request leaves only with one.
use super::*;

/// A resource whose answer the owner disposes of, reserved before the
/// effect that asks for it is emitted (`Runtime::check_reservations`).
/// Tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Reserved {
    /// The answer of a lifecycle `Persist`.
    Persist,
    /// The answer of a business `Persist`, of a business resolution or of
    /// a Will read: a place of the writer's reply storage.
    Reply,
    /// A continuation of the core: not reserved, bounded. It takes no
    /// ordinary place (`ordinary_room`); the core runs one QoS 0
    /// continuation and one release wake at a time, each with one
    /// `Continue` in the box or in the lane.
    Continuation,
}

#[cfg(test)]
impl Reserved {
    pub(super) const ALL: [Self; 3] = [Self::Persist, Self::Reply, Self::Continuation];
}

/// One quota of a `Reserved` resource: the effects queued in the box that
/// will take a charge, the charges held, and their bound. Tests.
#[cfg(test)]
pub(super) struct Quota {
    pub(super) name: &'static str,
    pub(super) queued: usize,
    pub(super) held: usize,
    pub(super) total: usize,
}

impl Runtime<'_> {
    /// The control inputs that may still be queued. The bound applies to
    /// the inputs no attempt refused: one the core refused waits for a
    /// release, which may be an answer of the store (receipt collection,
    /// a lifecycle result) read into this same lane, so refused inputs
    /// never keep that answer out. They are bounded by their producers
    /// (one maintenance, one Will discovery, the lifecycle requests in
    /// flight, one collection, the timers).
    ///
    /// The answers of the store are not counted: each holds the room its
    /// permit reserved (`answer_permits`).
    pub(super) fn control_room(&self) -> usize {
        let untried = self
            .control_inputs
            .iter()
            .take(self.control_inputs.untried())
            .filter(|input| !Self::control_answer(input))
            .count();
        crate::writer::CONTROL_QUEUE.saturating_sub(untried)
    }

    /// Whether `input` of the control lane is an answer of the store.
    fn control_answer(input: &Input) -> bool {
        matches!(
            input,
            Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
        )
    }

    /// Queues an answer of the store in the control lane with its permit.
    /// An answer read without one is a repetition (only a test or a
    /// duplication hook makes one): identical to an answer the lane holds,
    /// it is discarded, that one reaching the owner; otherwise it takes a
    /// permit of the bounded duplicate pool, and the run stops when none is
    /// left rather than stop reading the lane or grow it without bound.
    pub(super) fn retain_answer(
        &mut self,
        input: Input,
        mut permit: crate::writer::ReplyPermit,
    ) -> Result<(), Failure> {
        let effect = match &input {
            Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. } => *effect,
            _ => unreachable!("an answer of the store"),
        };
        if permit.pool().is_none() {
            if self.control_inputs.iter().any(|queued| *queued == input) {
                return Ok(());
            }
            permit = self
                .reply_pools
                .take(crate::writer::permits::Pool::Duplicate, None)
                .ok_or_else(|| Failure::plain("control_duplicate_budget"))?;
        }
        permit.advance(crate::writer::permits::Stage::Input);
        self.control_inputs.push_back(input);
        self.answer_permits.push((effect, permit));
        Ok(())
    }

    /// The disposition of the answer of `effect` (applied, absorbed or
    /// discarded): one of its permits returns, a duplicate's first.
    /// A business answer was disposed of while an input waited for its
    /// room (`reply_room_waits`): the inputs handed back for want of it are
    /// taken up again, in their lanes, and the deferred packets walked.
    #[cold]
    pub(super) fn reply_room_returned(&mut self) -> Result<(), Failure> {
        self.reply_room_waits = false;
        self.control_inputs.forget_refusals();
        self.closes_may_settle();
        self.terminal_inputs.forget_refusals();
        self.lifecycle.clear_latch();
        self.retry_deferred();
        self.releases.resource("business answer disposed")
    }

    pub(super) fn dispose_answer(&mut self, effect: EffectId) -> Result<(), Failure> {
        let mut found = None;
        for (index, (id, permit)) in self.answer_permits.iter().enumerate() {
            if *id == effect {
                let duplicate = permit.pool() == Some(crate::writer::permits::Pool::Duplicate);
                if found.is_none() || duplicate {
                    found = Some(index);
                }
                if duplicate {
                    break;
                }
            }
        }
        if let Some(index) = found {
            let (_, permit) = self.answer_permits.swap_remove(index);
            let pool = permit.pool();
            drop(permit);
            // The room of a resolution's answer: the deadlines handed back
            // for want of it are taken up again.
            if pool == Some(crate::writer::permits::Pool::Resolve) {
                self.control_inputs.forget_refusals();
            }
            // The room of a lifecycle `Persist`'s answer, returned
            // here or (a terminal resolution's) to the lifecycle credits at
            // its read: the inputs handed back for want of it are taken up
            // again, in their lanes (a close in the
            // closing lane, a deadline or a lifecycle answer in the control
            // lane); a lifecycle operation refused is planned again.
            if self.lifecycle_room_waits
                && matches!(
                    pool,
                    Some(
                        crate::writer::permits::Pool::Persist
                            | crate::writer::permits::Pool::Resolve
                    )
                )
            {
                self.lifecycle_room_waits = false;
                self.control_inputs.forget_refusals();
                self.closes_may_settle();
                self.lifecycle.clear_latch();
                self.releases.resource("lifecycle answer disposed")?;
            }
        }
        Ok(())
    }

    /// The pool of the permit the disposition of the answer of `effect`
    /// returns (`dispose_answer`): a duplicate's first.
    fn disposed_pool(&self, effect: EffectId) -> Option<crate::writer::permits::Pool> {
        let mut found = None;
        for (id, permit) in &self.answer_permits {
            if *id == effect {
                let pool = permit.pool();
                if pool == Some(crate::writer::permits::Pool::Duplicate) {
                    return pool;
                }
                found = found.or(pool);
            }
        }
        found
    }

    /// The room for the `Persist`s of lifecycle operations the core may
    /// emit in the step of `input` (`Owner::set_persist_room`):
    /// the free Persist permits and lifecycle credits, the smaller, with
    /// the permit the step returns if it disposes of a `Persist`'s answer
    /// (`answer`): a follow-up of that answer reuses it, dispatched after
    /// the disposition.
    pub(super) fn persist_room(
        &self,
        answer: Option<EffectId>,
    ) -> mqttiumd_core::owner::PersistRoom {
        use crate::writer::permits::Pool;
        let own = answer.is_some_and(|effect| self.disposed_pool(effect) == Some(Pool::Persist));
        let permits = self.reply_pools.free(Pool::Persist) + usize::from(own);
        let credits = LIFECYCLE_IN_FLIGHT.saturating_sub(self.lifecycle_inflight.len());
        mqttiumd_core::owner::PersistRoom {
            free: permits.min(credits),
        }
    }

    /// The answers the writer's business lane can still admit
    /// (`Owner::set_reply_room`): its reply storage (`WRITER_INPUTS`) less
    /// page quota, the Will read in flight, the
    /// business requests in flight and the answers queued. Plain reads of
    /// counts the coordinator keeps: no walk.
    #[inline]
    pub(super) fn reply_room(&self) -> usize {
        // An answer a test holds back from its lane keeps its charge
        // until it is put back and disposed of.
        #[cfg(test)]
        let held = self
            .test_controls
            .held_results
            .iter()
            .filter(|input| matches!(input, Input::StoreResult { .. } | Input::WillPage { .. }))
            .count();
        #[cfg(not(test))]
        let held = 0;
        WRITER_INPUTS.saturating_sub(
            self.writer_pending
                + held
                + usize::from(self.deferred_inputs.holds_will_page())
                + reply_storage_taken()
                + self.inputs.replies(),
        )
    }

    #[cfg(test)]
    pub(super) fn writer_pending_now(&self) -> usize {
        writer_pending_of(
            self.limits.in_flight,
            self.inflight.len(),
            self.will_reads.is_some(),
        )
    }

    /// The kept count of the answers owed outside the queues equals its
    /// recomputation (test builds, before every step).
    #[cfg(test)]
    pub(super) fn check_writer_pending(&self) {
        assert_eq!(
            self.writer_pending,
            self.writer_pending_now(),
            "writer_pending_out_of_step"
        );
    }

    /// Whether the step of `input`, unless it is an answer of the store
    /// that holds a reply permit, may emit a lifecycle `Persist`.
    pub(super) fn may_persist_lifecycle(input: &Input) -> bool {
        matches!(
            input,
            Input::OpenSession { .. }
                | Input::OpenSessionAt { .. }
                | Input::OpenSessionWillAt { .. }
                | Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ExpireSession { .. }
                | Input::EndAbsentSession { .. }
                | Input::ConnectionClosed { .. }
                | Input::Deadline { .. }
        )
    }

    /// The conservation of the reply permits, checked at a read, a refusal,
    /// a retry and a disposition: per pool, the permits free, in requests,
    /// in answers and held by inputs make its total; the inputs' permits
    /// are those of `answer_permits`, and each names an answer still queued
    /// (control or ordinary lane, or held by a test). Tests.
    #[cfg(test)]
    pub(super) fn check_reply_permits(&self, at: &str) {
        use crate::writer::permits::Pool;
        let pools = &self.reply_pools;
        for pool in Pool::ALL {
            let (free, [requests, replies, inputs]) = pools.counts(pool);
            assert_eq!(
                free + requests + replies + inputs,
                pool.total(),
                "{at}: {pool:?} permits: {free} free, {requests} in requests, {replies} in answers, {inputs} held by inputs"
            );
            if pool == Pool::Page {
                continue;
            }
            let listed = self
                .answer_permits
                .iter()
                .filter(|(_, permit)| permit.pool() == Some(pool))
                .count();
            assert_eq!(
                listed, inputs,
                "{at}: {pool:?} permits held by inputs: {inputs}, listed {listed}"
            );
        }
        let answer_of = |input: &Input| match input {
            Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. } => {
                Some(*effect)
            }
            _ => None,
        };
        for (effect, _) in &self.answer_permits {
            let held = self
                .answer_permits
                .iter()
                .filter(|(id, _)| id == effect)
                .count();
            let queued = self
                .control_inputs
                .iter()
                .chain(self.inputs.all())
                .chain(self.test_controls.held_results.iter())
                .filter(|input| answer_of(input) == Some(*effect))
                .count();
            assert!(
                queued >= held,
                "{at}: {held} permits for the answer of {effect:?}, {queued} queued"
            );
        }
        self.check_page_permits(at);
    }

    /// Every effect in the box whose answer the owner disposes of was
    /// reserved before its emission: per resource and quota, the effects
    /// queued in the box plus the charges held stay within the quota.
    /// Tests.
    #[cfg(test)]
    pub(super) fn check_reservations(&self, at: &str) {
        self.check_will_discovery(at);
        for resource in Reserved::ALL {
            for quota in self.reservations(resource) {
                assert!(
                    quota.queued + quota.held <= quota.total,
                    "{at}: {resource:?} {}: {} queued in the box, {} held, quota {}",
                    quota.name,
                    quota.queued,
                    quota.held,
                    quota.total
                );
            }
        }
    }

    /// The quotas of `resource` as they stand (`check_reservations`).
    #[cfg(test)]
    pub(super) fn reservations(&self, resource: Reserved) -> Vec<Quota> {
        use crate::writer::permits::Pool;
        match resource {
            Reserved::Persist => {
                let queued = self.owner.outbox().control_persists();
                let (_, [requests, replies, inputs]) = self.reply_pools.counts(Pool::Persist);
                vec![
                    Quota {
                        name: "permits",
                        queued,
                        held: requests + replies + inputs,
                        total: Pool::Persist.total(),
                    },
                    Quota {
                        name: "lifecycle credits",
                        queued,
                        held: self.lifecycle_inflight.len(),
                        total: LIFECYCLE_IN_FLIGHT,
                    },
                ]
            }
            Reserved::Continuation => vec![Quota {
                name: "continuations",
                queued: self
                    .owner
                    .outbox()
                    .pending()
                    .filter(|effect| matches!(effect.effect(), Effect::Continue { .. }))
                    .count(),
                held: self
                    .inputs
                    .all()
                    .filter(|input| matches!(input, Input::Continue { .. }))
                    .count(),
                total: CONTINUATIONS,
            }],
            Reserved::Reply => {
                let permitted = |input: &Input| {
                    matches!(input, Input::StoreResult { effect, .. }
                        if self.answer_permits.iter().any(|(id, _)| id == effect))
                };
                let queued_answers = self
                    .inputs
                    .all()
                    .chain(self.test_controls.held_results.iter())
                    .filter(|input| {
                        matches!(input, Input::StoreResult { .. } | Input::WillPage { .. })
                            && !permitted(input)
                    })
                    .count();
                vec![Quota {
                    name: "reply storage",
                    queued: self.owner.waiting_business_replies(),
                    held: self.inflight.len()
                        + usize::from(self.will_reads.is_some())
                        + usize::from(self.deferred_inputs.holds_will_page())
                        + queued_answers,
                    total: WRITER_INPUTS
                        .saturating_sub(page_quota(self.limits.in_flight) + reply_storage_taken()),
                }]
            }
        }
    }

    /// Every reply permit is free: the coordinator holds no answer and the
    /// writer none it was asked for. Tests.
    #[cfg(test)]
    pub(super) fn reply_permits_all_free(&self) -> bool {
        crate::writer::permits::Pool::ALL
            .iter()
            .all(|pool| self.reply_pools.free(*pool) == pool.total())
    }

    /// The answers of the store (lifecycle results, receipt
    /// collections) the control lane holds, tried or not. Tests.
    #[cfg(test)]
    pub(super) fn control_answers(&self) -> usize {
        self.control_inputs
            .iter()
            .filter(|input| {
                matches!(
                    input,
                    Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
                )
            })
            .count()
    }
}
