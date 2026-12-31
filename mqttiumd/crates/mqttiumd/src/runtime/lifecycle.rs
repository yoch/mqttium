//! The operations on whole sessions (their opening, end and expiry), in the order
//! that the lifecycle queue keeps between those of one client.
use super::*;

impl Runtime<'_> {
    /// Whether `input` is a lifecycle operation, which waits in the
    /// lifecycle queue: an open, a close, Will end or detach intent, a
    /// due expiry.
    pub(super) fn lifecycle_input(input: &Input) -> bool {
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
        )
    }

    /// The client of the stored session `session`, as the owner holds it.
    fn client_of_session(&self, session: SessionId) -> Option<SharedBytes> {
        self.owner.session_client(session).cloned()
    }

    /// Queues a due expiry, or another end of an absent session, in the lifecycle queue's
    /// background class.
    pub(super) fn queue_expiry(&mut self, input: Input) {
        let (Input::ExpireSession { guard, .. } | Input::EndAbsentSession { guard, .. }) = &input
        else {
            unreachable!("the end of an absent session");
        };
        let session = guard.session;
        let client = self.client_of_session(session);
        self.lifecycle
            .push_expiry(lifecycle_queue::waiting::Waiting {
                input,
                client,
                session: Some(session),
                connection: None,
            });
    }

    /// Queues a close, Will end or detach intent in the lifecycle queue,
    /// at its arrival stamp, or at the number of an earlier CONNECT of its
    /// client that waits for it (ADR 0069): unsettled while its
    /// generation's close condition does not hold.
    pub(super) fn queue_lifecycle_close(&mut self, input: Input) {
        let generation = closing_generation(&input).expect("a lifecycle close");
        let session = match &input {
            Input::EndSessionWill { connection, .. }
            | Input::EndSession { connection, .. }
            | Input::DetachSession { connection, .. } => connection.session,
            _ => unreachable!("a lifecycle close"),
        };
        let client = self.client_of_session(session);
        self.next_session_request = self.next_session_request.saturating_add(1);
        let own = self.next_session_request;
        let stamp = client
            .as_ref()
            .and_then(|c| self.session_requests.earliest_sequence_of(c.as_slice()))
            .map_or(own, |waiting| waiting.min(own));
        // Queued unsettled: its generation is sealed after its close
        // intent is queued (`finish_close`); the condition is read before
        // the next plan (`settle_lifecycle_closes`).
        self.lifecycle_settle_due = true;
        self.lifecycle.push_close(
            stamp,
            generation,
            false,
            lifecycle_queue::waiting::Waiting {
                input,
                client,
                session: Some(session),
                connection: Some(generation),
            },
        );
    }

    /// Queues a session open in the lifecycle queue at the number of its
    /// CONNECT (`session_requests`).
    pub(super) fn queue_open(&mut self, input: Input) {
        let (connection, client_id) = match &input {
            Input::OpenSession {
                connection,
                client_id,
                ..
            }
            | Input::OpenSessionAt {
                connection,
                client_id,
                ..
            }
            | Input::OpenSessionWillAt {
                connection,
                client_id,
                ..
            } => (*connection, client_id.clone()),
            _ => unreachable!("an open"),
        };
        let stamp = self
            .session_requests
            .sequence_of(connection)
            .unwrap_or_else(|| {
                self.next_session_request = self.next_session_request.saturating_add(1);
                self.next_session_request
            });
        let session = self.sessions.get(client_id.as_slice()).map(|s| s.id);
        self.lifecycle.push_open(
            stamp,
            lifecycle_queue::waiting::Waiting {
                input,
                client: Some(client_id),
                session,
                connection: Some(connection),
            },
        );
    }

    /// A release that may make a sealed generation's close condition hold:
    /// a transport's close refused for it may go, and so may a lifecycle
    /// close waiting unsettled (`settle_lifecycle_closes`).
    pub(super) fn closes_may_settle(&mut self) {
        self.closing_inputs.forget_refusals();
        self.lifecycle_settle_due = true;
    }

    /// The unsettled lifecycle closes whose close condition now holds
    /// become candidates: read once after each release that may settle
    /// them (`closes_may_settle`), not at every plan.
    pub(super) fn settle_lifecycle_closes(&mut self) {
        self.lifecycle_settle_due = false;
        let generations = &self.closing_generations;
        let owner = &self.owner;
        self.lifecycle.settle(|waiting| {
            waiting.connection.is_none_or(|generation| {
                generations
                    .get(&generation)
                    .is_none_or(|closing| closing.is_settled(owner))
            })
        });
    }

    /// The lifecycle operations a pass would still try: the members of a
    /// set not yet stepped, and one plan owed when its signature changed
    /// since it last held.
    #[inline]
    pub(super) fn lifecycle_untried(&self) -> usize {
        if self.lifecycle.is_empty() {
            return 0;
        }
        self.lifecycle_untried_waiting()
    }

    /// `lifecycle_untried` while operations wait (out of line).
    #[inline(never)]
    fn lifecycle_untried_waiting(&self) -> usize {
        self.lifecycle.count_call();
        self.lifecycle.planned_len()
            + usize::from(
                self.lifecycle.planned_len() == 0
                    && (self.lifecycle_settle_due
                        || (self.lifecycle.has_candidates()
                            && self.lifecycle.plan_owed(
                                &self.lifecycle_signature(),
                                &self.owner,
                                self.session_now().ok(),
                            ))),
            )
    }

    /// The conditions of the lifecycle choice outside the queue and the
    /// live set (ADR 0069), read now. The owner's persist room is the one
    /// a lifecycle step would be given.
    pub(super) fn lifecycle_external(&self) -> lifecycle_queue::External {
        let persist = self.persist_room(None).free;
        let room = self.owner.lifecycle_room();
        let persist = if persist == usize::MAX {
            usize::MAX
        } else {
            persist.saturating_sub(self.owner.outbox().control_persists())
        };
        let holds = self.route_packet_holds_lifecycle();
        let outbox_ops = self.owner.outbox().free_slots() / LIFECYCLE_STEP_EFFECTS;
        lifecycle_queue::External {
            route_deferred: holds,
            route_retry_ready: self.deferred_inputs.retries() > 0 && !self.head_lets_others_go(),
            changes_in_flight: room.changes != ChangesInFlight::None,
            persist_room: persist > 0,
            // No count beyond a whole set changes a decision: it must not
            // change the signature either.
            room: persist.min(outbox_ops).min(LIFECYCLE_LIMITS.places),
            control_receipts: room.control_receipts.min(LIFECYCLE_LIMITS.places),
            open_receipts: room.open_receipts.min(LIFECYCLE_LIMITS.places),
            fresh_room: room.fresh_sessions,
        }
    }

    /// Everything a plan reads, summed up: equal signatures, equal plans.
    fn lifecycle_signature(&self) -> lifecycle_queue::waiting::Signature {
        lifecycle_queue::waiting::Signature {
            external: self.lifecycle_external(),
            changes: self.owner.subscription_changes_counted(),
            live: self.owner.lifecycle_digest(),
            mutations: self.lifecycle.mutations(),
            turn: self.lifecycle.turn,
        }
    }

    /// Plans the lifecycle when a plan is owed (ADR 0069): how many
    /// members the set admitted has, all in the planned set, each open given
    /// the clock read for its step. The box is first handed on while the
    /// lifecycle is empty and lacks room for a whole set; a set is never
    /// held for room: what fits is admitted. The subscription changes in
    /// flight hold the operations that change the routes, and no other change
    /// joins them once such an operation waits.
    pub(super) fn lifecycle_plan(&mut self) -> Result<usize, Failure> {
        #[cfg(test)]
        if self.test_controls.hold_lifecycle_plan {
            return Ok(0);
        }
        if self.lifecycle_settle_due {
            self.settle_lifecycle_closes();
        }
        if !self.lifecycle.has_candidates() {
            return Ok(0);
        }
        let signature = self.lifecycle_signature();
        let now = self.session_now()?;
        if !self.lifecycle.plan_owed(&signature, &self.owner, Some(now)) {
            return Ok(0);
        }
        if self.owner.lifecycle_count() == 0
            && !self.owner.outbox_is_empty()
            && self.owner.outbox().free_slots() / LIFECYCLE_STEP_EFFECTS
                < mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS
        {
            self.dispatch_returning_accepted()?;
            if !self.lifecycle.is_empty() && self.lifecycle.planned_len() != 0 {
                // A drain nested in the dispatch planned already.
                return Ok(self.lifecycle.planned_len());
            }
            if !self.lifecycle.has_candidates() {
                return Ok(0);
            }
        }
        // The persist room the steps will be given, and the one the
        // choice reads.
        self.owner.set_persist_room(self.persist_room(None));
        let signature = self.lifecycle_signature();
        let ext = signature.external;
        if self.owner.changes_in_flight() == ChangesInFlight::Open
            && (self.lifecycle).route_change_waits(&self.owner, &ext, Some(now), LIFECYCLE_LIMITS)
        {
            self.owner.close_changes();
        }
        let decided = self
            .lifecycle
            .decide(&self.owner, &ext, Some(now), LIFECYCLE_LIMITS);
        #[cfg(test)]
        {
            self.lifecycle.check_consistent();
            self.lifecycle.check_decision(
                &self.owner,
                &ext,
                Some(now),
                LIFECYCLE_LIMITS,
                &decided.decision,
            );
            self.test_controls
                .lifecycle_plans
                .push(decided.decision.clone());
        }
        let planned = self.lifecycle.adopt(decided, signature);
        if let lifecycle_queue::waiting::Planned::Admit(admitted) = planned {
            let mut opens = 0;
            for input in self.lifecycle.planned_inputs_mut() {
                if let Input::OpenSessionWillAt { now: at, .. }
                | Input::OpenSessionAt { now: at, .. } = input
                {
                    *at = now;
                    opens += 1;
                }
            }
            self.opens_went(opens);
            return Ok(admitted);
        }
        Ok(0)
    }

    /// The owner refused the member of a planned set being stepped: it
    /// and the members behind it go back to their keys, and no plan is
    /// made until an answer of the store or a dispatch. A refusal the
    /// choice did not foresee: in test builds, only one a test forces.
    #[cold]
    pub(super) fn lifecycle_member_refused(
        &mut self,
        input: Input,
        need: mqttiumd_contract::capacity::CapacityNeed,
    ) -> Result<(), Failure> {
        #[cfg(test)]
        assert!(
            self.lifecycle_refusal_forced(),
            "lifecycle_member_refused: the owner refused a member the choice admitted ({need:?})"
        );
        let _ = need;
        if self.lifecycle.member_refused(input) {
            Ok(())
        } else {
            Err(Failure::plain("lifecycle_input_unplanned"))
        }
    }

    /// The kept bits of the lifecycle choice after a step that took the
    /// live lifecycle from `live_before` flights (ADR 0069, section 3): from
    /// empty, the class of the planned member leads the cohort, or, for an
    /// operation that joined without a plan (a fenced end issued again),
    /// the class that does not lead next; to empty, the background leads
    /// next if the interactive class led and it waits. A step that keeps
    /// the count (an in-place follow-up) writes nothing. A member the
    /// owner accepted leaves the queue. One that changes the routes is what
    /// the subscription change that waits first gave way to.
    #[inline(never)]
    pub(super) fn lifecycle_stepped(&mut self, live_before: usize, applied: bool) {
        self.lifecycle.count_call();
        let live_after = self.owner.lifecycle_count();
        #[cfg(test)]
        let turn_before = self.lifecycle.turn;
        let class = self.lifecycle.current_class();
        if applied {
            self.lifecycle.member_applied();
        }
        if live_before == 0 && live_after > 0 {
            self.lifecycle.turn = match class {
                Some(class) => self.lifecycle.turn.on_first(class),
                None => self
                    .lifecycle
                    .turn
                    .on_unplanned_first(self.lifecycle.background_waits()),
            };
        } else if live_before > 0 && live_after == 0 {
            self.lifecycle.turn = self
                .lifecycle
                .turn
                .on_empty(self.lifecycle.background_waits());
        }
        if live_after > live_before
            && self.owner.lifecycle_mutates_routes()
            && (self.deferred_inputs.front()).is_some_and(Self::is_subscription_change)
        {
            self.others_went = true;
        }
        #[cfg(test)]
        self.check_lifecycle_bits(turn_before, live_before, live_after, class);
    }

    /// The closing facts waiting: transports' closes and lifecycle
    /// closes (tests).
    #[cfg(test)]
    pub(super) fn closing_facts(&self) -> usize {
        self.closing_inputs.len() + self.lifecycle.closes_waiting()
    }

    /// Every closing fact waiting, transports' closes first (tests).
    #[cfg(test)]
    pub(super) fn closing_facts_iter(&self) -> impl Iterator<Item = &Input> {
        self.closing_inputs.iter().chain(
            self.lifecycle
                .all()
                .map(|w| &w.input)
                .filter(|input| Self::closing_input(input)),
        )
    }

    /// A test forces the owner's refusals (one of the `force_*` hooks, or
    /// effects held): a lifecycle member may then be refused.
    #[cfg(test)]
    fn lifecycle_refusal_forced(&self) -> bool {
        self.test_controls.may_refuse_a_lifecycle_member()
            || FORCE_REPLY_ROOM.with(std::cell::Cell::get).is_some()
            || RESOLUTIONS_UNBOUNDED.with(std::cell::Cell::get)
    }

    /// The kept bits recomputed from the transition a step made (ADR 0069),
    /// at every step: written exactly at the live lifecycle's 0 to 1 and 1
    /// to 0, and when the background class empties; never elsewhere.
    #[cfg(test)]
    pub(super) fn check_lifecycle_bits(
        &self,
        before: lifecycle_queue::Turn,
        live_before: usize,
        live_after: usize,
        class: Option<lifecycle_queue::Class>,
    ) {
        let bg_waits = self.lifecycle.background_waits();
        let mut expected = before;
        if live_before == 0 && live_after > 0 {
            expected.cohort_bg = match class {
                Some(class) => class == lifecycle_queue::Class::Background,
                None => !(before.bg_next && bg_waits),
            };
        } else if live_before > 0 && live_after == 0 {
            expected.bg_next = !before.cohort_bg && bg_waits;
        }
        if !bg_waits && !self.lifecycle.planned_has_background() {
            expected.bg_next = false;
        }
        assert_eq!(
            self.lifecycle.turn, expected,
            "lifecycle_bits_out_of_step: live {live_before} -> {live_after}, member {class:?}"
        );
        if !bg_waits && !self.lifecycle.planned_has_background() {
            assert!(
                !self.lifecycle.turn.bg_next,
                "bg_next with no background waiting"
            );
        }
    }

    /// At the end of every drain (tests): nothing waits that the choice
    /// would admit now and that no plan is owed for. A plan is owed when
    /// its signature changed; otherwise the decision recomputed now must
    /// be the hold it recorded. The containers' indexes are checked too.
    #[cfg(test)]
    pub(super) fn check_lifecycle_idle(&mut self) {
        self.lifecycle.check_consistent();
        // Every expiry waiting (not one being stepped) has its session's
        // timer: an expiry outliving its timer is stale.
        // No close settled without a release that says so: otherwise it
        // would wait unsettled with nothing to look at it again.
        if !self.lifecycle_settle_due {
            let (_, _, unsettled) = self.lifecycle.classes();
            for (_, waiting) in unsettled {
                let settled = waiting.connection.is_none_or(|generation| {
                    self.closing_generations
                        .get(&generation)
                        .is_none_or(|closing| closing.is_settled(&self.owner))
                });
                assert!(
                    !settled,
                    "lifecycle_close_settled_unseen: a close settled with no release flagged"
                );
            }
        }
        self.check_lifecycle_held();
    }

    /// After every step outside the data plane and at every drain's end
    /// (tests): a decision that held is still a hold unless a plan is owed:
    /// nothing it read changed without changing its signature.
    #[cfg(test)]
    pub(super) fn check_lifecycle_held(&mut self) {
        // Every expiry waiting (not one being stepped) has its session's
        // timer: an expiry outliving its timer is stale.
        for waiting in self.lifecycle.all() {
            if let Input::ExpireSession { guard, .. } = &waiting.input
                && self.sessions.holds(guard.session)
            {
                assert!(
                    (self.session_deadlines.timers()).contains_key(&guard.session),
                    "lifecycle_stale_expiry: an expiry of {:?} waits without its timer",
                    guard.session
                );
            }
        }
        if self.lifecycle.is_empty()
            || self.lifecycle.latched()
            || self.lifecycle.planned_len() != 0
            || self.lifecycle_settle_due
            || !self.lifecycle.has_candidates()
        {
            return;
        }
        let signature = self.lifecycle_signature();
        let now = self.session_now().ok();
        if self.lifecycle.plan_owed(&signature, &self.owner, now) {
            return;
        }
        let decision = self
            .lifecycle
            .decide(&self.owner, &signature.external, now, LIFECYCLE_LIMITS)
            .decision;
        assert!(
            !matches!(decision, lifecycle_queue::waiting::Decision::Admit(_)),
            "lifecycle_idle_with_admission: the choice would admit {decision:?} and no plan is owed"
        );
    }
}
