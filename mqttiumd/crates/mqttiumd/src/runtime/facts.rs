//! What a step must know of its input before it, and does after it.
use super::*;

/// What the step loop reads of the input it steps, classified once before
/// the step: by `Runtime::classify_input` on the data plane (a packet, a
/// frame result, an observed acknowledgement), by
/// `Runtime::classify_other_input` for every other input.
#[derive(Default)]
pub(super) struct StepFacts {
    /// An input outside the data plane: the dispositions of its step that
    /// concern only those inputs are read (`Runtime::applied_other_first`,
    /// `Runtime::applied_other_then`, `Runtime::other_input_settled`).
    pub(super) other: bool,
    /// A step that may admit a lifecycle flight without a plan (a deadline
    /// issuing a fenced end again, a recovery): the live lifecycle is
    /// watched across it however quiet the queue.
    pub(super) may_raise_lifecycle: bool,
    /// A packet, and its ingress order.
    pub(super) packet: Option<(ConnectionGeneration, u64)>,
    pub(super) business: Option<ConnectionGeneration>,
    pub(super) ready_work: Option<(SessionId, bool)>,
    pub(super) observed_puback: Option<(ConnectionKey, OutboundPacketId, u8, PubackTarget)>,
    pub(super) fast_batch_step: bool,
    pub(super) zero_effect_step: bool,
    pub(super) stepped_release: bool,
    pub(super) wakes_business: bool,
    pub(super) returns_credit: bool,
    pub(super) may_change_bindings: bool,
    pub(super) may_change_timers: bool,
    pub(super) is_receipt_collected: bool,
    pub(super) is_recovery: bool,
    // Only inputs outside the data plane set the fields below.
    /// Bounded by its own batch, not by a turn (a recovery, the removal of
    /// a message-expiry sweep).
    pub(super) unbounded_work: bool,
    /// A notification of stored work: its read
    /// takes its turn and a page permit first.
    pub(super) reader: Option<SessionId>,
    pub(super) answer_effect: Option<EffectId>,
    pub(super) reply_input: bool,
    pub(super) page: Option<(EffectId, SessionId, bool)>,
    pub(super) finish: Option<(OperationId, DeliveryId)>,
    pub(super) collected: Option<(ReceiptCollection, ReceiptClosure, u16, u64, bool)>,
    pub(super) will_progress: bool,
    pub(super) opening: Option<ConnectionGeneration>,
    pub(super) settings: Option<ConnectionGeneration>,
    pub(super) previous_lifecycle: Option<OperationId>,
    pub(super) lifecycle_result: Option<OperationId>,
    pub(super) lifecycle_answered: bool,
    pub(super) lifecycle_settled: bool,
    pub(super) control_refusal: Option<&'static str>,
    /// What the traces of the models keep of the input.
    #[cfg(feature = "model-trace")]
    pub(super) traced_result: Option<(OperationId, &'static str)>,
    #[cfg(feature = "model-trace")]
    pub(super) takeover_input: Option<TakeoverInput>,
}

impl Runtime<'_> {
    /// The one classification of the input in `slot` before its step: its
    /// admission (`Ok(false)`: disposed of here), the rooms its step needs
    /// and what the step loop reads of it (`facts`). The data plane (a
    /// packet, a frame result, an observed acknowledgement) is classified
    /// here, in line; every other input by `classify_other_input`.
    #[inline(always)]
    pub(super) fn classify_input(
        &mut self,
        slot: &mut Option<Input>,
        sealed: bool,
        facts: &mut StepFacts,
    ) -> Result<bool, Failure> {
        #[cfg(test)]
        self.check_writer_pending();
        let Some(input) = slot.as_mut() else {
            return Ok(false);
        };
        // A PINGREQ and a plain QoS 0 publication emit no effect awaiting
        // an answer (`plan_packet`, `plan_qos0_packet`; the core's test
        // `a_plain_qos0_publication_needs_no_reply_room`): the room the
        // core holds is left as it is. Any other step may emit a business
        // `Persist`, a resolution or a Will read: the core emits one only
        // with room for its answer.
        let mut reply_room = true;
        match input {
            Input::ObservedPuback {
                connection,
                packet_id,
                reason,
                target,
            } => {
                let (conn, pi, rsn) = (*connection, *packet_id, *reason);
                if !(sealed || self.admit_generation(conn.generation)?) {
                    self.journal_puback_ignored(conn, pi, rsn, *target, "connection_closed")?;
                    self.closes_may_settle();
                    return Ok(false);
                }
                if target.is_none() {
                    self.journal_puback_ignored(
                        conn,
                        pi,
                        rsn,
                        None,
                        "no_current_matching_occurrence",
                    )?;
                }
                facts.observed_puback = target.map(|target| (conn, pi, rsn, target));
                facts.fast_batch_step = true;
                facts.ready_work = Some((conn.session, false));
            }
            Input::ObservedQos2Ack { connection, .. } => {
                facts.fast_batch_step = true;
                facts.ready_work = Some((connection.session, false));
            }
            Input::Packet {
                connection,
                ingress_order,
                packet,
            } => {
                facts.packet = Some((*connection, *ingress_order));
                if matches!(
                    packet,
                    InboundPacket::Puback { .. } | InboundPacket::Qos2Ack { .. }
                ) {
                    return Err(Failure::plain("uncorrelated_puback_input"));
                }
                if !(sealed || self.admit_generation(*connection)?) {
                    // A close behind it may go now.
                    self.closes_may_settle();
                    return Ok(false);
                }
                match packet {
                    InboundPacket::Publish { qos, retain, .. } => {
                        facts.business = Some(*connection);
                        facts.fast_batch_step = !matches!(qos, Qos::AtMostOnce);
                        reply_room = !matches!(qos, Qos::AtMostOnce) || *retain;
                    }
                    InboundPacket::Pubrel { .. } => {
                        facts.fast_batch_step = true;
                        facts.may_change_timers = !self.timers.is_empty();
                        facts.stepped_release = true;
                    }
                    InboundPacket::Subscribe { .. } | InboundPacket::Unsubscribe { .. } => {
                        facts.business = Some(*connection);
                    }
                    InboundPacket::Pingreq => reply_room = false,
                    InboundPacket::ConnectResume { client_id } => {
                        facts.may_change_bindings = true;
                        facts.may_change_timers = !self.timers.is_empty();
                        facts.ready_work = self
                            .sessions
                            .get(client_id.as_slice())
                            .map(|s| (s.id, true));
                    }
                    // Refused above: an acknowledgement reaches the core
                    // as an observed one.
                    InboundPacket::Puback { .. } | InboundPacket::Qos2Ack { .. } => {}
                }
            }
            Input::FrameResult {
                connection,
                progress,
                ..
            } => {
                facts.ready_work = Some((connection.session, false));
                facts.returns_credit = true;
                if matches!(progress, FrameProgress::Written { .. }) {
                    facts.fast_batch_step = true;
                    facts.zero_effect_step = !self.owner.has_held_answers();
                }
            }
            _ => return self.classify_other_input(slot, facts),
        }
        if reply_room {
            self.set_owner_reply_room();
        }
        Ok(true)
    }

    /// The classification of an input outside the data plane before its
    /// step (`classify_input`), out of line: its admission, the rooms of
    /// the resolutions, lifecycle `Persist`s and answers its step may emit,
    /// the permits it returns, and what the step loop reads of it.
    #[inline(never)]
    pub(super) fn classify_other_input(
        &mut self,
        slot: &mut Option<Input>,
        facts: &mut StepFacts,
    ) -> Result<bool, Failure> {
        facts.other = true;
        if !self.still_wanted(slot)? {
            return Ok(false);
        }
        let Some(input) = slot.as_ref() else {
            return Ok(false);
        };
        facts.answer_effect = self.answer_with_permit(input);
        self.set_rooms(input, facts.answer_effect);
        // An answer of the business lane, whose room returns at its
        // disposition (an answer of the control lane in that lane
        // is counted there too).
        facts.reply_input = matches!(input, Input::StoreResult { .. } | Input::WillPage { .. });
        // A page of stored work, whose permit returns at its
        // disposition (K = 0), and whether it is empty for want of bytes.
        (facts.page, facts.reader) = match input {
            Input::WorkPage {
                effect,
                session,
                items,
                left_out,
                ..
            } => {
                let again = items.is_empty() && *left_out > 0;
                (Some((*effect, *session, again)), None)
            }
            Input::WorkAvailable { session } => (None, Some(*session)),
            _ => (None, None),
        };
        let has_timers = !self.timers.is_empty();
        match input {
            Input::StoreResult {
                operation, reply, ..
            } => {
                facts.wakes_business = true;
                facts.may_change_timers = has_timers;
                match reply {
                    StoreReply::Outcome(StoreOutcome::Committed(commit)) => match commit {
                        CommitFacts::PublicationAdmitted { .. } => {
                            facts.fast_batch_step = true;
                        }
                        CommitFacts::DeliveryFinished {
                            delivery, target, ..
                        } => {
                            facts.finish = Some((*operation, *delivery));
                            facts.fast_batch_step = true;
                            facts.zero_effect_step = true;
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::DeliveryClaimed { target, .. }
                        | CommitFacts::DeliveryConsumed { target, .. } => {
                            facts.fast_batch_step =
                                matches!(commit, CommitFacts::DeliveryClaimed { .. });
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::DeliveryPubrelReady { target, .. }
                        | CommitFacts::DeliveryExpired { target, .. } => {
                            facts.fast_batch_step =
                                matches!(commit, CommitFacts::DeliveryPubrelReady { .. });
                            facts.ready_work = Some((*target, false));
                        }
                        CommitFacts::InboundReleased { .. } => {
                            facts.fast_batch_step = true;
                        }
                        CommitFacts::RetainedQos0Stored { .. }
                        | CommitFacts::RetainedQos0Short { .. }
                        | CommitFacts::ReplayPageServed { .. } => {}
                        CommitFacts::SubscriptionsChanged { session, .. } => {
                            facts.ready_work = Some((*session, false));
                        }
                        CommitFacts::WillPublished { .. } => {
                            facts.will_progress = true;
                        }
                        CommitFacts::SessionLifecycle(_) => {
                            facts.lifecycle_answered = true;
                            facts.may_change_bindings = true;
                            let action = self.owner.lifecycle_action_of(*operation);
                            facts.will_progress =
                                matches!(action, Some(SessionAction::EndWill { .. }));
                            // The Will of its client may have gone with it,
                            // published by nobody; with a revoked user, the
                            // pending Wills of other clients too.
                            let revoked = matches!(
                                action,
                                Some(SessionAction::Close {
                                    reason: SessionEndReason::PolicyRevoked,
                                    ..
                                })
                            );
                            let client = self.owner.lifecycle_client_of(*operation).cloned();
                            self.will_went(client.as_ref().filter(|_| !revoked));
                        }
                    },
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
                        if self.owner.lifecycle_operation_is_live(*operation) =>
                    {
                        facts.lifecycle_result = Some(*operation);
                        facts.lifecycle_answered = true;
                        // A fenced end is kept by the owner and issued
                        // again: no refusal of the store's own.
                        if !matches!(reason, mqttiumd_contract::outcome::RejectReason::Fenced) {
                            facts.control_refusal = self.control_refusal(*operation);
                        }
                    }
                    _ => {}
                }
            }
            Input::WorkAvailable { session } | Input::WorkPage { session, .. } => {
                facts.fast_batch_step = true;
                facts.ready_work = Some((*session, false));
            }
            Input::Continue { .. } => {
                facts.returns_credit = self.owner.queued_qos0_leaves();
            }
            Input::MessageClock { .. } | Input::DiscoverWills => {}
            Input::Qos0EmitRefused { connection, .. } => {
                facts.ready_work = Some((connection.session, false));
            }
            Input::LiveRefused { .. } | Input::OutputGone { .. } | Input::ExchangesGone { .. } => {}
            Input::WillPage { items, next, .. } => {
                facts.will_progress = next.is_some();
                // The Wills of a page go to the writer together: one commit
                // may take them.
                facts.fast_batch_step = items.len() > 1;
            }
            Input::MaintainReceipts => {
                facts.may_change_timers = has_timers;
            }
            Input::ReceiptsCollected {
                effect,
                collection,
                reply,
            } => {
                facts.wakes_business = true;
                facts.is_receipt_collected = true;
                facts.may_change_timers = has_timers;
                if let ReceiptCollectionReply::Applied {
                    closure,
                    removed,
                    retained,
                    more,
                } = reply
                    && self.owner.collection_reply_is_live(*effect, *collection)
                {
                    facts.collected = Some((*collection, *closure, *removed, *retained, *more));
                }
            }
            Input::ConnectionClosed { .. }
            | Input::EndSession { .. }
            | Input::EndSessionWill { .. }
            | Input::DetachSession { .. } => {
                facts.returns_credit = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::OpenSessionWillAt { connection, .. }
            | Input::OpenSession { connection, .. }
            | Input::OpenSessionAt { connection, .. } => {
                facts.opening = Some(*connection);
                facts.fast_batch_step = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
                facts.previous_lifecycle = self.owner.lifecycle_op_for_connection(*connection);
            }
            Input::SessionEstablished {
                session,
                connection,
                ..
            } => {
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
                if connection.is_some() {
                    facts.ready_work = Some((*session, true));
                }
            }
            Input::ExpireSession { .. } | Input::EndAbsentSession { .. } => {
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::Recovery { .. } => {
                facts.may_raise_lifecycle = true;
                facts.is_recovery = true;
                facts.unbounded_work = true;
                facts.may_change_bindings = true;
                facts.may_change_timers = has_timers;
            }
            Input::MessagesExpired { .. } => {
                // Bounded by its own batch (the core refuses a larger
                // one), not by a turn: refused for want of work, it would
                // be handed back for ever. So is a recovery.
                facts.unbounded_work = true;
                facts.may_change_timers = has_timers;
            }
            // As a PUBREL (`classify_input`).
            Input::ReplaceExchange { .. } => {
                facts.fast_batch_step = true;
                facts.may_change_timers = has_timers;
                facts.stepped_release = true;
            }
            Input::ConnectionSettings { connection, .. } => {
                facts.settings = Some(*connection);
                facts.may_change_timers = has_timers;
            }
            Input::Deadline { token, .. } => {
                facts.may_raise_lifecycle = true;
                // The packets that wait for a place among the retained
                // commands, or among the exchanges, may go.
                facts.returns_credit = self.owner.retained_kept_until(*token)
                    || self.owner.ended_release_kept_until(*token);
                facts.may_change_timers = has_timers;
            }
            // Classified on the data plane (`classify_input`): never
            // handed here. A kind moved out of the in-line classification
            // must be classified here: reaching this arm is a defect.
            Input::Packet { .. }
            | Input::FrameResult { .. }
            | Input::ObservedPuback { .. }
            | Input::ObservedQos2Ack { .. } => {
                unreachable!("classified in line by classify_input")
            }
        }
        Ok(true)
    }

    /// Whether the input in `slot` still goes to the core. One for a connection
    /// that is gone or closing does not, and an open that has something to wait
    /// for goes back.
    fn still_wanted(&mut self, slot: &mut Option<Input>) -> Result<bool, Failure> {
        let Some(input) = slot.as_mut() else {
            return Ok(false);
        };
        match input {
            // The open of a connection gone or closing is dropped with its
            // session request: nothing of it reached the owner, and a
            // nested drain must not open a connection whose close is
            // decided.
            Input::OpenSession { connection, .. }
            | Input::OpenSessionAt { connection, .. }
            | Input::OpenSessionWillAt { connection, .. }
                if self.connect_ended(*connection) =>
            {
                self.session_requests.remove_unsubmitted_of(*connection);
                self.closes_may_settle();
                return Ok(false);
            }
            Input::OpenSessionWillAt {
                connection,
                client_id,
                now,
                ..
            }
            | Input::OpenSessionAt {
                connection,
                client_id,
                now,
                ..
            } => {
                // The takeover is checked again each time the open
                // is taken, a retry after a refusal included: one
                // that is blocked now waits as a pending CONNECT,
                // its barrier sent again once nothing blocks it. One
                // whose principal a reload under way touches, queued
                // before it began, waits with the CONNECTs it holds. One that
                // comes too late to take a Will back waits for it.
                let now = self.owner.time().max(*now);
                let too_late = (self.session_requests.of(*connection))
                    .and_then(|request| request.takes_back_before)
                    .is_some_and(|due| due <= now);
                if too_late
                    || self
                        .takeover_blocked_by(client_id.as_slice(), *connection)
                        .is_some()
                    || self.reload_touches(*connection)
                {
                    let open = slot.take().expect("taken above");
                    // It leaves the planned set first: closing its
                    // incumbent may drain the inputs again. The set's end,
                    // if it was its last, is kept for the step loop, which
                    // dispatches it.
                    let ended = self.lifecycle.member_disposed();
                    self.lifecycle.set_ended_again(ended);
                    self.open_blocked_again(open)?;
                    return Ok(false);
                }
                // Its clock was read by the plan that admitted it
                // (`lifecycle_plan`): the owner judges it as the choice did.
            }
            // The core knows a connection from its settings on. Those of a
            // connection gone or closing are nothing, as its open is: applied
            // after its close, they would leave a connection that nothing
            // ends.
            Input::ConnectionSettings { connection, .. } => {
                return Ok(!self.connect_ended(*connection));
            }
            Input::SessionEstablished { connection, .. } => {
                *connection = connection.filter(|g| self.peers.contains_key(g));
            }
            _ => {}
        }
        Ok(true)
    }

    /// The effect of an answer of the store that holds a reply permit, returned
    /// at the disposition of `input`.
    fn answer_with_permit(&self, input: &Input) -> Option<EffectId> {
        let (Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. }) = input
        else {
            return None;
        };
        (self.answer_permits.iter().any(|(id, _)| id == effect)).then_some(*effect)
    }

    /// Tells the core what its step on `input` may emit: the rooms of the
    /// resolutions, of the lifecycle `Persist`s and of the answers.
    fn set_rooms(&mut self, input: &Input, answer_effect: Option<EffectId>) {
        // A deadline or a lifecycle answer may ask for a resolution:
        // the core emits one only with room for its answer.
        if answer_effect.is_some() || matches!(input, Input::Deadline { .. }) {
            #[cfg(test)]
            let unbounded = RESOLUTIONS_UNBOUNDED.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let unbounded = false;
            self.owner.set_resolution_room(if unbounded {
                mqttiumd_core::owner::ResolutionRoom::UNBOUNDED
            } else {
                self.reply_pools.resolution_room()
            });
        }
        // And so may it a lifecycle `Persist`, as may the
        // other lifecycle inputs.
        if answer_effect.is_some() || Self::may_persist_lifecycle(input) {
            self.owner
                .set_persist_room(self.persist_room(answer_effect));
            // A deadline may issue a fenced end again, which joins the
            // live lifecycle without a plan: not while the cohort is
            // closed, an eligible operation of the class that does not
            // lead it waiting (ADR 0069).
            let closed = matches!(input, Input::Deadline { .. })
                && !self.lifecycle.is_empty()
                && self.lifecycle.cohort_closed(
                    &self.owner,
                    &self.lifecycle_external(),
                    self.session_now().ok(),
                    LIFECYCLE_LIMITS,
                );
            // The members of a planned set go in together: the choice was
            // made with the barrier, before the first of them.
            self.owner
                .set_lifecycle_barrier(if Self::lifecycle_input(input) {
                    LifecycleBarrier::Down
                } else if closed {
                    LifecycleBarrier::Raised
                } else if self.route_packet_holds_lifecycle() {
                    LifecycleBarrier::RouteChanges
                } else {
                    LifecycleBarrier::Down
                });
        }
        // Any of these steps may emit a business `Persist`, a resolution
        // or a Will read. The answer this step disposes of is out of its
        // lane: its room is among the free.
        self.set_owner_reply_room();
    }

    /// The code that stops the broker when the definitive refusal of the
    /// lifecycle operation `operation` settles it (`applied_other_first`).
    pub(super) fn control_refusal(&self, operation: OperationId) -> Option<&'static str> {
        match self.owner.lifecycle_action_of(operation) {
            Some(SessionAction::Detach { .. }) => Some("session_detach_rejected"),
            Some(SessionAction::Expire { .. }) => Some("session_expire_rejected"),
            // The end of a session that is still the one it
            // names: refused, it is neither done nor owed
            // again, and a successor would resume the
            // session its client ended.
            Some(SessionAction::Close { guard, .. }) if self.sessions.is_current(*guard) => {
                Some("session_close_rejected")
            }
            Some(SessionAction::EndWill { guard, .. }) if self.sessions.is_current(*guard) => {
                Some("session_will_end_rejected")
            }
            _ => None,
        }
    }

    /// What an applied step of an input outside the data plane does first
    /// (out of line): a definitive refusal that settled the current end,
    /// detach or expiry stops the broker here, before anything below can
    /// dispatch or close a connection and so drain the inputs again (a
    /// successor's open would meet the session the refusal left in place);
    /// then the page, reply and answer permits the input held return.
    #[inline(never)]
    pub(super) fn applied_other_first(&mut self, facts: &StepFacts) -> Result<(), Failure> {
        if let Some(code) = facts.control_refusal
            && let Some(operation) = facts.lifecycle_result
            && !self.owner.lifecycle_operation_is_live(operation)
        {
            return Err(Failure::plain(code));
        }
        if let Some((effect, session, again)) = facts.page {
            self.stored_reads.line.end(session, effect, again);
            self.dispose_page(effect);
        }
        if facts.reply_input && self.reply_room_waits {
            self.reply_room_returned()?;
        }
        if let Some(effect) = facts.answer_effect {
            self.dispose_answer(effect)?;
            #[cfg(test)]
            self.check_reply_permits("disposition");
        }
        Ok(())
    }

    /// The rest of an applied step of an input outside the data plane
    /// before its dispatch (out of line): whether its lifecycle answer
    /// settled the operation, read before a nested step replaces it; the
    /// CONNECTs of the client whose Will it answered; the session request an
    /// open binds; the open that awaited the settings of
    /// its connection; the maintenance, collection and finish its answer
    /// reports.
    #[inline(never)]
    pub(super) fn applied_other_then(&mut self, facts: &mut StepFacts) -> Result<(), Failure> {
        if let Some(operation) = facts.lifecycle_result {
            facts.lifecycle_settled = !self.owner.lifecycle_operation_is_live(operation);
        }
        if let Some(client) = self.owner.take_freed_client() {
            self.will_went(Some(&client));
        }
        if let Some(connection) = facts.opening {
            self.bind_session_request(connection, facts.previous_lifecycle);
        }
        if let Some(connection) = facts.settings
            && (self.peers.get(&connection)).is_some_and(|peer| peer.io.is_leaving())
        {
            self.owner.connection_leaves(connection);
        }
        // If the core had no place for the connection, it is closed instead.
        if let Some(connection) = facts.settings
            && (self.will_connects.get(connection))
                .is_some_and(|waiting| waiting.step() == Step::Settings)
            && self.owner.knows_connection(connection)
            && let Some(connect) = self.will_connects.remove(connection)
        {
            self.begin_session_open(connection, connect)?;
        }
        if facts.wakes_business && self.owner.collection_ready() {
            self.maintenance_needed = true;
        }
        if let Some(collected) = facts.collected.take() {
            self.receipt_collection_applied(collected)?;
        }
        if let Some((id, delivery)) = facts.finish {
            self.counted()
                .emit_with("core_finish_observed", || {
                    json!({
                        "operation": operation(id),
                        "details": {"delivery": delivery_text(delivery)},
                    })
                })
                .map_err(event_failure)?;
        }
        Ok(())
    }
}
