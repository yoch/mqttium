//! What the writer answers: each result is taken once, with the permit that its
//! request reserved, and given to the owner, to a connection or to a waiter.
use super::*;

impl Runtime<'_> {
    pub(super) fn apply_control_response(
        &mut self,
        response: ControlResponse,
    ) -> Result<(), Failure> {
        match response {
            ControlResponse::WillBarrier { connection, result } => {
                let will = result?;
                // A closing connection's waiter went at its first terminal
                // decision (`abandon_pending_connect`): its answer finds
                // nothing to advance.
                #[cfg(feature = "mutants")]
                let deviated = crate::mutant::refused_input_read_selected();
                #[cfg(not(feature = "mutants"))]
                let deviated = false;
                debug_assert!(
                    deviated
                        || !self.peer_closing(connection)
                        || !self.will_connects.contains_key(&connection),
                    "a closing connection's Will waiter is still indexed"
                );
                // The incumbent is resolved again, by Client Identifier: the
                // answer may come after the barrier was sent while none
                // was there.
                let blocked = self.will_connects.get(&connection).is_some_and(|waiting| {
                    self.takeover_blocked_by(waiting.connect.client_id.as_slice(), connection)
                        .is_some()
                });
                // The store has the Will no more, and the owner may not know
                // it yet: what the client says next would pass its Will.
                let held = (self.will_connects.get(&connection))
                    .is_some_and(|waiting| self.owner.holds_will_of(&waiting.connect.client_id));
                let before = match will.filter(|_| !(held || blocked)) {
                    Some((session, state)) => self.takes_back(connection, session, state)?,
                    None => None,
                };
                if let Some(request) = self.session_requests.of_mut(connection) {
                    request.takes_back_before = before;
                }
                let pending = held || will.is_some() && before.is_none();
                // The open goes ahead of the settings if these still wait in
                // the ordinary lane: it comes behind them instead
                // (`applied_other_then`).
                let known = self.owner.knows_connection(connection);
                if let Some(waiting) = self.will_connects.get_mut(&connection) {
                    if !waiting.awaiting || waiting.answered {
                        return Err(Failure::plain("will_barrier_correlation"));
                    }
                    if !(pending || blocked || known) {
                        waiting.answered = true;
                        return Ok(());
                    }
                    waiting.awaiting = false;
                    if pending || blocked {
                        if !waiting.reported_pending {
                            self.events
                                .emit_with("will_connect_deferred", || {
                                    json!({
                                        "connection":connection.get().to_string(),
                                        "details":{"authority":"durable_will_barrier"}
                                    })
                                })
                                .map_err(event_failure)?;
                            waiting.reported_pending = true;
                        }
                        // Behind its Will, it asks again when that goes, at
                        // once if it went while the store answered
                        // (`will_went`); behind a connection, when that
                        // blocks it no longer.
                        if !pending {
                            waiting.retry_at = Some(self.pass_now.unwrap_or_else(crate::mono::now));
                        }
                    } else {
                        let waiting = self
                            .will_connects
                            .remove(&connection)
                            .expect("checked pending connect");
                        self.begin_session_open(connection, waiting.connect)?;
                    }
                }
            }
            ControlResponse::Collected {
                effect,
                collection,
                result,
                permit,
            } => {
                let reply = result?;
                if self.owner.collection_reply_is_live(effect, collection) {
                    // Its room is its permit: queued whatever the lane
                    // holds, and selected in the round.
                    self.retain_answer(
                        Input::ReceiptsCollected {
                            effect,
                            collection,
                            reply,
                        },
                        permit,
                    )?;
                } else {
                    // Discarded: its permit returns here.
                    drop(permit);
                    self.events
                        .emit(
                            "receipt_collection_result_ignored",
                            json!({
                                "command_kind": "ReceiptCollection",
                                "details": crate::writer::collection_details(collection),
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
            ControlResponse::Lifecycle {
                effect,
                operation,
                reply,
                permit,
            } => {
                #[cfg(test)]
                let reply = undecided_lifecycle_as_refused(reply);
                // Admission credit only: the owner, not the runtime, decides
                // whether an answer is current, late, a repetition or a
                // contradiction, so every answer reaches it. Each response
                // adds at most one input, in the room its permit holds.
                if let Some(credited) = self.lifecycle_inflight.get(&effect).copied() {
                    if credited != operation {
                        return Err(Failure::plain("lifecycle_result_correlation"));
                    }
                    self.lifecycle_inflight.remove(&effect);
                }
                if !matches!(reply, StoreReply::Outcome(StoreOutcome::PendingOrUnknown)) {
                    // A terminal outcome settles the operation: the credit of
                    // its `Persist` returns even if that answer is lost. The
                    // writer serves the lane in order, so the `Persist` ran
                    // before the resolution that answers here.
                    self.lifecycle_inflight
                        .retain(|_, credited| *credited != operation);
                }
                self.retain_answer(
                    Input::StoreResult {
                        effect,
                        operation,
                        reply,
                    },
                    permit,
                )?;
            }
            ControlResponse::MessageExpiryUnknown { now, after } => {
                if self.message_expiry_request != Some((now, after)) {
                    return self.ignore_message_expiry_result(now, after, "stale_unknown");
                }
                // The page may have committed: sent again, it finds
                // nothing, and under a queue bound the copies it removed
                // would stay counted. The run stops; the next start's
                // recovery counts what is queued.
                if self.owner.queue_bounded() {
                    return Err(Failure::plain("message_expiry_result_unknown"));
                }
                self.message_expiry_retry = true;
                self.message_scan_left = true;
                self.scalars_moved();
            }
            ControlResponse::MessageExpiryDeferred { now, after } => {
                if self.message_expiry_request != Some((now, after)) {
                    return self.ignore_message_expiry_result(now, after, "stale_deferred");
                }
                // Nothing was written: the same page is sent again after a
                // pause, as often as the store defers it.
                self.message_expiry_retry = true;
                let judged = self.clock_now();
                self.message_expiry_deferred
                    .defer(judged, judged + MAINTENANCE_DEFERRED);
                self.scalars_moved();
            }
            ControlResponse::ClockCheckpointDeferred { expected, reading } => {
                if self.clock_checkpoint.map(|(r, _)| r) != Some(reading)
                    || expected != self.clock_anchor
                {
                    return Err(Failure::plain("clock_checkpoint_correlation"));
                }
                // Nothing was written: submitted again after a pause.
                self.clock_checkpoint = None;
                let judged = self.clock_now();
                self.clock_checkpoint_deferred
                    .defer(judged, judged + MAINTENANCE_DEFERRED);
                self.scalars_moved();
            }
            ControlResponse::MessageExpiry { now, after, result } => {
                if self.message_expiry_request != Some((now, after))
                    || self.message_expiry_input.is_some()
                {
                    return self.ignore_message_expiry_result(now, after, "stale_known");
                }
                let sweep = result?;
                // The worker's cloneable reply may share its immutable result with
                // a duplicate. Copy only its bounded absolute removal knowledge.
                if sweep.removed.len() > mqttiumd_store_api::MESSAGE_EXPIRY_SWEEP_DELIVERIES {
                    return Err(Failure::plain("message_expiry_reply_budget"));
                }
                let removed = BoundedVec::from_slice(sweep.removed.as_slice(), sweep.removed.len())
                    .ok_or_else(|| Failure::plain("message_expiry_reply_budget"))?;
                if self.message_expiry_retry_attempts != 0 {
                    let mut details = crate::writer::message_expiry_details(now, after);
                    details["attempt"] = json!(self.message_expiry_retry_attempts);
                    details["removed"] = json!(removed.len());
                    self.events
                        .emit("message_expiry_retry_applied", json!({"details":details}))
                        .map_err(event_failure)?;
                }
                self.message_expiry_after = sweep.next;
                self.message_scan_left = sweep.next.is_some();
                self.message_expiry_scan = self.clock_now();
                self.message_expiry_request = None;
                self.message_expiry_retry = false;
                self.message_expiry_retry_attempts = 0;
                self.scalars_moved();
                if !removed.is_empty() {
                    self.message_expiry_input = Some(Input::MessagesExpired {
                        deliveries: removed,
                    });
                    self.message_expiry_refused = false;
                }
            }
            ControlResponse::ClockCheckpoint {
                expected,
                reading,
                result,
            } => {
                if self.clock_checkpoint.map(|(r, _)| r) != Some(reading)
                    || expected != self.clock_anchor
                {
                    return Err(Failure::plain("clock_checkpoint_correlation"));
                }
                self.clock_anchor = result?;
                self.clock_checkpoint = None;
                self.clock_checkpoint_deferred.set(None);
                // A command may have moved the anchor past this reading, with
                // the civil time of the anchor before: asked again then.
                let written = self.clock_anchor.reading;
                if written.ticks_since(reading).is_some() && same_civil(written, reading) {
                    self.last_clock_checkpoint = self.clock_now();
                    self.checkpoint_degraded = false;
                }
                self.events
                    .emit(
                        "session_clock_checkpoint",
                        json!({
                            "details": {
                                "logical": self.clock_anchor.logical.to_string(),
                                "tick": self.clock_anchor.reading.tick.to_string(),
                            },
                        }),
                    )
                    .map_err(event_failure)?;
            }
            ControlResponse::Wills { effect, result } => {
                let taken = self.will_reads.take();
                self.writer_pending -= usize::from(taken.is_some());
                if taken != Some(effect) {
                    return Err(Failure::plain("will_read_correlation"));
                }
                let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                let page =
                    Arc::try_unwrap(page).map_err(|_| Failure::plain("will_page_is_shared"))?;
                self.queue(Input::WillPage {
                    effect,
                    items: page.items,
                    next: page.next,
                    next_due: page.next_due,
                })?;
            }
            ControlResponse::Barrier => {
                self.control_barriers_answered = self.control_barriers_answered.saturating_add(1);
            }
            ControlResponse::Failed(failure) => return Err(failure),
            ControlResponse::Closed { .. } => {
                return Err(Failure::plain("unexpected_closed_collection"));
            }
        }
        Ok(())
    }

    fn ignore_message_expiry_result(
        &self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        code: &'static str,
    ) -> Result<(), Failure> {
        let mut details = crate::writer::message_expiry_details(now, after);
        details["code"] = json!(code);
        self.events
            .emit("message_expiry_result_ignored", json!({"details":details}))
            .map_err(event_failure)
    }

    #[inline]
    pub(super) fn writer_results(&mut self) -> Result<(), Failure> {
        if self.writer.results_pending() {
            return self.read_writer_results();
        }
        #[cfg(test)]
        {
            self.check_reply_permits("read");
            self.check_page_permits("receipt");
        }
        Ok(())
    }

    fn read_writer_results(&mut self) -> Result<(), Failure> {
        // Every answer that becomes a control input carries the permit its
        // request reserved before it was accepted (`crate::writer::permits`):
        // its room is reserved, and the answers are read as they come,
        // whatever the lane holds. The answer that releases refused inputs
        // (a receipt collection, a resolution) is never left unread behind
        // them. The administrative answers add no control input. The owner
        // retains bounded attempt correlation; no adapter history or second
        // retry loop exists. A budget per call only: another pass reads on.
        for _ in 0..crate::writer::CONTROL_QUEUE {
            let response = match self.writer.try_recv_control() {
                Ok(reply) => {
                    self.progress = self.progress.wrapping_add(1);
                    reply
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(Failure::plain("writer_control_disconnected"));
                }
            };
            #[cfg(test)]
            if let ControlResponse::WillBarrier { connection, .. } = &response
                && self.hold_barrier_of == Some(*connection)
            {
                self.hold_barrier_of = None;
                self.held_barrier = Some(response);
                continue;
            }
            self.apply_control_response(response)?;
        }
        #[cfg(test)]
        self.check_reply_permits("read");
        let writer_budget = WRITER_INPUTS.saturating_sub(self.inputs.of_writer());
        let mut responses = std::mem::take(&mut self.scratch_responses);
        responses.clear();
        let drain_res = self.writer.drain_responses(&mut responses, writer_budget);
        if matches!(drain_res, Err(TryRecvError::Disconnected)) {
            self.scratch_responses = responses;
            return Err(Failure::plain("writer_disconnected"));
        }
        let apply_res = (|| -> Result<(), Failure> {
            for response in responses.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                match response {
                    Response::Store {
                        effect,
                        operation,
                        reply,
                        targets,
                    } => {
                        let removed = self.inflight.remove(&effect);
                        self.writer_pending -= usize::from(removed.is_some());
                        if removed != Some(operation) {
                            return Err(Failure::plain("uncorrelated_store_result"));
                        }
                        #[cfg(feature = "test-hooks")]
                        if matches!(
                            reply,
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryConsumed { .. }
                            ))
                        ) {
                            self.last_consume_result = Some((effect, operation, reply));
                        }
                        #[cfg(feature = "test-hooks")]
                        if let StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished { delivery, .. }
                            | CommitFacts::DeliveryConsumed { delivery, .. },
                        )) = reply
                        {
                            self.work_cache.remove(&delivery);
                        }
                        #[cfg(feature = "test-hooks")]
                        if matches!(
                            reply,
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::DeliveryFinished { .. }
                            ))
                        ) {
                            self.last_finish_result = Some((effect, operation, reply));
                        }
                        self.queue(Input::StoreResult {
                            effect,
                            operation,
                            reply,
                        })?;
                        if matches!(
                            reply,
                            StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::PublicationAdmitted { .. }
                                    | CommitFacts::RetainedQos0Stored { .. }
                                    | CommitFacts::SubscriptionsChanged { .. }
                            ))
                        ) {
                            for target in targets {
                                self.notify_work(target)?;
                            }
                        }
                    }
                    Response::Work {
                        effect,
                        session,
                        result,
                    } => {
                        #[cfg(feature = "test-hooks")]
                        if result.is_ok()
                            && self
                                .hooks
                                .directory
                                .as_ref()
                                .is_some_and(|d| d.join("hold-work-pages").exists())
                        {
                            if self.deferred_work.len() >= IN_FLIGHT {
                                return Err(Failure::plain("held_work_budget"));
                            }
                            self.deferred_work.push_back(Response::Work {
                                effect,
                                session,
                                result,
                            });
                            self.events
                                .emit(
                                    "work_page_held",
                                    json!({
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": effect_text(effect),
                                        },
                                    }),
                                )
                                .map_err(event_failure)?;
                            continue;
                        }
                        let removed = self.work_reads.remove(&effect);
                        if removed != Some(session) {
                            return Err(Failure::plain("uncorrelated_work_page"));
                        }
                        // The page holds the permit its read took.
                        if let Some(permit) = self.page_permits.get_mut(&effect) {
                            permit.advance(crate::writer::permits::Stage::Input);
                        }
                        let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
                        self.session_cardinality_dirty = true;
                        if !self.session_ids.contains(&session) {
                            self.dispose_page(effect);
                            self.counted()
                                .emit(
                                    "work_page_ignored",
                                    json!({
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": effect_text(effect),
                                            "code": "retired_session",
                                        },
                                    }),
                                )
                                .map_err(event_failure)?;
                            continue;
                        }
                        #[cfg(feature = "test-hooks")]
                        for item in page.items.as_slice() {
                            if self.work_cache.len() >= self.limits.capacities().delivery_rows()
                                && !self.work_cache.contains_key(&item.delivery)
                            {
                                return Err(Failure::plain("work_cache_budget"));
                            }
                            self.work_cache.insert(item.delivery, item.clone());
                        }
                        self.queue(Input::WorkPage {
                            effect,
                            session,
                            items: page.items,
                            next: page.next,
                            left_out: page.left_out,
                            frontier: page.frontier,
                            read_rev: page.read_rev,
                        })?;
                    }
                    Response::Session { .. } => {
                        // Product CONNECTs exclusively use the receipted owner path.
                        return Err(Failure::plain("unexpected_admin_session_result"));
                    }
                    Response::PolicyReconcileDone {
                        generation, result, ..
                    } => {
                        self.reconcile_page_done(generation, result)?;
                    }
                    Response::Recovery(_) | Response::QueuedCounts(_) | Response::Stopped => {
                        return Err(Failure::plain("unexpected_writer_result"));
                    }
                }
            }
            Ok(())
        })();
        self.scratch_responses = responses;
        #[cfg(test)]
        if apply_res.is_ok() {
            self.check_page_permits("receipt");
        }
        apply_res
    }
}
