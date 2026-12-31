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
                self.sweep_unknown((now, after))?;
            }
            ControlResponse::MessageExpiryDeferred { now, after } => {
                self.sweep_deferred((now, after))?;
            }
            ControlResponse::ClockCheckpointDeferred { expected, reading } => {
                self.anchor_deferred(expected, reading)?;
            }
            ControlResponse::MessageExpiry { now, after, result } => {
                self.sweep_answered((now, after), result)?;
            }
            ControlResponse::ClockCheckpoint {
                expected,
                reading,
                result,
            } => self.anchor_written(expected, reading, result)?,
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
                && self.test_controls.hold_barrier_of == Some(*connection)
            {
                self.test_controls.hold_barrier_of = None;
                self.test_controls.held_barrier = Some(response);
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
                        if !self.sessions.holds(session) {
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
