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
                        || !self.will_connects.contains(connection),
                    "a closing connection's Will waiter is still indexed"
                );
                // The incumbent is resolved again, by Client Identifier: the
                // answer may come after the barrier was sent while none
                // was there.
                let blocked = self.will_connects.get(connection).is_some_and(|waiting| {
                    self.takeover_blocked_by(waiting.connect.client_id.as_slice(), connection)
                        .is_some()
                });
                // The store has the Will no more, and the owner may not know
                // it yet: what the client says next would pass its Will.
                let held = (self.will_connects.get(connection))
                    .is_some_and(|waiting| self.owner.holds_will_of(&waiting.connect.client_id));
                let before = match will.filter(|_| !(held || blocked)) {
                    Some((session, state)) => self.takes_back(connection, session, state)?,
                    None => None,
                };
                if let Some(request) = self.session_requests.of_mut(connection) {
                    request.takes_back_before = before;
                }
                let held = held || will.is_some() && before.is_none();
                self.will_answered(connection, held, blocked)?;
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
        let applied = responses.drain(..).try_for_each(|response| {
            self.progress = self.progress.wrapping_add(1);
            self.apply_response(response)
        });
        self.scratch_responses = responses;
        #[cfg(test)]
        if applied.is_ok() {
            self.check_page_permits("receipt");
        }
        applied
    }

    #[inline]
    fn apply_response(&mut self, response: Response) -> Result<(), Failure> {
        match response {
            Response::Store {
                effect,
                operation,
                reply,
                targets,
            } => self.store_answered(effect, operation, reply, targets),
            Response::Work {
                effect,
                session,
                result,
            } => {
                #[cfg(feature = "test-hooks")]
                let Some(result) = self.holds_work_page(effect, session, result)? else {
                    return Ok(());
                };
                self.work_page(effect, session, result)
            }
            Response::PolicyReconcileDone {
                generation, result, ..
            } => self.reconcile_page_done(generation, result),
            // Product CONNECTs exclusively use the receipted owner path.
            Response::Session { .. } => Err(Failure::plain("unexpected_admin_session_result")),
            Response::Recovery(_) | Response::QueuedCounts(_) | Response::Stopped => {
                Err(Failure::plain("unexpected_writer_result"))
            }
        }
    }

    /// The store has answered the command of `effect`: the core has the answer,
    /// and the sessions that it has `targets` for have work.
    #[inline]
    fn store_answered(
        &mut self,
        effect: EffectId,
        operation: OperationId,
        reply: StoreReply,
        targets: Vec<SessionId>,
    ) -> Result<(), Failure> {
        let removed = self.inflight.remove(&effect);
        self.writer_pending -= usize::from(removed.is_some());
        if removed != Some(operation) {
            return Err(Failure::plain("uncorrelated_store_result"));
        }
        #[cfg(feature = "test-hooks")]
        if let StoreReply::Outcome(StoreOutcome::Committed(commit)) = &reply {
            let held = &mut self.held_for_hooks;
            match commit {
                CommitFacts::DeliveryConsumed { .. } => {
                    held.last_consume_result = Some((effect, operation, reply));
                }
                CommitFacts::DeliveryFinished { .. } => {
                    held.last_finish_result = Some((effect, operation, reply));
                }
                _ => {}
            }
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
        Ok(())
    }
}
