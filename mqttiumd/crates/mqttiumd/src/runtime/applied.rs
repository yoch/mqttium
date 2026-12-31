//! What the core applied of an answer of the store on a session, told to its
//! connection, its timers and its counts.
use super::*;

#[derive(Clone)]
pub(super) struct AppliedSessionChange {
    pub(super) operation: OperationId,
    pub(super) connection: Option<ConnectionGeneration>,
    pub(super) client_id: mqttiumd_contract::packet::SharedBytes,
    pub(super) change: SessionChange,
}

impl Runtime<'_> {
    /// Apply the adapter responsibility before any following network effect
    /// can leave the outbox. The pure owner has already applied this exact
    /// known result; its non-reused operation also fences copied old effects.
    pub(super) fn session_changed(
        &mut self,
        accepted: AppliedSessionChange,
    ) -> Result<(), Failure> {
        let AppliedSessionChange {
            operation: changed_by,
            connection,
            client_id,
            change,
        } = accepted;
        #[cfg(test)]
        if SUPPRESS_CLOSED_SESSION_CHANGE.with(std::cell::Cell::get)
            && connection.is_some_and(|generation| !self.peers.contains_key(&generation))
        {
            return Ok(());
        }
        match self.session_changes.take(changed_by) {
            Order::Next => {}
            Order::Foreign => return Err(Failure::plain("lifecycle_origin_mismatch")),
            Order::Repeated => {
                return self
                    .events
                    .emit(
                        "session_change_ignored",
                        json!({
                            "operation": operation(changed_by),
                            "details": {"code": "stale_lifecycle_result"},
                        }),
                    )
                    .map_err(event_failure);
            }
        }
        #[cfg(feature = "test-hooks")]
        if self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|dir| consume_control(&dir.join("capture-next-session-change")))
        {
            let copied = AppliedSessionChange {
                operation: changed_by,
                connection,
                client_id: client_id.clone(),
                change,
            };
            self.events
                .emit("session_change_copied", copied.fields())
                .map_err(event_failure)?;
            self.held_for_hooks.copied_session_change = Some(copied);
        }
        match change {
            SessionChange::Opened {
                session,
                revision,
                session_present,
                expiry,
                retired,
                ..
            } => {
                self.sessions.bindings_may_move();
                self.reload_session_opened(session);
                if let Some(old) = retired {
                    self.retire_session(old, &client_id)?;
                }
                if self.sessions.len() >= self.limits.capacities().sessions()
                    && !self.sessions.contains_key(client_id.as_slice())
                {
                    return Err(Failure::plain("session_cache_budget"));
                }
                self.sessions.insert(
                    client_id.clone(),
                    Session {
                        id: session,
                        revision,
                        client: client_id.clone(),
                        present: session_present,
                        expiry,
                        opened_by: Some(changed_by),
                        detached: None,
                    },
                );
                let origin = self.origin();
                if let Some(generation) = connection {
                    // The incumbent of the session from this commit on.
                    self.incumbents.insert(session, generation);
                    // Sealed while its open was outstanding: its record
                    // learns its session, and its close the intent fixed
                    // at the seal.
                    let sealed = self
                        .closing_generations
                        .get_mut(&generation)
                        .map(|closing| {
                            closing.session = Some(session);
                            closing.opening = false;
                            closing.close_intent
                        });
                    let close_intent = sealed.flatten().or_else(|| {
                        self.session_requests
                            .of(generation)
                            .and_then(|pending| pending.close_intent)
                    });
                    self.session_requests.remove_of(generation);
                    if let Some(peer) = self.peers.get_mut(&generation) {
                        if peer.session.is_some_and(|original| original != session)
                            || peer
                                .opened_by(origin)
                                .is_some_and(|original| original != changed_by)
                        {
                            return Err(Failure::plain("transport_session_rebound"));
                        }
                        peer.session = Some(session);
                        peer.set_opened_by(changed_by, origin);
                        peer.connected = true;
                        // Before its CONNACK, which waits for this.
                        if let Some(size) = self.owner.runs_exchanges(generation) {
                            let version = peer.version.unwrap_or_default();
                            peer.io.run_exchanges(version, size);
                        }
                        peer.io.open_input(peer.arrived.open());
                        // The ordered CONNACK, not cache installation, releases
                        // the bounded pre-CONNACK ingress gate.
                        peer.pending = true;
                        // The client's DISCONNECT, read while the session
                        // opened, latched the facts of the close already.
                        if let Some(intent) = close_intent {
                            self.latch_close_facts(
                                generation,
                                "client_disconnect",
                                Some((
                                    intent.explicit.then_some(intent.expiry),
                                    intent.will,
                                    intent.observed_at,
                                )),
                            )?;
                        }
                    } else {
                        if let Some(intent) = close_intent.or_else(|| {
                            (expiry == SessionExpiry::OnDisconnect).then_some(CloseIntent {
                                expiry,
                                observed_at: 0,
                                explicit: false,
                                will: None,
                            })
                        }) && let Some(input) =
                            Self::closure_input(session, generation, Some(changed_by), intent)
                            && !self.left_to_the_next_start(&input, expiry)
                        {
                            if let Some(closing) = self.closing_generations.get_mut(&generation) {
                                closing.intent_queued =
                                    Self::intent_gates_successor(&input, expiry);
                            }
                            self.queue(input)?;
                        }
                        self.queue(Input::ConnectionClosed {
                            connection: generation,
                        })?;
                    }
                }
                self.forget_expiry(session);

                crate::events::lifecycle::session_established(
                    &self.events,
                    connection,
                    changed_by,
                    session,
                    session_present,
                    expiry,
                )
                .map_err(event_failure)?;
                self.rearm_ready_work(session, true);
            }
            SessionChange::Closed { session, .. } => {
                let timer = self.session_deadlines.timers().get(&session);
                if let Some(deadline) = timer.and_then(|timer| timer.detached.deadline)
                    && self.session_now()? >= deadline
                {
                    self.sys.counts.expired += 1;
                }
                self.retire_session(session, &client_id)?;
            }
            SessionChange::Detached {
                session,
                expiry,
                detached,
            } => {
                let opened_by = self
                    .sessions
                    .detach(client_id.as_slice(), session, expiry, detached)
                    .ok_or_else(|| Failure::plain("detached_session_missing"))?
                    .opened_by;
                if detached.deadline.is_some() {
                    self.session_deadlines.hold(
                        session,
                        ExpiryTimer {
                            guard: SessionGuard { session, opened_by },
                            detached,
                            queued: false,
                        },
                    );
                } else {
                    self.forget_expiry(session);
                }
            }
        }
        self.session_changes.applied(changed_by, &self.owner);
        // No ClientID or payload bytes enter bounded lifecycle diagnostics.
        crate::events::lifecycle::session_changed(&self.events, connection, changed_by, &change)
            .map_err(event_failure)?;
        self.session_cardinality_dirty = true;
        self.emit_session_cardinality()
    }

    pub(super) fn emit_session_cardinality(&mut self) -> Result<(), Failure> {
        if !self.session_cardinality_dirty {
            return Ok(());
        }
        if !self.events.records("session_cardinality") {
            // Computed for the audit record only.
            self.session_cardinality_dirty = false;
            return Ok(());
        }
        let owner = self.owner.session_status();
        // One flag per work turn, those refused and set aside included:
        // the record counts the turns of the lane.
        let turn = |input: &Input| matches!(input, Input::WorkAvailable { .. });
        let aside = self.inputs.aside().iter().filter(|(i, _)| turn(i)).count();
        let ready = self.queued_work_sessions.len().saturating_sub(aside);
        #[cfg(test)]
        assert!(
            KEEP_WORK_FLAG_AFTER_POP.with(std::cell::Cell::get)
                || ready == self.inputs.iter().filter(|input| turn(input)).count(),
            "a work turn and its flag disagree"
        );
        let values = [
            self.sessions.len(),
            owner.sessions,
            owner.bindings,
            self.stored_reads.in_flight.len(),
            ready,
            self.owner.emitted_deliveries(),
            self.session_requests.len()
                + self.lifecycle_inflight.len()
                + self.closing_inputs.len()
                + self.lifecycle.closes_waiting()
                + usize::from(owner.lifecycle_pending),
            owner.closed_generations,
            owner.retired_flights,
            owner.inbound,
            owner.outgoing,
            self.frames.len(),
            self.timers.len(),
        ];
        self.session_cardinality_dirty = false;
        if self.last_session_cardinality == Some(values) {
            return Ok(());
        }
        self.last_session_cardinality = Some(values);
        self.events
            .emit(
                "session_cardinality",
                json!({
                    "details": {
                        "session_cache": values[0],
                        "owner_sessions": values[1],
                        "owner_bindings": values[2],
                        "work_requests": values[3],
                        "work_ready": values[4],
                        "emit_registrations": values[5],
                        "lifecycle_requests": values[6],
                        "closed_generations": values[7],
                        "retired_flights": values[8],
                        "owner_inbound": values[9],
                        "owner_outgoing": values[10],
                        "frames": values[11],
                        "timers": values[12],
                    },
                }),
            )
            .map_err(event_failure)
    }

    /// What an applied step of an input outside the data plane does after
    /// its dispatch, for the few that have something to do: its lifecycle
    /// answer applied, the opens parked aside for the lifecycle taken back,
    /// the Wills moved on.
    #[inline]
    pub(super) fn other_input_settled(
        &mut self,
        facts: &StepFacts,
        absorbed: bool,
    ) -> Result<(), Failure> {
        if let Some(operation) = facts.lifecycle_result {
            self.lifecycle_result_applied(operation, facts.lifecycle_settled);
        }
        // Only a transition the owner applied moves the Wills on.
        if facts.will_progress && !absorbed {
            // A committed Will's step names the sessions it stored a
            // delivery for (`last_inline_ready_target`), woken below.
            self.continue_will_discovery()?;
        }
        Ok(())
    }

    /// An applied receipt collection: more maintenance when it asks for
    /// it, then its journal line (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn receipt_collection_applied(
        &mut self,
        (collection, closure, removed, retained, more): (
            ReceiptCollection,
            ReceiptClosure,
            u16,
            u64,
            bool,
        ),
    ) -> Result<(), Failure> {
        if more || self.owner.collection_due() {
            self.maintenance_needed = true;
        }
        self.events
            .emit_with("receipt_collection_applied", || {
                let mut details = crate::writer::collection_details(collection);
                crate::writer::returned_closure_details(&mut details, closure);
                details["removed"] = json!(removed);
                details["retained"] = json!(retained.to_string());
                details["more"] = json!(more);
                json!({"command_kind":"ReceiptCollection","details":details})
            })
            .map_err(event_failure)
    }

    /// The will the owner defers changed (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn will_deferred_changed(
        &mut self,
        deferred: Option<(OperationId, mqttiumd_core::owner::WillDeferredReason)>,
    ) -> Result<(), Failure> {
        if let Some((id, reason)) = deferred {
            let code = match reason {
                mqttiumd_core::owner::WillDeferredReason::Fanout => "fanout_capacity",
                mqttiumd_core::owner::WillDeferredReason::ReceiptCapacity => "receipt_capacity",
                mqttiumd_core::owner::WillDeferredReason::StoreRefusal => "store_refusal",
            };
            self.events
                .emit(
                    "will_deferred",
                    json!({
                        "operation": operation(id),
                        "details": {"code": code, "durable_intention_preserved": true},
                    }),
                )
                .map_err(event_failure)?;
        }
        self.last_will_deferred = deferred;
        Ok(())
    }

    /// The pending request of an opening connection learns the lifecycle
    /// operation its input started (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn bind_session_request(
        &mut self,
        connection: ConnectionGeneration,
        previous_lifecycle: Option<OperationId>,
    ) {
        if let Some(operation) = self.owner.lifecycle_op_for_connection(connection)
            && previous_lifecycle != Some(operation)
        {
            self.session_requests.submitted(connection, operation);
        }
    }

    /// The result of a lifecycle operation was applied (cold). `settled`:
    /// the step that applied it left the operation no longer live, as read
    /// right after that step.
    #[cold]
    #[inline(never)]
    fn lifecycle_result_applied(&mut self, operation: OperationId, settled: bool) {
        if settled {
            if let Some(generation) = self.session_requests.remove_submitted(operation) {
                self.resolve_sealed_open(generation);
            }
            #[cfg(test)]
            {
                self.session_requests.check_consistent();
                for (generation, closing) in &self.closing_generations {
                    assert!(
                        !closing.opening || self.session_requests.of(*generation).is_some(),
                        "the sealed {generation:?} waits for an open already resolved"
                    );
                }
            }
        }
    }

    /// A step that moved the wills on asks for the next page (cold). With
    /// no room in the control lane the read stays owed, and
    /// `discover_work_at` asks for it.
    #[cold]
    #[inline(never)]
    pub(super) fn continue_will_discovery(&mut self) -> Result<(), Failure> {
        if self.will_discovery_startable() && self.control_room() != 0 && !self.will_read_asked() {
            self.queue(Input::DiscoverWills)?;
        }
        Ok(())
    }
}
