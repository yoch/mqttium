//! How a store answers one request.

use super::*;

impl Service {
    pub(super) fn business(&mut self, request: Request) -> Response {
        match request {
            Request::Stop => Response::Stopped,
            Request::Recovery(cursor) => {
                #[cfg(test)]
                before_startup_answer(StartupAnswer::Recovery);
                Response::Recovery(self.store.recover(cursor, 64))
            }
            Request::QueuedCounts => {
                #[cfg(test)]
                before_startup_answer(StartupAnswer::QueuedCounts);
                Response::QueuedCounts(self.store.queued_counts())
            }
            Request::Session { request, client } => Response::Session {
                request,
                result: session(&mut self.store, client),
            },
            Request::Effect(effect) => {
                let (effect, work) = effect.into_parts();
                self.effect(effect, work)
            }
            Request::PolicyReconcile(reconcile) => {
                #[cfg(test)]
                before_startup_answer(StartupAnswer::PolicyReconcile);
                let result = self.reconcile(&reconcile);
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| {
                    trace_page_run(&self.store, &reconcile, result.as_ref())
                });
                Response::PolicyReconcileDone {
                    generation: reconcile.generation,
                    closed_sessions: 0,
                    result,
                }
            }
        }
    }

    /// Installs the policy of a reload, and purges a page of what it no
    /// longer lets be read.
    fn reconcile(&mut self, reconcile: &PolicyReconcile) -> Result<PolicyPurgePage, ReadError> {
        self.store.set_access_policy(reconcile.policy.clone());
        if matches!(&reconcile.scope, PurgeScope::Principals(principals) if principals.is_empty()) {
            #[cfg(test)]
            if reconcile.defer {
                return Err(ReadError::Unavailable);
            }
            return Ok(PolicyPurgePage::default());
        }
        // The fence goes up before the page runs: a page deferred or
        // failed leaves it up until the last page is answered.
        #[cfg(test)]
        let fenced = !(reconcile.defer
            && WRITER_MUTANT.with(std::cell::Cell::get) == Some(WriterMutant::NoFenceOnDeferral));
        #[cfg(not(test))]
        let fenced = true;
        if fenced {
            self.store.begin_policy_purge();
        }
        #[cfg(test)]
        if reconcile.defer {
            return Err(ReadError::Unavailable);
        }
        #[cfg(test)]
        let page_rows = reconcile.page_rows.unwrap_or(POLICY_PURGE_PAGE_ROWS);
        #[cfg(not(test))]
        let page_rows = POLICY_PURGE_PAGE_ROWS;
        self.store.purge_unreadable(
            reconcile.policy.as_ref(),
            &reconcile.scope,
            reconcile.after,
            page_rows,
        )
    }

    pub(super) fn effect(&mut self, effect: EffectId, work: Effect) -> Response {
        match work {
            Effect::Persist { command } => {
                let (operation, targets) =
                    (command.recipe.operation(), targets_of(command.recipe.get()));
                Response::Store {
                    effect,
                    operation,
                    reply: self.persist(&command),
                    targets,
                }
            }
            Effect::ResolveAndFence { operation } => Response::Store {
                effect,
                operation,
                reply: self.resolve(operation),
                targets: Vec::new(),
            },
            Effect::LoadWork {
                session,
                after,
                until,
                limit,
                bytes,
            } => {
                #[cfg(feature = "test-hooks")]
                let read = self.before_read(effect, session);
                #[cfg(not(feature = "test-hooks"))]
                let read = true;
                let result = if read {
                    self.store
                        .read_work_within(session, after, until, limit as usize, bytes)
                } else {
                    Err(ReadError::Unavailable)
                };
                Response::Work {
                    effect,
                    session,
                    result,
                }
            }
            _ => {
                self.teller.stop();
                Response::Stopped
            }
        }
    }

    /// Commits one command alone.
    fn persist(&mut self, command: &mqttiumd_contract::command::Command) -> StoreReply {
        let recipe = command.recipe.get();
        let (operation, kind) = (recipe.operation(), CommandKind::of(recipe));
        #[cfg(feature = "test-hooks")]
        {
            let teller = self.teller.clone();
            self.store.set_write_hook(Some(Box::new(move |at| {
                teller.pause_in_the_log(at, kind, operation);
            })));
            self.capture(command);
            if matches!(self.store, StoreBackend::Volatile { .. }) {
                self.teller.pause_before_memory(recipe);
            }
        }
        let applied = self.store.apply(command);
        #[cfg(feature = "test-hooks")]
        self.store.set_write_hook(None);
        self.teller.applied(recipe, &applied);
        #[cfg(feature = "test-hooks")]
        if applied.committed_now() {
            self.teller.pause_committed(kind, operation);
        }
        self.teller.result(recipe, &applied);
        self.record_outcome((operation, kind), || Adds::of(recipe), &applied, false);
        let reply = applied.reply();
        #[cfg(feature = "test-hooks")]
        let reply = {
            let kept = if applied.committed_now() {
                self.drop_answer(kind, operation, reply)
            } else {
                reply
            };
            let kept = self.hold_answer(kind, operation, kept);
            if applied.unknown_cause().is_none() && kept == UNDECIDED {
                self.teller.undecided(operation, kind, WITHHELD, false);
            }
            kept
        };
        reply
    }

    /// What became of a command whose answer was undecided. It does not
    /// happen after this answer.
    fn resolve(&mut self, id: OperationId) -> StoreReply {
        let kind = CommandKind::Resolve;
        let reply = StoreReply::Outcome(self.store.resolve_and_fence(id).outcome);
        #[cfg(test)]
        let reply = store_fault_resolution(id, reply);
        if reply == UNDECIDED {
            let cause = UndecidedCause::Unresolved;
            self.teller.undecided(id, kind, cause, false);
        }
        #[cfg(feature = "test-hooks")]
        let reply = {
            let kept = self.hold_answer(kind, id, reply);
            if reply != UNDECIDED && kept == UNDECIDED {
                self.teller.undecided(id, kind, WITHHELD, false);
            }
            kept
        };
        self.teller.tell("store_resolved", || {
            json!({
                "operation": operation(id),
                "details": {"outcome": outcome_name(reply).to_ascii_lowercase()},
            })
        });
        reply
    }

    pub(super) fn control(&mut self, request: ControlRequest) -> ControlResponse {
        match request {
            ControlRequest::WillBarrier { connection, client } => ControlResponse::WillBarrier {
                connection,
                result: self
                    .store
                    .read_will_of(client.as_slice())
                    .map(|will| will.map(|will| (will.session, will.state)))
                    .map_err(|error| Failure::read(error, ReadPhase::Lookup)),
            },
            ControlRequest::MessageExpiry { now, after, limit } => {
                self.expire_messages(now, after, limit)
            }
            ControlRequest::ClockCheckpoint { expected, reading } => {
                self.checkpoint_clock(expected, reading)
            }
            ControlRequest::Lifecycle(effect, permit) => self.lifecycle(effect, permit),
            ControlRequest::Wills {
                effect,
                after,
                limit,
                now,
            } => ControlResponse::Wills {
                effect,
                result: self
                    .store
                    .read_wills(after, now, limit as usize, ReadBudget::WILLS)
                    .map(Arc::new),
            },
            ControlRequest::Barrier => ControlResponse::Barrier,
            ControlRequest::Closed(collection) => {
                #[cfg(test)]
                before_startup_answer(StartupAnswer::ClosedCollection);
                ControlResponse::Closed {
                    collection,
                    result: self
                        .store
                        .collect_closed_receipts(collection)
                        .map_err(|e| Failure::read(e, ReadPhase::Maintenance)),
                }
            }
            ControlRequest::Collect {
                effect,
                collection,
                permit,
            } => self.collect(effect, collection, permit),
        }
    }

    /// Removes a page of the messages whose expiry has passed at `now`. The store
    /// says where the first of them stands: the messages that have not expired
    /// may be many, and a sweep does not read them.
    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> ControlResponse {
        #[cfg(feature = "test-hooks")]
        let point = move |point: &'static str| {
            json!({
                "point": point,
                "command_kind": "MessageExpiry",
                "details": message_expiry_details(now, after),
            })
        };
        #[cfg(feature = "test-hooks")]
        {
            const PREPARED: &str = "message.expire.prepared";
            let teller = self.teller.clone();
            self.store.set_write_hook(Some(Box::new(move |at| {
                if at == LogWritePoint::BeforeAppend {
                    teller.pause(PREPARED, point(PREPARED));
                }
            })));
        }
        let from = match after {
            Some(ExpiryCursor::WithinPublication(_)) => after,
            _ => self.store.first_expired(now),
        };
        let result = match from {
            Some(_) => self.store.expire_messages(now, from, limit),
            None => Ok(mqttiumd_store_api::MessageExpirySweep::default()),
        };
        #[cfg(feature = "test-hooks")]
        self.store.set_write_hook(None);
        let sweep = match result {
            Ok(mut sweep) => {
                if !matches!(sweep.next, Some(ExpiryCursor::WithinPublication(_))) {
                    sweep.next = self.store.first_expired(now);
                    sweep.more = sweep.next.is_some();
                }
                sweep
            }
            Err(ReadError::Unavailable) => {
                return ControlResponse::MessageExpiryDeferred { now, after };
            }
            Err(error) => {
                return ControlResponse::MessageExpiry {
                    now,
                    after,
                    result: Err(Failure::read(error, ReadPhase::Maintenance)),
                };
            }
        };
        let removed = sweep.removed.len();
        if removed != 0 || sweep.retained_removed > 0 {
            #[cfg(feature = "test-hooks")]
            {
                const COMMITTED: &str = "message.expire.committed";
                self.teller.pause(COMMITTED, point(COMMITTED));
            }
            for removed in sweep.removed.as_slice() {
                let publication = removed.delivery.publication;
                self.teller.tell("message_expiry_removed", || {
                    json!({
                        "details": {
                            "source": "durable_commit",
                            "publication": format!("{}/{}/{}/{}",publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                            "index": removed.delivery.index,
                            "target": removed.target.get().to_string(),
                        },
                    })
                });
            }
            self.teller.tell("message_expiry_sweep", || {
                json!({
                    "details": {
                        "source": "durable_commit",
                        "logical": now.logical.to_string(),
                        "removed": removed,
                        "retained_removed": sweep.retained_removed,
                        "more": sweep.more,
                    },
                })
            });
        }
        #[cfg(feature = "test-hooks")]
        if self.teller.hooks.takes("drop-next-message-expire-result") {
            self.teller.tell(
                "message_expiry_result_dropped",
                || json!({"details":message_expiry_details(now, after)}),
            );
            return ControlResponse::MessageExpiryUnknown { now, after };
        }
        ControlResponse::MessageExpiry {
            now,
            after,
            result: Ok(Arc::new(sweep)),
        }
    }

    /// Writes how far the clock of the sessions went.
    fn checkpoint_clock(
        &mut self,
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    ) -> ControlResponse {
        let result = match self.store.checkpoint_session_clock(Some(expected), reading) {
            Ok(anchor) => {
                self.teller.tell("session_clock_checkpoint", || {
                    json!({"details": {
                        "logical": anchor.logical.to_string(),
                        "tick": anchor.reading.tick.to_string(),
                        "same_domain": expected.reading.domain == anchor.reading.domain,
                        "source": "maintenance_commit",
                    }})
                });
                Ok(anchor)
            }
            Err(ReadError::Unavailable) => {
                return ControlResponse::ClockCheckpointDeferred { expected, reading };
            }
            Err(error) => Err(Failure::read(error, ReadPhase::Maintenance)),
        };
        ControlResponse::ClockCheckpoint {
            expected,
            reading,
            result,
        }
    }

    /// Serves a session command that no group takes, or a resolution.
    fn lifecycle(&mut self, effect: OwnedEffect, mut permit: ReplyPermit) -> ControlResponse {
        #[cfg(feature = "test-hooks")]
        if matches!(effect.effect(), Effect::ResolveAndFence { .. }) {
            self.teller.hooks.hold_lifecycle_resolve();
        }
        #[cfg(feature = "test-hooks")]
        let failed = fail_lifecycle_medium(&mut self.store, &self.teller.hooks, effect.effect());
        #[cfg(feature = "model-trace")]
        let traced = trace_lifecycle_request(&self.store, effect.effect());
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| match traced {
            Some(TracedLifecycle::Persist(operation, open)) => {
                Some(trace_group_taken(std::iter::once((operation, open))))
            }
            _ => None,
        });
        let (effect, work) = effect.into_parts();
        #[cfg(test)]
        let mut lost = false;
        let (operation, reply) = match work {
            Effect::Persist { command } => {
                #[cfg(test)]
                {
                    lost = lost_open_answer(command.recipe.get());
                }
                (command.recipe.operation(), self.persist(&command))
            }
            Effect::ResolveAndFence { operation } => (operation, self.resolve(operation)),
            _ => {
                self.teller.stop();
                return ControlResponse::Failed(Failure::plain("invalid_lifecycle_control"));
            }
        };
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_lifecycle_served(&self.store, traced, reply));
        #[cfg(feature = "test-hooks")]
        if failed && let StoreBackend::Log(log) = &mut self.store {
            log.set_durability(mqttiumd_store_api::Durability::Available);
        }
        #[cfg(test)]
        let reply = if lost { UNDECIDED } else { reply };
        permit.advance(Stage::Reply);
        ControlResponse::Lifecycle {
            effect,
            operation,
            reply,
            permit,
        }
    }

    /// Removes a page of the receipts that no command needs any more.
    fn collect(
        &mut self,
        effect: EffectId,
        collection: ReceiptCollection,
        mut permit: ReplyPermit,
    ) -> ControlResponse {
        #[cfg(test)]
        before_startup_answer(StartupAnswer::ReceiptRegistration);
        #[cfg(not(feature = "test-hooks"))]
        let effective = collection;
        #[cfg(feature = "test-hooks")]
        let effective = self.before_collection(collection);
        let result = self
            .store
            .collect_receipts(effective)
            .map_err(|e| Failure::read(e, ReadPhase::Maintenance));
        #[cfg(feature = "test-hooks")]
        self.store.set_write_hook(None);
        self.teller.tell("receipt_collection_result", || {
            json!({
                "command_kind": "ReceiptCollection",
                "details": collection_result_details(effective, collection, effect, &result),
            })
        });
        #[cfg(feature = "test-hooks")]
        let result = if matches!(result, Ok(ReceiptCollectionReply::Applied { .. }))
            && self.teller.hooks.takes("drop-next-close-result")
        {
            self.teller.tell("receipt_collection_result_dropped", || {
                json!({
                    "command_kind": "ReceiptCollection",
                    "details": collection_result_details(effective, collection, effect, &result),
                })
            });
            Ok(ReceiptCollectionReply::PendingOrUnknown)
        } else {
            result
        };
        permit.advance(Stage::Reply);
        ControlResponse::Collected {
            effect,
            collection,
            result,
            permit,
        }
    }
}

/// The targets of a publication, one by one: none for another command, nor for
/// one to more receivers (`Recipe::wide`).
fn publication_targets(recipe: &Recipe) -> &[Target] {
    match recipe.inner_publication() {
        Recipe::WillPublication(a) => a.targets.as_slice(),
        recipe => match (recipe.admission(), recipe.retained_qos0()) {
            (Some(a), _) => a.targets.as_slice(),
            (None, Some(a)) => a.targets.as_slice(),
            (None, None) => &[],
        },
    }
}

/// Whether [`push_targets_of`] can push a session for `recipe`: one that names
/// no target, or claims for all of them, needs no clone of its recipe after the
/// store took it.
pub(super) fn has_targets(recipe: &Recipe) -> bool {
    recipe.wide().is_some() || recipe.claims().len() < publication_targets(recipe).len()
}

/// The sessions a committed command may have given work to.
#[inline]
pub(super) fn push_targets_of(recipe: &Recipe, out: &mut Vec<SessionId>) {
    if let Some(wide) = recipe.wide() {
        out.extend(wide.message().targets.iter().map(|target| target.session));
        return;
    }
    // The claims are in the order of the targets.
    let mut claims = recipe.claims().iter().peekable();
    for (index, target) in publication_targets(recipe).iter().enumerate() {
        let claimed = |claim: &&InlineClaim| usize::from(claim.target_index) == index;
        if claims.next_if(claimed).is_none() {
            out.push(target.session);
        }
    }
}

pub(super) fn targets_of(recipe: &Recipe) -> Vec<SessionId> {
    let mut out = Vec::new();
    push_targets_of(recipe, &mut out);
    out
}

/// Moves each member's permit of a lifecycle group into its answer, among
/// the answers from `first` on; a member left unanswered drops its permit
/// here, at the writer.
pub(super) fn move_permits(
    permits: &mut Vec<(EffectId, ReplyPermit)>,
    answers: &mut VecDeque<ControlResponse>,
    first: usize,
) {
    for answer in answers.iter_mut().skip(first) {
        if let ControlResponse::Lifecycle { effect, permit, .. } = answer
            && let Some(index) = permits.iter().position(|(id, _)| id == effect)
        {
            let (_, mut moved) = permits.swap_remove(index);
            moved.advance(Stage::Reply);
            *permit = moved;
        }
    }
    permits.clear();
}

pub(super) struct ResolveCreditRelease<'a> {
    pub(super) pending: &'a AtomicUsize,
    pub(super) wake: &'a crate::wake::Wake,
}

impl Drop for ResolveCreditRelease<'_> {
    fn drop(&mut self) {
        self.pending.fetch_sub(1, Ordering::AcqRel);
        self.wake.wake();
    }
}

pub(super) fn session(store: &mut StoreBackend, client: SharedBytes) -> Result<Session, Failure> {
    let state = store
        .snapshot()
        .map_err(|e| Failure::read(e, ReadPhase::Lookup))?;
    if let Some((id, s)) = state
        .sessions
        .iter()
        .find(|(_, s)| s.state == SessionState::Active && s.client_id == client.as_slice())
    {
        return Ok(Session {
            id: *id,
            revision: s.revision,
            client,
            present: true,
            expiry: s.expiry,
            opened_by: s.opened_by,
            detached: s.detached.map(Box::new),
        });
    }
    match store.admin(AdminCommand::CreateSession {
        client_id: client.as_slice().to_vec(),
    }) {
        Ok(AdminDone::SessionCreated { session, revision }) => Ok(Session {
            id: session,
            revision,
            client,
            present: false,
            expiry: SessionExpiry::Never,
            opened_by: None,
            detached: None,
        }),
        // WriteFailed has an unknown outcome. No retry and no success acknowledgement.
        Err(mqttiumd_store_api::AdminRefused::WriteFailed) => {
            Err(Failure::plain("session_creation_unknown"))
        }
        _ => Err(Failure::plain("session_creation_refused")),
    }
}
