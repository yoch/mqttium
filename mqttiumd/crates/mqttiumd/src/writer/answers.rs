//! How a writer answers one request.

use super::*;

/// The writer's one entry point that replaces its access policy.
fn swap_access(store: &mut StoreBackend, policy: &mqttiumd_contract::access::SharedAccess) {
    store.set_access_policy(policy.clone());
}

#[derive(Default)]
pub(super) struct BusinessState {
    pub(super) refusals: Refusals,
    #[cfg(feature = "test-hooks")]
    pub(super) held_will_admission: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_will_end: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_session_open: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_session_close: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_session_detach: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_session_expire: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_admission: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_claim: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_finish: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) held_pubrel_ready: Option<OperationId>,
    #[cfg(feature = "test-hooks")]
    pub(super) captured: Option<mqttiumd_contract::command::Command>,
}

pub(super) fn business_response(
    store: &mut StoreBackend,
    request: Request,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> Response {
    let _ = (hooks, cancel, &state);
    match request {
        Request::Stop => Response::Stopped,
        Request::Recovery(cursor) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::Recovery);
            Response::Recovery(store.recover(cursor, 64))
        }
        Request::QueuedCounts => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::QueuedCounts);
            Response::QueuedCounts(store.queued_counts())
        }
        Request::Session { request, client } => Response::Session {
            request,
            result: session(store, client),
        },
        Request::Effect(effect) => {
            let (effect, work) = effect.into_parts();
            effect_response(store, effect, work, events, hooks, cancel, state)
        }
        Request::PolicyReconcile(reconcile) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::PolicyReconcile);
            swap_access(store, &reconcile.policy);
            let purges = !matches!(
                &reconcile.scope,
                PurgeScope::Principals(principals) if principals.is_empty()
            );
            // The fence goes up before the page runs: a page deferred or
            // failed leaves it up until the last page is answered.
            #[cfg(test)]
            let purges_fenced = purges
                && !(reconcile.defer
                    && WRITER_MUTANT.with(std::cell::Cell::get)
                        == Some(WriterMutant::NoFenceOnDeferral));
            #[cfg(not(test))]
            let purges_fenced = purges;
            if purges_fenced {
                store.begin_policy_purge();
            }
            #[cfg(test)]
            if reconcile.defer {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| {
                    trace_page_run(store, &reconcile, Err(ReadError::Unavailable).as_ref())
                });
                return Response::PolicyReconcileDone {
                    generation: reconcile.generation,
                    closed_sessions: 0,
                    result: Err(ReadError::Unavailable),
                };
            }
            #[cfg(test)]
            let page_rows = reconcile.page_rows.unwrap_or(POLICY_PURGE_PAGE_ROWS);
            #[cfg(not(test))]
            let page_rows = POLICY_PURGE_PAGE_ROWS;
            let result = if purges {
                store.purge_unreadable(
                    reconcile.policy.as_ref(),
                    &reconcile.scope,
                    reconcile.after,
                    page_rows,
                )
            } else {
                Ok(PolicyPurgePage::default())
            };
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_page_run(store, &reconcile, result.as_ref()));
            Response::PolicyReconcileDone {
                generation: reconcile.generation,
                closed_sessions: 0,
                result,
            }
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

pub(super) fn effect_response(
    store: &mut StoreBackend,
    effect: EffectId,
    work: Effect,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> Response {
    let _ = (hooks, cancel, &state);
    match work {
        Effect::Persist { command } => {
            let id = command.recipe.operation();
            #[cfg(feature = "test-hooks")]
            let kind = recipe_kind(command.recipe.get());
            let recipe = command.recipe.get();
            let targets = targets_of(recipe);
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                let point = match kind {
                    "SessionOpen" => "session.open.prepared",
                    "WillAdmission" => "will.admission.prepared",
                    "WillEnd" => "will.end.prepared",
                    "SessionClose" => "session.close.prepared",
                    "SessionDetach" => "session.detach.prepared",
                    "SessionExpire" => "session.expire.prepared",
                    "Admission" => "admission.prepared",
                    "RetainedQoS0" => "retained.prepared",
                    "Release" => "release.prepared",
                    "Subscriptions" => "subscription.prepared",
                    "Claim" => "claim.prepared",
                    "Consume" => "consume.prepared",
                    "MessageExpire" => "message.delivery.expire.prepared",
                    _ => "finish.prepared",
                };
                store.set_write_hook(Some(Box::new(move |at| {
                    let point = match at {
                        LogWritePoint::BeforeAppend => point,
                        LogWritePoint::BeforeSync if kind == "WillEnd" => "will.end.before_sync",
                        LogWritePoint::AfterSync if kind == "WillEnd" => "will.end.logged",
                        LogWritePoint::BeforeSync | LogWritePoint::AfterSync => return,
                    };
                    if hc.barrier(point, kind, id, &ev, &stop).is_err() {
                        stop.store(true, Ordering::Relaxed);
                    }
                })));
            }
            #[cfg(feature = "test-hooks")]
            if kind == "Admission"
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| consume_file(&d.join("capture-next-admission")))
            {
                state.captured = Some(command.clone());
                if let Some(a) = command.recipe.get().admission() {
                    let _ = events.emit("receipt_replay_captured",json!({
                        "command_kind": "Admission",
                        "operation": operation(id),
                        "details": {
                            "publication": identity_text(a.publication.incarnation().get(),a.publication.epoch().get(),a.publication.owner().get(),a.publication.sequence().get()),
                            "payload": identity_text(a.payload.id.incarnation().get(),a.payload.id.epoch().get(),a.payload.id.owner().get(),a.payload.id.sequence().get()),
                        },
                    }));
                }
            }
            #[cfg(feature = "test-hooks")]
            if matches!(store, StoreBackend::Volatile { .. }) {
                hooks.before_volatile_apply(&command, events, cancel);
            }
            let applied = store.apply(&command);
            #[cfg(feature = "test-hooks")]
            store.set_write_hook(None);
            record_applied(recipe, &applied, events, cancel);
            #[cfg(feature = "test-hooks")]
            {
                let point = match kind {
                    "SessionOpen" => Some("session.open.committed"),
                    "WillAdmission" => Some("will.admission.committed"),
                    "WillEnd" => Some("will.end.committed"),
                    "SessionClose" => Some("session.close.committed"),
                    "SessionDetach" => Some("session.detach.committed"),
                    "SessionExpire" => Some("session.expire.committed"),
                    "Admission" => Some("admission.committed"),
                    "RetainedQoS0" => Some("retained.committed"),
                    "Subscriptions" => Some("subscription.committed"),
                    "Claim" => Some("claim.committed"),
                    "Finish" => Some("finish.committed"),
                    "Consume" => Some("consume.committed"),
                    "MessageExpire" => Some("message.delivery.expire.committed"),
                    _ => None,
                };
                if applied.committed_now()
                    && let Some(point) = point
                    && hooks.barrier(point, kind, id, events, cancel).is_err()
                {
                    cancel.store(true, Ordering::Relaxed);
                }
            }
            record_result(recipe, &applied, events, cancel);
            let adds = || Adds::of(recipe);
            state.refusals.count(adds, &applied, store, events, cancel);
            if let Some(cause) = applied.unknown_cause() {
                record_undecided(
                    events,
                    cancel,
                    id,
                    Some(CommandKind::of(recipe)),
                    UndecidedCause::Store(cause),
                    false,
                );
            }
            #[cfg(not(feature = "test-hooks"))]
            let reply = applied.reply();
            #[cfg(feature = "test-hooks")]
            let mut reply = applied.reply();
            #[cfg(feature = "test-hooks")]
            if applied.committed_now()
                && matches!(
                    kind,
                    "WillAdmission"
                        | "WillEnd"
                        | "Claim"
                        | "Admission"
                        | "RetainedQoS0"
                        | "Subscriptions"
                        | "Finish"
                        | "Consume"
                        | "SessionOpen"
                        | "SessionClose"
                        | "SessionDetach"
                        | "SessionExpire"
                        | "MessageExpire"
                )
                && let Some(dir) = &hooks.directory
            {
                let file_name = match kind {
                    "WillAdmission" => "drop-next-will-admission-result".to_owned(),
                    "WillEnd" => "drop-next-will-end-result".to_owned(),
                    "SessionOpen" => "drop-next-session-open-result".to_owned(),
                    "SessionClose" => "drop-next-session-close-result".to_owned(),
                    "SessionDetach" => "drop-next-session-detach-result".to_owned(),
                    "SessionExpire" => "drop-next-session-expire-result".to_owned(),
                    "MessageExpire" => "drop-next-message-expire-delivery-result".to_owned(),
                    _ => format!("drop-next-{}-result", kind.to_ascii_lowercase()),
                };
                let file = dir.join(file_name);
                if file.exists() && std::fs::remove_file(file).is_ok() {
                    let _ = events.emit(
                        "store_result_dropped",
                        json!({"operation":operation(id),"command_kind":kind}),
                    );
                    reply = StoreReply::Outcome(
                        mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                    );
                }
            }
            #[cfg(feature = "test-hooks")]
            let reply = hold_business_reply(state, hooks, id, kind, reply, events);
            #[cfg(feature = "test-hooks")]
            if applied.unknown_cause().is_none()
                && matches!(
                    reply,
                    StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown)
                )
            {
                record_undecided(
                    events,
                    cancel,
                    id,
                    Some(CommandKind::of(recipe)),
                    WITHHELD,
                    false,
                );
            }
            Response::Store {
                effect,
                operation: id,
                reply,
                targets,
            }
        }
        Effect::ResolveAndFence { operation: id } => {
            let reply = StoreReply::Outcome(store.resolve_and_fence(id).outcome);
            #[cfg(test)]
            let reply = store_fault_resolution(id, reply);
            let undecided =
                StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
            if reply == undecided {
                let cause = UndecidedCause::Unresolved;
                record_undecided(events, cancel, id, Some(CommandKind::Resolve), cause, false);
            }
            #[cfg(feature = "test-hooks")]
            let reply = {
                let decided = reply != undecided;
                let reply = hold_business_reply(state, hooks, id, "Resolution", reply, events);
                if decided && reply == undecided {
                    let kind = Some(CommandKind::Resolve);
                    record_undecided(events, cancel, id, kind, WITHHELD, false);
                }
                reply
            };
            if events
                .emit(
                    "store_resolved",
                    json!({
                        "operation": operation(id),
                        "details": {"outcome": outcome_name(reply).to_ascii_lowercase()},
                    }),
                )
                .is_err()
            {
                cancel.store(true, Ordering::Relaxed);
            }
            Response::Store {
                effect,
                operation: id,
                reply,
                targets: Vec::new(),
            }
        }
        Effect::LoadWork {
            session,
            after,
            until,
            limit,
            bytes,
        } => {
            // A one-shot corruption-control barrier, before any read
            // transaction. The exclusive writer is idle here: an
            // external test mutation cannot race maintenance's BEGIN.
            #[cfg(feature = "test-hooks")]
            {
                let armed = hooks
                    .directory
                    .as_ref()
                    .is_some_and(|directory| consume_file(&directory.join("arm-work-read")));
                if armed
                            && hooks
                                .barrier_fields(
                                    "work.read.before",
                                    json!({
                                        "point": "work.read.before",
                                        "details": {
                                            "session": session.get().to_string(),
                                            "effect": format!("{}/{}/{}",effect.epoch.get(),effect.owner.get(),effect.sequence.get()),
                                        },
                                    }),
                                    events,
                                    cancel,
                                )
                                .is_err()
                        {
                            cancel.store(true, Ordering::Relaxed);
                            return Response::Work {
                                effect,
                                session,
                                result: Err(ReadError::Unavailable),
                            };
                        }
            }
            // A test can count the reads of the work of sessions.
            #[cfg(feature = "test-hooks")]
            if hooks
                .directory
                .as_ref()
                .is_some_and(|directory| directory.join("journal-work-reads").exists())
            {
                let _ = events.emit(
                    "work_read",
                    json!({"details": {"session": session.get().to_string()}}),
                );
            }
            Response::Work {
                effect,
                session,
                result: store.read_work_within(session, after, until, limit as usize, bytes),
            }
        }
        _ => {
            cancel.store(true, Ordering::Relaxed);
            Response::Stopped
        }
    }
}

pub(super) fn control_response(
    store: &mut StoreBackend,
    request: ControlRequest,
    events: &Events,
    hooks: &Hooks,
    cancel: &Arc<AtomicBool>,
    state: &mut BusinessState,
) -> ControlResponse {
    let _ = hooks;
    match request {
        ControlRequest::WillBarrier { connection, client } => ControlResponse::WillBarrier {
            connection,
            result: store
                .read_will_of(client.as_slice())
                .map(|will| will.map(|will| (will.session, will.state)))
                .map_err(|error| Failure::read(error, ReadPhase::Lookup)),
        },
        ControlRequest::MessageExpiry { now, after, limit } => {
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                store.set_write_hook(Some(Box::new(move |at| {
                    if at == LogWritePoint::BeforeAppend
                        && hc
                            .barrier_fields(
                                "message.expire.prepared",
                                json!({
                                    "point": "message.expire.prepared",
                                    "command_kind": "MessageExpiry",
                                    "details": message_expiry_details(now, after),
                                }),
                                &ev,
                                &stop,
                            )
                            .is_err()
                    {
                        stop.store(true, Ordering::Relaxed);
                    }
                })));
            }
            let result = store.expire_messages(now, after, limit);
            #[cfg(feature = "test-hooks")]
            store.set_write_hook(None);
            if matches!(result, Err(ReadError::Unavailable)) {
                return ControlResponse::MessageExpiryDeferred { now, after };
            }
            let result = result
                .map(Arc::new)
                .map_err(|error| Failure::read(error, ReadPhase::Maintenance));
            if let Ok(sweep) = &result {
                #[cfg(feature = "test-hooks")]
                if (!sweep.removed.is_empty() || sweep.retained_removed > 0)
                    && hooks
                        .barrier_fields(
                            "message.expire.committed",
                            json!({
                                "point": "message.expire.committed",
                                "command_kind": "MessageExpiry",
                                "details": message_expiry_details(now, after),
                            }),
                            events,
                            cancel,
                        )
                        .is_err()
                {
                    cancel.store(true, Ordering::Relaxed);
                }
                for removed in sweep.removed.as_slice() {
                    let publication = removed.delivery.publication;
                    if events.emit("message_expiry_removed",json!({
                        "details": {
                            "source": "durable_commit",
                            "publication": format!("{}/{}/{}/{}",publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                            "index": removed.delivery.index,
                            "target": removed.target.get().to_string(),
                        },
                    })).is_err() { return ControlResponse::Failed(Failure::plain("events_unavailable")); }
                }
                let removed = sweep.removed.len();
                if (removed != 0 || sweep.retained_removed > 0)
                    && events
                        .emit(
                            "message_expiry_sweep",
                            json!({
                                "details": {
                                    "source": "durable_commit",
                                    "logical": now.logical.to_string(),
                                    "removed": removed,
                                    "retained_removed": sweep.retained_removed,
                                    "more": sweep.more,
                                },
                            }),
                        )
                        .is_err()
                {
                    return ControlResponse::Failed(Failure::plain("events_unavailable"));
                }
            }
            #[cfg(feature = "test-hooks")]
            if result.is_ok()
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|dir| consume_file(&dir.join("drop-next-message-expire-result")))
            {
                let _ = events.emit(
                    "message_expiry_result_dropped",
                    json!({"details":message_expiry_details(now, after)}),
                );
                return ControlResponse::MessageExpiryUnknown { now, after };
            }
            ControlResponse::MessageExpiry { now, after, result }
        }
        ControlRequest::ClockCheckpoint { expected, reading } => {
            let result = store.checkpoint_session_clock(Some(expected), reading);
            if matches!(result, Err(ReadError::Unavailable)) {
                return ControlResponse::ClockCheckpointDeferred { expected, reading };
            }
            let result = result.map_err(|error| Failure::read(error, ReadPhase::Maintenance));
            if let Ok(anchor) = result {
                let _ = events.emit("session_clock_checkpoint", json!({"details": {
                    "logical": anchor.logical.to_string(), "tick": anchor.reading.tick.to_string(),
                    "same_domain": expected.reading.domain == anchor.reading.domain,
                    "source": "maintenance_commit"
                }}));
            }
            ControlResponse::ClockCheckpoint {
                expected,
                reading,
                result,
            }
        }
        ControlRequest::Lifecycle(effect, mut permit) => {
            #[cfg(feature = "test-hooks")]
            if matches!(effect.effect(), Effect::ResolveAndFence { .. }) {
                hold_lifecycle_resolve(hooks);
            }
            #[cfg(feature = "test-hooks")]
            let failed = fail_lifecycle_medium(store, hooks, effect.effect());
            #[cfg(test)]
            let lost = match effect.effect() {
                Effect::Persist { command } => lost_open_answer(command.recipe.get()),
                _ => false,
            };
            #[cfg(feature = "model-trace")]
            let traced = trace_lifecycle_request(store, effect.effect());
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| match traced {
                Some(TracedLifecycle::Persist(operation, open)) => {
                    Some(trace_group_taken(std::iter::once((operation, open))))
                }
                _ => None,
            });
            let response =
                business_response(store, Request::Effect(effect), events, hooks, cancel, state);
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| trace_lifecycle_served(store, traced, &response));

            #[cfg(feature = "test-hooks")]
            if failed && let StoreBackend::Log(log) = store {
                log.set_durability(mqttiumd_store_api::Durability::Available);
            }
            match response {
                Response::Store {
                    effect,
                    operation,
                    reply,
                    ..
                } => {
                    #[cfg(test)]
                    let reply = if lost {
                        StoreReply::Outcome(
                            mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown,
                        )
                    } else {
                        reply
                    };
                    permit.advance(Stage::Reply);
                    ControlResponse::Lifecycle {
                        effect,
                        operation,
                        reply,
                        permit,
                    }
                }
                _ => {
                    cancel.store(true, Ordering::Relaxed);
                    ControlResponse::Failed(Failure::plain("invalid_lifecycle_control"))
                }
            }
        }
        ControlRequest::Wills {
            effect,
            after,
            limit,
            now,
        } => ControlResponse::Wills {
            effect,
            result: store
                .read_wills(after, now, limit as usize, ReadBudget::WILLS)
                .map(Arc::new),
        },
        ControlRequest::Barrier => ControlResponse::Barrier,
        ControlRequest::Closed(collection) => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::ClosedCollection);
            ControlResponse::Closed {
                collection,
                result: store
                    .collect_closed_receipts(collection)
                    .map_err(|e| Failure::read(e, ReadPhase::Maintenance)),
            }
        }
        ControlRequest::Collect {
            effect,
            collection,
            mut permit,
        } => {
            #[cfg(test)]
            before_startup_answer(StartupAnswer::ReceiptRegistration);
            #[cfg(not(feature = "test-hooks"))]
            let effective = collection;
            #[cfg(feature = "test-hooks")]
            let effective = ReceiptCollection {
                limit: if hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| d.join("receipt-collection-limit-one").exists())
                {
                    1
                } else {
                    collection.limit
                },
                ..collection
            };
            #[cfg(feature = "test-hooks")]
            {
                let hc = hooks.clone();
                let ev = events.clone();
                let stop = cancel.clone();
                store.set_write_hook(Some(Box::new(move |at| {
                    let point = match at {
                        LogWritePoint::BeforeAppend => "receipt.close.prepared",
                        LogWritePoint::BeforeSync => return,
                        LogWritePoint::AfterSync => "receipt.close.committed",
                    };
                    let mut details = collection_details(effective);
                    details["requested_limit"] = json!(collection.limit);
                    if effective.closure.through.get() != 0
                        && hc
                            .barrier_fields(
                                point,
                                json!({
                                    "point": point,
                                    "command_kind": "ReceiptCollection",
                                    "details": details,
                                }),
                                &ev,
                                &stop,
                            )
                            .is_err()
                    {
                        stop.store(true, Ordering::Relaxed);
                    }
                })));
            }
            let result = store
                .collect_receipts(effective)
                .map_err(|e| Failure::read(e, ReadPhase::Maintenance));
            #[cfg(feature = "test-hooks")]
            store.set_write_hook(None);
            if events
                .emit_with("receipt_collection_result", || {
                    json!({
                        "command_kind": "ReceiptCollection",
                        "details": collection_result_details(effective, collection, effect, &result),
                    })
                })
                .is_err()
            {
                cancel.store(true, Ordering::Relaxed);
            }
            #[cfg(feature = "test-hooks")]
            let result = if matches!(result, Ok(ReceiptCollectionReply::Applied { .. }))
                && hooks
                    .directory
                    .as_ref()
                    .is_some_and(|d| consume_file(&d.join("drop-next-close-result")))
            {
                let details = collection_result_details(effective, collection, effect, &result);
                let _ = events.emit(
                    "receipt_collection_result_dropped",
                    json!({"command_kind":"ReceiptCollection","details":details}),
                );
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
