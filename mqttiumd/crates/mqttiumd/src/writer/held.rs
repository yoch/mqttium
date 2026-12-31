//! What a test run holds, fails or captures through the files of its hooks (`test-hooks`).

use super::*;

pub(super) fn hold_business_reply(
    state: &mut BusinessState,
    hooks: &Hooks,
    id: OperationId,
    kind: &str,
    reply: StoreReply,
    events: &Events,
) -> StoreReply {
    let reply = hold_admission_reply(state, hooks, id, kind, reply, events);
    for (name, file, held) in [
        (
            "WillAdmission",
            "hold-will-admission-result",
            &mut state.held_will_admission,
        ),
        ("WillEnd", "hold-will-end-result", &mut state.held_will_end),
        (
            "SessionOpen",
            "hold-session-open-result",
            &mut state.held_session_open,
        ),
        (
            "SessionClose",
            "hold-session-close-result",
            &mut state.held_session_close,
        ),
        (
            "SessionDetach",
            "hold-session-detach-result",
            &mut state.held_session_detach,
        ),
        (
            "SessionExpire",
            "hold-session-expire-result",
            &mut state.held_session_expire,
        ),
        ("Claim", "hold-claim-result", &mut state.held_claim),
        ("Finish", "hold-finish-result", &mut state.held_finish),
        (
            "DeliveryPubrelReady",
            "hold-pubrel-ready-result",
            &mut state.held_pubrel_ready,
        ),
    ] {
        let active = hooks
            .directory
            .as_ref()
            .is_some_and(|dir| dir.join(file).exists());
        if !active {
            *held = None;
            continue;
        }
        if kind == name
            && held.is_none()
            && matches!(
                reply,
                StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(_))
            )
        {
            *held = Some(id);
        }
        if *held == Some(id) {
            let _ = events.emit(
                "store_result_held",
                json!({
                    "operation": operation(id),
                    "command_kind": name,
                    "details": {"outcome": outcome_name(reply), "source": kind},
                }),
            );
            return StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown);
        }
    }
    reply
}

fn hold_admission_reply(
    state: &mut BusinessState,
    hooks: &Hooks,
    id: OperationId,
    kind: &str,
    reply: StoreReply,
    events: &Events,
) -> StoreReply {
    let hold = hooks
        .directory
        .as_ref()
        .is_some_and(|d| d.join("hold-admission-result").exists());
    if !hold {
        state.held_admission = None;
        return reply;
    }
    if kind == "Admission"
        && state.held_admission.is_none()
        && matches!(
            reply,
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::Committed(_))
        )
    {
        state.held_admission = Some(id);
    }
    if state.held_admission == Some(id) {
        let _ = events.emit(
            "store_result_held",
            json!({
                "operation": operation(id),
                "command_kind": "Admission",
                "details": {"outcome": outcome_name(reply), "source": kind},
            }),
        );
        StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::PendingOrUnknown)
    } else {
        reply
    }
}

pub(super) fn identity_text(incarnation: u64, epoch: u64, owner: u64, sequence: u64) -> String {
    format!("{incarnation}/{epoch}/{owner}/{sequence}")
}

pub(super) fn replay_controls(
    store: &mut StoreBackend,
    state: &BusinessState,
    hooks: &Hooks,
    events: &Events,
) -> Result<(), Failure> {
    use mqttiumd_contract::command::{Command, FrozenRecipe, LAST_KIND};
    use mqttiumd_contract::ids::{
        ExchangeGeneration, OperationSeq, PayloadId, PayloadSeq, PublicationId, PublicationSeq,
        RequestId, RequestSeq,
    };
    use mqttiumd_contract::retained::MAX_RETAIN_MASK_TARGETS;
    let Some(directory) = &hooks.directory else {
        return Ok(());
    };
    for mode in ["same", "different", "publication", "payload"] {
        if !consume_file(&directory.join(format!("replay-retired-{mode}"))) {
            continue;
        }
        let captured = state
            .captured
            .as_ref()
            .ok_or_else(|| Failure::plain("receipt_replay_capture_missing"))?;
        let before = store
            .snapshot()
            .map_err(|e| Failure::read(e, ReadPhase::Snapshot))?;
        let mut bytes = Vec::new();
        captured
            .recipe
            .get()
            .encode_canonical(&mut bytes)
            .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        let mut recipe =
            Recipe::decode_up_to(LAST_KIND, &bytes, MAX_RETAIN_MASK_TARGETS, MAX_TOPIC)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        let publication = match &mut recipe {
            Recipe::WithClaims(value) => value.inner.as_mut(),
            other => other,
        };
        let admission = match publication {
            Recipe::AdmitPublication(a) => a,
            Recipe::ClaimedPublication(a) => &mut a.admission,
            Recipe::MultiClaimedPublication(a) => &mut a.admission,
            Recipe::RetainedPublication(a) => &mut a.admission,
            _ => return Err(Failure::plain("receipt_replay_kind")),
        };
        let old = admission.operation;
        let origin = mqttiumd_contract::receipts::ReceiptOrigin::of(old);
        let frontier = before
            .receipt_frontiers
            .get(&origin)
            .ok_or_else(|| Failure::plain("receipt_replay_origin_missing"))?;
        // These probes target retired identities, never a remaining live key or
        // an unrelated stale routing/session guard. They run at the end of an
        // isolated reception: no later owner command may use these new IDs.
        if frontier.through < old.sequence()
            || before.operations.contains_key(&old)
            || before.publications.contains_key(&admission.publication)
            || before.payloads.contains_key(&admission.payload.id)
        {
            return Err(Failure::plain("receipt_replay_not_retired"));
        }
        if mode == "different" {
            admission.topic = SharedBytes::copy_from(b"replay/different", MAX_TOPIC)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
        } else if matches!(mode, "publication" | "payload") {
            let next_op = before
                .operations
                .keys()
                .chain(before.fences.iter())
                .filter(|id| mqttiumd_contract::receipts::ReceiptOrigin::of(**id) == origin)
                .map(|id| id.sequence().get())
                .chain([frontier.through.get()])
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            let mut next_publication = frontier.publication_through.get();
            let mut next_payload = frontier.payload_through.get();
            // The recent recipes above the closed prefix also own identities.
            // Refresh the unrelated identity above both the compact guard and
            // every retained recipe, even when its business object was freed.
            for record in before.operations.values() {
                let known = Recipe::decode_up_to(
                    LAST_KIND,
                    &record.recipe,
                    MAX_RETAIN_MASK_TARGETS,
                    MAX_TOPIC,
                )
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?;
                if mqttiumd_contract::receipts::ReceiptOrigin::of(known.operation()) != origin {
                    continue;
                }
                let (publication, payload) = recipe_identity_highwater(&known)?;
                next_publication = next_publication.max(publication);
                next_payload = next_payload.max(payload);
            }
            next_publication = next_publication
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            next_payload = next_payload
                .checked_add(1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?;
            admission.operation = OperationId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                OperationSeq::new(next_op),
            );
            admission.request = RequestId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                RequestSeq::new(next_op),
            );
            admission.route_revision = before.route_revision;
            admission.source.session_revision = before
                .sessions
                .get(&admission.source.session)
                .filter(|s| s.state == SessionState::Active)
                .ok_or_else(|| Failure::plain("receipt_replay_source_missing"))?
                .revision;
            admission.source.exchange.generation = ExchangeGeneration::new(next_op);
            if mode == "publication" {
                admission.payload.id = PayloadId::new(
                    origin.incarnation,
                    origin.epoch,
                    origin.owner,
                    PayloadSeq::new(next_payload),
                );
            } else {
                admission.publication = PublicationId::new(
                    origin.incarnation,
                    origin.epoch,
                    origin.owner,
                    PublicationSeq::new(next_publication),
                );
            }
            for target in admission.targets.as_mut_slice() {
                target.delivery.publication = admission.publication;
                target.session_revision = before
                    .sessions
                    .get(&target.session)
                    .filter(|s| s.state == SessionState::Active)
                    .ok_or_else(|| Failure::plain("receipt_replay_target_missing"))?
                    .revision;
            }
        }
        let probe = Command {
            recipe: FrozenRecipe::freeze(recipe)
                .map_err(|_| Failure::plain("receipt_replay_recipe"))?,
            payload: captured.payload.clone(),
            digest: None,
        };
        let applied = store.apply(&probe);
        let after = store
            .snapshot()
            .map_err(|e| Failure::read(e, ReadPhase::Snapshot))?;
        let business_changed = before.publications != after.publications
            || before.payloads != after.payloads
            || before.obligations != after.obligations
            || before.inbound != after.inbound
            || before.outbound != after.outbound
            || before.accounts.references != after.accounts.references
            || before.accounts.payload_bytes != after.accounts.payload_bytes
            || before.accounts.exchange_slots != after.accounts.exchange_slots;
        let reason = match applied.reply() {
            StoreReply::Outcome(mqttiumd_contract::outcome::StoreOutcome::RejectedCertain(
                reason,
            )) => format!("{reason:?}"),
            _ => String::new(),
        };
        events
            .emit(
                "receipt_replay_result",
                json!({
                    "operation": operation(probe.recipe.operation()),
                    "command_kind": "Admission",
                    "details": {
                        "mode": mode,
                        "outcome": outcome_name(applied.reply()),
                        "reason": reason,
                        "business_changed": business_changed,
                        "wrote": applied.wrote(),
                        "committed_now": applied.committed_now(),
                        "before_receipts": before.accounts.receipt_slots.get().to_string(),
                        "after_receipts": after.accounts.receipt_slots.get().to_string(),
                        "before_references": before.accounts.references.get().to_string(),
                        "after_references": after.accounts.references.get().to_string(),
                        "before_payload_bytes": before.accounts.payload_bytes.get().to_string(),
                        "after_payload_bytes": after.accounts.payload_bytes.get().to_string(),
                        "before_publications": before.publications.len(),
                        "after_publications": after.publications.len(),
                        "before_payloads": before.payloads.len(),
                        "after_payloads": after.payloads.len(),
                        "before_obligations": before.obligations.len(),
                        "after_obligations": after.obligations.len(),
                        "current_route_revision": before.route_revision.get().to_string(),
                        "closure_through": frontier.through.get().to_string(),
                        "publication_through": frontier.publication_through.get().to_string(),
                        "payload_through": frontier.payload_through.get().to_string(),
                    },
                }),
            )
            .map_err(|_| Failure::plain("events_unavailable"))?;
    }
    Ok(())
}

pub(super) fn consume_file(path: &Path) -> bool {
    path.exists() && std::fs::remove_file(path).is_ok()
}

/// A test run can fail the durable medium under a lifecycle command of a
/// writer that forms no group (any test run): every one while
/// `failing-medium` exists, or the next session open once for a
/// `fail-next-session-open` token, which it consumes. The store then
/// answers as on a medium that fails: nothing it had to write is written.
/// True when the medium was failed for this command only.
pub(super) fn fail_lifecycle_medium(
    store: &mut StoreBackend,
    hooks: &Hooks,
    effect: &Effect,
) -> bool {
    let Some(directory) = hooks.directory.as_ref() else {
        return false;
    };
    let StoreBackend::Log(log) = store else {
        return false;
    };
    let opens = matches!(
        effect,
        Effect::Persist { command } if CommandKind::of(command.recipe.get()) == CommandKind::SessionOpen
    );
    let fail = directory.join("failing-medium").exists()
        || (opens && consume_file(&directory.join("fail-next-session-open")));
    if fail {
        log.set_durability(mqttiumd_store_api::Durability::Failing);
    }
    fail
}

/// A test run can hold the worker before each lifecycle `ResolveAndFence`:
/// while `hold-lifecycle-resolve` exists the worker marks
/// `held-lifecycle-resolve` and waits for a `release-lifecycle-resolve` token,
/// which it consumes.
pub(super) fn hold_lifecycle_resolve(hooks: &Hooks) {
    let Some(directory) = hooks.directory.as_ref() else {
        return;
    };
    let held = directory.join("held-lifecycle-resolve");
    while directory.join("hold-lifecycle-resolve").exists() {
        let _ = std::fs::write(&held, b"");
        if consume_file(&directory.join("release-lifecycle-resolve")) {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let _ = std::fs::remove_file(&held);
}

/// A test run can hold the worker before each ordinary command it serves:
/// while `hold-ordinary` exists the worker marks `held-ordinary` and waits
/// for a `release-ordinary` token, which it consumes.
pub(super) fn hold_ordinary(hooks: &Hooks) {
    let Some(directory) = hooks.directory.as_ref() else {
        return;
    };
    let held = directory.join("held-ordinary");
    while directory.join("hold-ordinary").exists() {
        let _ = std::fs::write(&held, b"");
        if consume_file(&directory.join("release-ordinary")) {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let _ = std::fs::remove_file(&held);
}

pub(super) fn recipe_identity_highwater(recipe: &Recipe) -> Result<(u64, u64), Failure> {
    if let Recipe::WillPublication(value) = recipe.inner_publication() {
        return Ok((
            value.publication.sequence().get(),
            value.payload.id.sequence().get(),
        ));
    }
    if let Some(wide) = recipe.wide() {
        return Ok((
            wide.publication().sequence().get(),
            wide.message().payload.id.sequence().get(),
        ));
    }
    if let Some(a) = recipe.admission() {
        return Ok((
            a.publication.sequence().get(),
            a.payload.id.sequence().get(),
        ));
    }
    if let Some(a) = recipe.retained_qos0() {
        return Ok((
            a.publication.sequence().get(),
            a.payload.id.sequence().get(),
        ));
    }
    if let Recipe::ReplayPage(page) = recipe {
        return Ok((
            page.first_publication
                .sequence()
                .get()
                .checked_add(u64::from(page.limit.max(1)) - 1)
                .ok_or_else(|| Failure::plain("receipt_replay_exhausted"))?,
            0,
        ));
    }
    Ok((0, 0))
}
