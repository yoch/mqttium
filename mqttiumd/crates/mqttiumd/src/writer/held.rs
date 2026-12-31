//! What a test run holds, fails or captures through the files of its hooks (`test-hooks`).

use super::*;

/// What a test run holds back of its writer.
#[derive(Default)]
pub(super) struct Held {
    /// The command whose answer each kind keeps, for as long as its file
    /// `hold-X-result` exists.
    answers: BTreeMap<CommandKind, OperationId>,
    /// The admission that `replay-retired-X` presents again.
    captured: Option<mqttiumd_contract::command::Command>,
}

/// How the points (`X.prepared`, `X.committed`) and the files
/// (`drop-next-X-result`, `hold-X-result`) of a test run call the commands of
/// this kind.
const fn names(kind: CommandKind) -> (Option<&'static str>, Option<&'static str>) {
    use CommandKind as Kind;
    match kind {
        Kind::SessionOpen => (Some("session.open"), Some("session-open")),
        Kind::SessionClose => (Some("session.close"), Some("session-close")),
        Kind::SessionDetach => (Some("session.detach"), Some("session-detach")),
        Kind::SessionExpire => (Some("session.expire"), Some("session-expire")),
        Kind::WillAdmission => (Some("will.admission"), Some("will-admission")),
        Kind::WillEnd => (Some("will.end"), Some("will-end")),
        Kind::Admission => (Some("admission"), Some("admission")),
        Kind::RetainedQos0 => (Some("retained"), Some("retainedqos0")),
        Kind::Subscriptions => (Some("subscription"), Some("subscriptions")),
        Kind::Claim => (Some("claim"), Some("claim")),
        Kind::Finish => (Some("finish"), Some("finish")),
        Kind::Consume => (Some("consume"), Some("consume")),
        Kind::MessageExpire => (
            Some("message.delivery.expire"),
            Some("message-expire-delivery"),
        ),
        Kind::Release => (Some("release"), None),
        Kind::DeliveryPubrelReady => (None, Some("pubrel-ready")),
        Kind::Resolve => (None, None),
    }
}

impl Hooks {
    /// Whether the file `name` of this test run exists.
    pub(super) fn asks(&self, name: &str) -> bool {
        self.directory
            .as_ref()
            .is_some_and(|directory| directory.join(name).exists())
    }

    /// Whether the file `name` of this test run existed: it asks once.
    pub(super) fn takes(&self, name: &str) -> bool {
        self.directory
            .as_ref()
            .is_some_and(|directory| consume_file(&directory.join(name)))
    }

    /// Holds the writer while the file `hold-X` exists: it marks `held-X` and
    /// waits for a `release-X`, which it consumes.
    fn hold(&self, what: &str) {
        let Some(directory) = self.directory.as_ref() else {
            return;
        };
        let held = directory.join(format!("held-{what}"));
        while self.asks(&format!("hold-{what}")) {
            let _ = std::fs::write(&held, b"");
            if self.takes(&format!("release-{what}")) {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        let _ = std::fs::remove_file(&held);
    }

    /// Before each `ResolveAndFence` of a session command.
    pub(super) fn hold_lifecycle_resolve(&self) {
        self.hold("lifecycle-resolve");
    }

    /// Before the ordinary commands of a pass.
    pub(super) fn hold_ordinary(&self) {
        self.hold("ordinary");
    }
}

impl Teller {
    /// Stops at `point` if the test run asked for it, until it lets go.
    /// False when it could not: the run stops.
    pub(super) fn pause(&self, point: &str, fields: serde_json::Value) -> bool {
        let passed = self
            .hooks
            .barrier_fields(point, fields, &self.events, &self.cancel)
            .is_ok();
        if !passed {
            self.stop();
        }
        passed
    }

    fn pause_command(&self, point: &str, kind: CommandKind, id: OperationId) {
        let fields = json!({"point":point,"command_kind":kind.name(),"operation":operation(id)});
        self.pause(point, fields);
    }

    /// Before the memory of a store without a log takes `recipe`.
    pub(super) fn pause_before_memory(&self, recipe: &Recipe) {
        let kind = CommandKind::of(recipe);
        if self.hooks.directory.is_some() && kind == CommandKind::WillEnd {
            self.pause_command("volatile.will.end.before_apply", kind, recipe.operation());
        }
    }

    /// Once the command is committed.
    pub(super) fn pause_committed(&self, kind: CommandKind, id: OperationId) {
        if let (Some(stem), Some(_)) = names(kind) {
            self.pause_command(&format!("{stem}.committed"), kind, id);
        }
    }

    /// The point a write of the log stops at, for a command of this kind.
    pub(super) fn pause_in_the_log(&self, at: LogWritePoint, kind: CommandKind, id: OperationId) {
        let end = kind == CommandKind::WillEnd;
        let point = match at {
            LogWritePoint::BeforeAppend => {
                format!("{}.prepared", names(kind).0.unwrap_or("finish"))
            }
            LogWritePoint::BeforeSync if end => "will.end.before_sync".to_owned(),
            LogWritePoint::AfterSync if end => "will.end.logged".to_owned(),
            LogWritePoint::BeforeSync | LogWritePoint::AfterSync => return,
        };
        self.pause_command(&point, kind, id);
    }
}

impl Service {
    /// Keeps the next admission when the test run asks for it, to present it
    /// again once its receipt is gone.
    pub(super) fn capture(&mut self, command: &mqttiumd_contract::command::Command) {
        let recipe = command.recipe.get();
        if CommandKind::of(recipe) != CommandKind::Admission
            || !self.teller.hooks.takes("capture-next-admission")
        {
            return;
        }
        self.held.captured = Some(command.clone());
        if let Some(a) = recipe.admission() {
            let (publication, payload) = (a.publication, a.payload.id);
            self.teller.tell("receipt_replay_captured", || json!({
                "command_kind": "Admission",
                "operation": operation(recipe.operation()),
                "details": {
                    "publication": identity_text(publication.incarnation().get(),publication.epoch().get(),publication.owner().get(),publication.sequence().get()),
                    "payload": identity_text(payload.incarnation().get(),payload.epoch().get(),payload.owner().get(),payload.sequence().get()),
                },
            }));
        }
    }

    /// The answer of a command just committed, unless the test run loses it.
    pub(super) fn drop_answer(
        &self,
        kind: CommandKind,
        id: OperationId,
        reply: StoreReply,
    ) -> StoreReply {
        let (Some(_), Some(file)) = names(kind) else {
            return reply;
        };
        if !self.teller.hooks.takes(&format!("drop-next-{file}-result")) {
            return reply;
        }
        self.teller.tell(
            "store_result_dropped",
            || json!({"operation":operation(id),"command_kind":kind.name()}),
        );
        UNDECIDED
    }

    /// The answer to a command, or to a resolution, unless the test run holds
    /// that of this operation: from the first one committed of a kind whose
    /// file exists, to the end of the file.
    pub(super) fn hold_answer(
        &mut self,
        kind: CommandKind,
        id: OperationId,
        reply: StoreReply,
    ) -> StoreReply {
        use mqttiumd_contract::outcome::StoreOutcome;
        let hooks = &self.teller.hooks;
        let held = |kind| {
            names(kind)
                .1
                .is_some_and(|file| hooks.asks(&format!("hold-{file}-result")))
        };
        self.held.answers.retain(|kind, _| held(*kind));
        if matches!(reply, StoreReply::Outcome(StoreOutcome::Committed(_))) && held(kind) {
            self.held.answers.entry(kind).or_insert(id);
        }
        let Some((name, _)) = self.held.answers.iter().find(|(_, held)| **held == id) else {
            return reply;
        };
        self.teller.tell("store_result_held", || {
            let source = match kind {
                CommandKind::Resolve => "Resolution",
                kind => kind.name(),
            };
            json!({
                "operation": operation(id),
                "command_kind": name.name(),
                "details": {"outcome": outcome_name(reply), "source": source},
            })
        });
        UNDECIDED
    }

    /// Before the work of a session is read. A test run can hold the read once,
    /// to alter what is on the disk while no transaction is open, and count
    /// the reads. False when the run stops.
    pub(super) fn before_read(&self, effect: EffectId, session: SessionId) -> bool {
        const POINT: &str = "work.read.before";
        let teller = &self.teller;
        if teller.hooks.takes("arm-work-read")
            && !teller.pause(
                POINT,
                json!({
                    "point": POINT,
                    "details": {
                        "session": session.get().to_string(),
                        "effect": format!("{}/{}/{}",effect.epoch.get(),effect.owner.get(),effect.sequence.get()),
                    },
                }),
            )
        {
            return false;
        }
        if teller.hooks.asks("journal-work-reads") {
            teller.tell(
                "work_read",
                || json!({"details": {"session": session.get().to_string()}}),
            );
        }
        true
    }

    /// Before receipts are collected: the points of its write, and the
    /// collection itself, of one receipt if the test run asks for it.
    pub(super) fn before_collection(&mut self, collection: ReceiptCollection) -> ReceiptCollection {
        let mut effective = collection;
        if self.teller.hooks.asks("receipt-collection-limit-one") {
            effective.limit = 1;
        }
        let teller = self.teller.clone();
        self.store.set_write_hook(Some(Box::new(move |at| {
            let point = match at {
                LogWritePoint::BeforeAppend => "receipt.close.prepared",
                LogWritePoint::BeforeSync => return,
                LogWritePoint::AfterSync => "receipt.close.committed",
            };
            if effective.closure.through.get() == 0 {
                return;
            }
            let mut details = collection_details(effective);
            details["requested_limit"] = json!(collection.limit);
            teller.pause(
                point,
                json!({
                    "point": point,
                    "command_kind": "ReceiptCollection",
                    "details": details,
                }),
            );
        })));
        effective
    }

    /// A second answer to put behind `reply`, if the test run asks for one.
    pub(super) fn duplicate(&self, reply: &ControlResponse) -> Option<ControlResponse> {
        let hooks = &self.teller.hooks;
        match reply {
            ControlResponse::Collected {
                collection,
                result: Ok(ReceiptCollectionReply::Applied { .. }),
                ..
            } if hooks.takes("duplicate-close-result") => {
                self.teller
                    .tell("receipt_collection_result_duplicated", || {
                        json!({
                            "command_kind": "ReceiptCollection",
                            "details": collection_details(*collection),
                        })
                    });
            }
            ControlResponse::MessageExpiry {
                now,
                after,
                result: Ok(_),
                ..
            } if hooks.takes("duplicate-next-message-expire-result") => {
                self.teller.tell(
                    "message_expiry_result_duplicated",
                    || json!({"details": message_expiry_details(*now, *after)}),
                );
            }
            _ => return None,
        }
        Some(reply.clone())
    }

    /// Presents again the admission captured, as the files of the test run
    /// ask.
    pub(super) fn replay_captured(&mut self) {
        if self.teller.hooks.directory.is_some()
            && replay_controls(&mut self.store, &self.held, &self.teller).is_err()
        {
            self.teller.stop();
        }
    }
}

fn identity_text(incarnation: u64, epoch: u64, owner: u64, sequence: u64) -> String {
    format!("{incarnation}/{epoch}/{owner}/{sequence}")
}

fn replay_controls(store: &mut StoreBackend, held: &Held, teller: &Teller) -> Result<(), Failure> {
    use mqttiumd_contract::command::{Command, FrozenRecipe, LAST_KIND};
    use mqttiumd_contract::ids::{
        ExchangeGeneration, OperationSeq, PayloadId, PayloadSeq, PublicationId, PublicationSeq,
        RequestId, RequestSeq,
    };
    use mqttiumd_contract::retained::MAX_RETAIN_MASK_TARGETS;
    for mode in ["same", "different", "publication", "payload"] {
        if !teller.hooks.takes(&format!("replay-retired-{mode}")) {
            continue;
        }
        let captured = held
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
        teller.tell("receipt_replay_result", || {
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
            })
        });
    }
    Ok(())
}

fn consume_file(path: &Path) -> bool {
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
    let StoreBackend::Log(log) = store else {
        return false;
    };
    let opens = matches!(
        effect,
        Effect::Persist { command } if CommandKind::of(command.recipe.get()) == CommandKind::SessionOpen
    );
    let fail = hooks.asks("failing-medium") || (opens && hooks.takes("fail-next-session-open"));
    if fail {
        log.set_durability(mqttiumd_store_api::Durability::Failing);
    }
    fail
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
