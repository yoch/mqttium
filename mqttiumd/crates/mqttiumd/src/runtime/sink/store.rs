//! What the sink asks of the writer of the store: a command, the outcome of
//! one, a read, a collection of receipts.

use super::*;
use crate::writer::permits::Pool;
use mqttiumd_contract::effects::{EffectOffer, SubmitDecision};

impl Sink<'_, '_> {
    /// Hands `effect` to the ordinary lane of the writer.
    fn ask(&mut self, effect: OwnedEffect) -> SubmitResult {
        let (effect, reason) = match self.writer.try_send(Request::Effect(effect)) {
            Ok(()) => return SubmitResult::Accepted,
            Err(TrySendError::Full(Request::Effect(effect))) => (effect, SubmitBlock::QueueFull),
            Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                self.error = Some(Failure::plain("writer_disconnected"));
                (effect, SubmitBlock::Closed)
            }
            _ => unreachable!("the effect comes back"),
        };
        SubmitResult::NotSubmitted { effect, reason }
    }

    /// Hands `request`, which holds no effect, to the control lane of the
    /// writer.
    fn ask_control(&mut self, request: ControlRequest) -> Result<(), SubmitBlock> {
        let refused = match self.writer.try_send_control(request) {
            Ok(()) => return Ok(()),
            Err(refused) => refused,
        };
        Err(match refused {
            TrySendError::Full(_) => SubmitBlock::QueueFull,
            TrySendError::Disconnected(_) => {
                self.error = Some(Failure::plain("writer_control_disconnected"));
                SubmitBlock::Closed
            }
        })
    }

    /// Whether one more request whose answer takes a place among the ordinary
    /// ones can leave.
    fn answer_room(&mut self) -> bool {
        self.inflight.len() < self.limits.in_flight && self.writer_reply_room()
    }

    /// Whether the writer's reply storage has room for the answer of a
    /// request other than a read of stored work. The pages' share (`page_quota`)
    /// is reserved whole: their reads are prepaid before the core emits them
    /// (`Runtime::take_page_permit`),
    /// and the other answers keep the rest.
    fn writer_reply_room(&mut self) -> bool {
        #[cfg(test)]
        assert_eq!(
            *self.writer_pending,
            writer_pending_of(
                self.limits.in_flight,
                self.inflight.len(),
                self.will_reads.is_some(),
            ),
            "writer_pending_out_of_step"
        );
        let pending =
            *self.writer_pending + usize::from(self.will_page_waits) + reply_storage_taken();
        if self.inputs.total() + pending < WRITER_INPUTS {
            return true;
        }
        // The answers the lane holds, pages left out: its counter.
        self.inputs.replies() + pending < WRITER_INPUTS
    }

    /// A command of a message: done at once in the store that is memory, else
    /// handed to the writer.
    #[inline]
    pub(super) fn persist<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        if !self.answer_room() {
            return offer.refuse(SubmitBlock::InFlightLimit);
        }
        let id = offer.effect().id();
        let Effect::Persist { command } = offer.effect().effect() else {
            unreachable!("matched by the offer");
        };
        let operation_id = command.recipe.operation();
        let recorded = self.events.records("command_submitted").then(|| {
            let recipe = command.recipe.get();
            (crate::writer::recipe_kind(recipe), recipe_details(recipe))
        });
        let decision = if self.writer.is_direct() {
            let (effect, accepted) = offer.accept();
            let (_, Effect::Persist { command }) = effect.into_parts() else {
                unreachable!("matched Effect::Persist");
            };
            let reply =
                self.writer
                    .apply_persist_direct(command, operation_id, self.pending_work_targets);
            self.inputs.push_back(Input::StoreResult {
                effect: id,
                operation: operation_id,
                reply,
            });
            accepted.into()
        } else {
            let decision = offer.submit_with(|effect| self.ask(effect));
            if matches!(decision, SubmitDecision::Refused(_)) {
                return decision;
            }
            self.inflight.insert(id, operation_id);
            *self.writer_pending += 1;
            decision
        };
        if let Some((kind, details)) = recorded {
            self.submitted(operation_id, kind, details);
        }
        decision
    }

    /// The record of a command that left.
    #[cold]
    fn submitted(&mut self, id: OperationId, kind: &str, details: serde_json::Value) {
        self.tell("command_submitted", || {
            json!({
                "operation": operation(id),
                "command_kind": kind,
                "details": details,
            })
        });
    }

    /// Whether the last connection of `session` closes and has not left yet:
    /// the next one opens the session behind it.
    fn still_closing(&self, session: SessionId) -> bool {
        let closes = (self.incumbents.get(&session))
            .and_then(|last| self.peers.get(last))
            .is_some_and(|peer| peer.closing().is_some());
        #[cfg(test)]
        assert_eq!(
            closes,
            (self.peers.values()).any(|p| p.session == Some(session) && p.closing().is_some()),
            "the last connection of {session:?} is the only one that may close"
        );
        closes
    }

    /// The command of a session: an open of one that its last connection has
    /// not left yet waits.
    pub(super) fn persist_lifecycle(&mut self, effect: OwnedEffect) -> SubmitResult {
        let waits = match effect.effect() {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
                    SessionAction::Open { expected, .. }
                    | SessionAction::OpenAt { expected, .. }
                    | SessionAction::OpenWillAt { expected, .. } => expected
                        .as_ref()
                        .is_some_and(|guard| self.still_closing(guard.session)),
                    _ => false,
                },
                _ => false,
            },
            _ => unreachable!("matched by the offer"),
        };
        if waits {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::QueueFull,
            };
        }
        self.submit_lifecycle(effect)
    }

    /// The outcome of a command is asked: in the lane of the session commands
    /// for one of them, else in the ordinary one.
    pub(super) fn resolve(&mut self, effect: OwnedEffect) -> SubmitResult {
        let id = effect.id();
        let Effect::ResolveAndFence { operation } = effect.effect() else {
            unreachable!("matched by the offer");
        };
        let operation = *operation;
        if self.lifecycle_ops.contains(&operation) {
            return self.submit_lifecycle(effect);
        }
        if self.outbox_lifecycle_resolves.remove(&id) {
            // Already settled (e.g. a late Persist reply finished the
            // operation while this ResolveAndFence waited in the outbox):
            // drop it rather than routing a stale lifecycle probe onto the
            // business lane, even if its Finished record was evicted.
            return done(effect);
        }
        if !self.answer_room() {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::InFlightLimit,
            };
        }
        let sent = self.ask(effect);
        if matches!(sent, SubmitResult::Accepted) {
            self.inflight.insert(id, operation);
            *self.writer_pending += 1;
        }
        sent
    }

    fn submit_lifecycle(&mut self, effect: OwnedEffect) -> SubmitResult {
        let (operation_id, is_resolve) = match effect.effect() {
            Effect::Persist { command } => (command.recipe.operation(), false),
            Effect::ResolveAndFence { operation } => (*operation, true),
            _ => unreachable!("lifecycle effect classified by caller"),
        };
        // Writer-side recovery credit: counts every ResolveAndFence currently
        // queued for or executing inside the writer thread, across all
        // operations and retry deadlines, and releases as soon as the writer
        // finishes executing each probe (independent of lossy outcome
        // replies).
        let full = if is_resolve {
            self.writer.lifecycle_resolve_pending() >= LIFECYCLE_RESOLVE_IN_FLIGHT
        } else {
            self.lifecycle_inflight.len() >= LIFECYCLE_IN_FLIGHT
        };
        // The room of its answer, reserved before the request is accepted:
        // the answer is read whatever the control lane holds, and returns
        // the permit once its input is disposed of. A resolution's
        // operation holds at most `RESOLVES_PER_OPERATION` of them.
        let permit = if full {
            None
        } else if is_resolve {
            self.reply_pools.take(Pool::Resolve, Some(operation_id))
        } else {
            self.reply_pools.take(Pool::Persist, None)
        };
        let Some(permit) = permit else {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::InFlightLimit,
            };
        };
        let id = effect.id();
        let recorded = (self.events.records("command_submitted")).then(|| match effect.effect() {
            Effect::Persist { command } => recipe_details(command.recipe.get()),
            _ => json!({"action":"Resolve"}),
        });
        #[cfg(feature = "model-trace")]
        let traced = trace_lifecycle_submission(
            effect.effect(),
            self.sessions,
            self.limits.capacities().sessions(),
        );
        let request = ControlRequest::Lifecycle(effect, permit);
        let (effect, reason) = match self.writer.try_send_control_quiet(request) {
            Ok(()) => {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| traced);
                self.wake_control = true;
                if is_resolve {
                    // A resolution holds no runtime entry: its writer credit
                    // is the writer's own, and the owner correlates its
                    // answer (ADR 0071).
                    self.outbox_lifecycle_resolves.remove(&id);
                } else {
                    self.lifecycle_inflight.insert(id, operation_id);
                }
                if let Some(details) = recorded {
                    self.submitted(operation_id, "SessionLifecycle", details);
                }
                return SubmitResult::Accepted;
            }
            Err(TrySendError::Full(ControlRequest::Lifecycle(effect, _))) => {
                (effect, SubmitBlock::QueueFull)
            }
            Err(TrySendError::Disconnected(ControlRequest::Lifecycle(effect, _))) => {
                self.error = Some(Failure::plain("writer_control_disconnected"));
                (effect, SubmitBlock::Closed)
            }
            _ => unreachable!("exact control request variant"),
        };
        SubmitResult::NotSubmitted { effect, reason }
    }

    pub(super) fn collect(
        &mut self,
        id: EffectId,
        collection: ReceiptCollection,
    ) -> Result<(), SubmitBlock> {
        // The coordinator's collector slot: its answer is read and
        // selected whatever the control lane holds.
        let permit = (self.reply_pools)
            .take(Pool::Collector, None)
            .ok_or(SubmitBlock::InFlightLimit)?;
        self.ask_control(ControlRequest::Collect {
            effect: id,
            collection,
            permit,
        })?;
        self.tell("receipt_collection_submitted", || {
            let mut details = crate::writer::collection_details(collection);
            details["effect"] = json!(effect_text(id));
            json!({"command_kind":"ReceiptCollection","details":details})
        });
        Ok(())
    }

    /// It follows the session commands sent before it, in their lane
    /// ([`ControlRequest::Wills`]); its page takes the room of an ordinary
    /// answer.
    pub(super) fn load_wills(
        &mut self,
        id: EffectId,
        request: ControlRequest,
    ) -> Result<(), SubmitBlock> {
        if self.will_reads.is_some() || !self.writer_reply_room() {
            return Err(SubmitBlock::InFlightLimit);
        }
        self.ask_control(request)?;
        *self.will_reads = Some(id);
        *self.writer_pending += 1;
        Ok(())
    }

    /// The read is prepaid: its page permit was taken before the core emitted
    /// it, so no room refuses it here, where a refusal would stop the outbox
    /// ahead of the command that frees the payload cache.
    pub(super) fn load_work(&mut self, effect: OwnedEffect) -> SubmitResult {
        let id = effect.id();
        let Effect::LoadWork { session, .. } = effect.effect() else {
            unreachable!("matched by the offer");
        };
        let session = *session;
        let sent = self.ask(effect);
        if matches!(sent, SubmitResult::Accepted) {
            self.work_reads.insert(id, session);
        }
        sent
    }
}

/// The record of a lifecycle effect the coordinator's control lane took,
/// for the trace check of `models/session-open-batch` (ADR 0072 §4): a
/// session open (`SubmitOpen`), with what the coordinator knew of its
/// client then, a resolution (`ResolveAsk`), or another lifecycle command
/// (`SubmitOther`, which that check does not support).
#[cfg(feature = "model-trace")]
fn trace_lifecycle_submission(
    effect: &Effect,
    sessions: &Sessions,
    capacity: usize,
) -> Option<crate::model_trace::Record> {
    use mqttiumd_contract::session::{SessionAction, SessionExpiry};
    let coord = crate::model_trace::Actor::Coord;
    let (id, recipe) = match effect {
        Effect::ResolveAndFence { operation: id } => {
            let obs = json!({"op": crate::model_trace::operation(*id)});
            return Some(crate::model_trace::Record::new(coord, "ResolveAsk", obs));
        }
        Effect::Persist { command } => (command.recipe.operation(), command.recipe.get()),
        _ => return None,
    };
    let open = match recipe {
        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
            SessionAction::Open {
                client_id,
                expected,
                expiry,
                ..
            }
            | SessionAction::OpenAt {
                client_id,
                expected,
                expiry,
                ..
            } => Some((client_id, expected, expiry, false)),
            SessionAction::OpenWillAt {
                client_id,
                expected,
                expiry,
                will,
                ..
            } => Some((client_id, expected, expiry, will.is_some())),
            _ => None,
        },
        _ => None,
    };
    let Some((client, expected, expiry, will)) = open else {
        let obs = json!({"op": crate::model_trace::operation(id)});
        return Some(crate::model_trace::Record::new(coord, "SubmitOther", obs));
    };
    let obs = json!({
        "op": crate::model_trace::operation(id),
        "client": String::from_utf8_lossy(client.as_slice()),
        "creates": expected.is_none(),
        "member": sessions.contains_key(client.as_slice()),
        "sessions": sessions.len(),
        "capacity": capacity,
        "close_followup": !will && *expiry == SessionExpiry::OnDisconnect,
    });
    Some(crate::model_trace::Record::new(coord, "SubmitOpen", obs))
}
