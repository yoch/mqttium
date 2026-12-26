//! How the runtime carries out the effects of the owner: `Sink` hands
//! each one to the writer, a connection, a timer or a queue of inputs,
//! or refuses it with the reason the owner reads.

use super::*;
use crate::emission::{Lent, Taken};
use mqttiumd_contract::live::Qos0Frame;

impl Sink<'_, '_> {
    /// Whether the lane of the frames' ends has room for one more.
    fn terminal_room(&self) -> bool {
        let used = self.terminal_inputs.len().checked_add(self.frames.len());
        used.is_some_and(|used| used < self.limits.terminal_inputs)
    }

    fn push_terminal(&mut self, input: Input) {
        if let Some(id) = Runtime::terminal_effect(&input) {
            *self.terminal_effects.get_or_insert_default(id) += 1;
        }
        self.terminal_inputs.push_back(input);
    }

    /// Whether the writer's reply storage has room for the answer of a
    /// request other than a read of stored work. Without delivery shards
    /// the pages' share (`page_quota`) is reserved whole: their reads are
    /// prepaid before the core emits them (`Runtime::take_page_permit`),
    /// and the other answers keep the rest.
    fn writer_reply_room(&mut self) -> bool {
        #[cfg(test)]
        assert_eq!(
            *self.writer_pending,
            super::writer_pending_of(
                self.shards_active,
                self.limits.in_flight,
                self.work_reads.len(),
                self.inflight.len(),
                self.will_reads.is_some(),
            ),
            "writer_pending_out_of_step"
        );
        let pending = *self.writer_pending + super::reply_storage_taken();
        if self.inputs.total() + pending < WRITER_INPUTS {
            return true;
        }
        // The answers the lane holds, pages left out: its counter.
        self.inputs.replies() + pending < WRITER_INPUTS
    }
}
fn recipe_touches_routes(recipe: &Recipe) -> bool {
    match recipe {
        Recipe::AnnotatedPublication(value) => recipe_touches_routes(value.inner.as_ref()),
        Recipe::WithClaims(value) => recipe_touches_routes(value.inner.as_ref()),
        Recipe::AdmitPublication(_)
        | Recipe::ClaimedPublication(_)
        | Recipe::MultiClaimedPublication(_)
        | Recipe::RetainedPublication(_)
        | Recipe::RetainedQos0(_)
        | Recipe::WideAdmit(_)
        | Recipe::WideRetainedQos0(_)
        | Recipe::ExpiringPublication(_)
        | Recipe::UpdateSubscriptions(_)
        | Recipe::ReplaySubscriptions(_)
        | Recipe::TimedReplaySubscriptions(_)
        | Recipe::WillPublication(_)
        | Recipe::WideWill(_) => true,
        _ => false,
    }
}

impl Sink<'_, '_> {
    fn submit_lifecycle(&mut self, effect: OwnedEffect) -> SubmitResult {
        let (operation_id, is_resolve) = match effect.effect() {
            Effect::Persist { command } => (command.recipe.operation(), false),
            Effect::ResolveAndFence { operation } => (*operation, true),
            _ => unreachable!("lifecycle effect classified by caller"),
        };
        if is_resolve {
            // Writer-side recovery credit: counts every ResolveAndFence
            // currently queued for or executing inside the writer thread,
            // across all operations and retry deadlines, and releases as soon
            // as the writer finishes executing each probe (independent of
            // lossy outcome replies).
            if self.writer.lifecycle_resolve_pending() >= LIFECYCLE_RESOLVE_IN_FLIGHT {
                return SubmitResult::NotSubmitted {
                    effect,
                    reason: SubmitBlock::InFlightLimit,
                };
            }
        } else if self.lifecycle_inflight.len() >= LIFECYCLE_IN_FLIGHT {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::InFlightLimit,
            };
        }
        // The room of its answer, reserved before the request is accepted:
        // the answer is read whatever the control lane holds, and returns
        // the permit once its input is disposed of. A resolution's
        // operation holds at most `RESOLVES_PER_OPERATION` of them.
        let pool = if is_resolve {
            crate::writer::permits::Pool::Resolve
        } else {
            crate::writer::permits::Pool::Persist
        };
        let Some(permit) = self
            .reply_pools
            .take(pool, is_resolve.then_some(operation_id))
        else {
            return SubmitResult::NotSubmitted {
                effect,
                reason: SubmitBlock::InFlightLimit,
            };
        };
        let id = effect.id();
        let record_submitted = self.events.records("command_submitted");
        let details = record_submitted.then(|| match effect.effect() {
            Effect::Persist { command } => recipe_details(command.recipe.get()),
            _ => json!({"action":"Resolve"}),
        });
        #[cfg(feature = "model-trace")]
        let traced = trace_lifecycle_submission(
            effect.effect(),
            self.sessions,
            self.limits.capacities().sessions(),
        );
        match self
            .writer
            .try_send_control_quiet(ControlRequest::Lifecycle(effect, permit))
        {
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
                if let Some(details) = details
                    && self
                        .events
                        .emit(
                            "command_submitted",
                            json!({
                                "operation": operation(operation_id),
                                "command_kind": "SessionLifecycle",
                                "details": details,
                            }),
                        )
                        .is_err()
                {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                SubmitResult::Accepted
            }
            Err(TrySendError::Full(ControlRequest::Lifecycle(effect, _))) => {
                SubmitResult::NotSubmitted {
                    effect,
                    reason: SubmitBlock::QueueFull,
                }
            }
            Err(TrySendError::Disconnected(ControlRequest::Lifecycle(effect, _))) => {
                self.error = Some(Failure::plain("writer_control_disconnected"));
                SubmitResult::NotSubmitted {
                    effect,
                    reason: SubmitBlock::Closed,
                }
            }
            _ => unreachable!("exact control request variant"),
        }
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

#[cfg(feature = "test-hooks")]
impl Sink<'_, '_> {
    pub(super) fn release_qos0(&mut self) {
        let Some(front) = self.emission_barriers.front_mut() else {
            return;
        };
        if !front.released {
            let Some(dir) = &self.hooks.directory else {
                self.error = Some(Failure::plain("hook_directory"));
                return;
            };
            let release = dir.join(format!("release-{}", front.point));
            if release.exists() {
                if std::fs::remove_file(release).is_err() {
                    self.error = Some(Failure::plain("hook_release"));
                    return;
                }
                front.released = true;
            } else if crate::mono::since(front.since) > Duration::from_secs(30) {
                self.error = Some(Failure::plain("hook_deadline"));
                return;
            } else {
                return;
            }
        }
        let held = self
            .emission_barriers
            .pop_front()
            .expect("checked bounded queue");
        self.releasing_qos0 = true;
        let result = self.try_submit(held.effect);
        self.releasing_qos0 = false;
        if let SubmitResult::NotSubmitted { effect, .. } = result {
            self.emission_barriers.push_front(HeldEmission {
                point: held.point,
                effect,
                since: held.since,
                released: true,
            });
        }
    }
}
impl EffectSink for Sink<'_, '_> {
    fn offer<'o>(
        &mut self,
        offer: mqttiumd_contract::effects::EffectOffer<'o>,
    ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
        let id = offer.effect().id();
        if self.error.is_some() {
            return offer.refuse(SubmitBlock::Closed);
        }
        // Applying a cache fact or shutting down a transport belongs between
        // effects: a later Persist/CONNACK must not race this dispatch tail.
        if self.session_change.is_some() || !self.close.is_empty() {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        match offer.effect().effect() {
            Effect::EmitQos0 {
                expiry,
                properties,
                connection,
                frame,
                cause,
                retain,
                topic,
                payload,
            } => {
                let (connection, origin, live) = (*connection, frame.origin(), frame.is_live());
                // A live message has no place among `frames`: only its loss
                // is reported, and by itself (`net::LiveEnd`).
                if !self.terminal_room() || !live && self.frames.len() >= self.limits.frames {
                    return offer.refuse(SubmitBlock::QueueFull);
                }
                #[cfg(feature = "test-hooks")]
                if let Qos0Origin::Consumed {
                    operation: id_op, ..
                } = origin
                    && self.hooks.pause.iter().any(|p| p == "consume.emission")
                    && !self.releasing_qos0
                {
                    if self.emission_barriers.len() >= IN_FLIGHT {
                        return offer.refuse(SubmitBlock::QueueFull);
                    }
                    if self
                        .events
                        .emit(
                            "barrier_hit",
                            json!({
                                "point": "consume.emission",
                                "command_kind": "Consume",
                                "operation": operation(id_op),
                            }),
                        )
                        .is_err()
                    {
                        self.error = Some(Failure::plain("events_unavailable"));
                        return offer.refuse(SubmitBlock::Closed);
                    }
                    let (effect, accepted) = offer.accept();
                    self.emission_barriers.push_back(HeldEmission {
                        point: "consume.emission",
                        effect,
                        since: crate::mono::now(),
                        released: false,
                    });
                    return accepted.into();
                }
                let generation = connection.generation;
                let mut before = FrameLink::NONE;
                // What a live message that no frame carries held.
                let mut lost = None;
                let lose = |effect: OwnedEffect| match effect.into_parts().1 {
                    Effect::EmitQos0 {
                        frame: Qos0Frame::Live(live),
                        ..
                    } => Some(live),
                    _ => None,
                };
                let (result, decision) = if let Some(peer) =
                    self.peers.get_mut(&generation).filter(|p| {
                        p.closing().is_none()
                            && self.bindings.get(&connection.session) == Some(&generation)
                    }) {
                    let version = peer.version.unwrap_or_default();
                    let expiry_val = expiry.as_deref().copied();
                    match codec::encode_qos0_segments(
                        version,
                        topic,
                        payload,
                        *retain
                            && (version == Version::V5
                                || peer.bridge
                                || *cause == DeliveryCause::RetainedReplay
                                || codec::legacy_live_retain_kept()),
                        expiry_val.map(|value| value.interval),
                        properties.as_deref(),
                    ) {
                        Ok(encoded) if encoded.total_len <= peer.max_packet_bytes() => {
                            let write_expiry = expiry_val.map(|expiry| {
                                Box::new(net::WriteExpiry {
                                    expiry,
                                    value_offset: encoded.expiry_value_offset,
                                    started: false,
                                })
                            });
                            let replay = *cause == DeliveryCause::RetainedReplay;
                            let mut result = Ok(());
                            let report = if live && !self.events.records("frame_written") {
                                net::WriteReport::None
                            } else {
                                net::WriteReport::Complete
                            };
                            // The payload moves from the emission into its
                            // frame; a refused frame gives it back (`Lent`).
                            let decision = offer.submit_with(|effect| {
                                let Ok((
                                    lent,
                                    Taken {
                                        payload,
                                        live: frame,
                                    },
                                )) = Lent::take(effect)
                                else {
                                    unreachable!("matched Effect::EmitQos0");
                                };
                                #[cfg(feature = "test-hooks")]
                                let duplicate = if MUTANT_REPLAY_QOS0
                                    && matches!(origin, Qos0Origin::Consumed { .. })
                                {
                                    Some((encoded.header.clone(), payload.clone()))
                                } else {
                                    None
                                };
                                let sent = peer.io.try_send_outgoing(net::Write {
                                    expiry: write_expiry,
                                    correlation: Some((id, connection)),
                                    bytes: encoded.header,
                                    payload,
                                    report,
                                    live: frame,
                                });
                                #[cfg(feature = "test-hooks")]
                                if sent.is_ok()
                                    && let Some((bytes, payload)) = duplicate
                                {
                                    let _ = peer.io.try_send_outgoing(net::Write {
                                        expiry: None,
                                        correlation: None,
                                        bytes,
                                        payload,
                                        report: net::WriteReport::None,
                                        live: None,
                                    });
                                }
                                let (frame, reason) = match sent {
                                    Ok(()) => {
                                        if live {
                                            peer.live_given = true;
                                        } else {
                                            before = peer.last_frame.follow(id);
                                        }
                                        return SubmitResult::Accepted;
                                    }
                                    Err(TrySendError::Full(frame)) => {
                                        (frame, Qos0DropReason::OutputSaturated)
                                    }
                                    Err(TrySendError::Disconnected(frame)) => {
                                        (frame, Qos0DropReason::ConnectionClosed)
                                    }
                                };
                                let taken = Taken::from(frame);
                                if replay && reason == Qos0DropReason::OutputSaturated {
                                    return SubmitResult::NotSubmitted {
                                        effect: lent.restore(taken),
                                        reason: SubmitBlock::TransportBackpressure,
                                    };
                                }
                                lost = taken.live;
                                result = Err(reason);
                                SubmitResult::Accepted
                            });
                            if matches!(
                                decision,
                                mqttiumd_contract::effects::SubmitDecision::Refused(_)
                            ) {
                                return decision;
                            }
                            (result, decision)
                        }
                        _ => (
                            Err(Qos0DropReason::PacketTooLarge),
                            offer.submit_with(|effect| {
                                lost = lose(effect);
                                SubmitResult::Accepted
                            }),
                        ),
                    }
                } else {
                    (
                        Err(Qos0DropReason::ConnectionClosed),
                        offer.submit_with(|effect| {
                            lost = lose(effect);
                            SubmitResult::Accepted
                        }),
                    )
                };
                match result {
                    Ok(()) => {
                        if !live {
                            self.frames.insert(
                                id,
                                PendingFrame {
                                    connection,
                                    kind: FrameKind::Publish0,
                                    packet_id: None,
                                    receive_serial: None,
                                    terminal: None,
                                    wire_released: false,
                                    was_retained: false,
                                    before,
                                },
                            );
                        }
                        if self
                            .events
                            .emit_with("frame_queued", || {
                                json!({
                                    "connection": generation.get().to_string(),
                                    "details": {
                                        "packet_kind": "PUBLISH",
                                        "qos": 0,
                                        "origin": qos0_origin(origin),
                                        "effect": effect_text(id),
                                    },
                                })
                            })
                            .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                    }
                    Err(reason) => self.push_terminal(match lost {
                        Some(live) => {
                            let (origin, bytes) = (live.origin(), live.carried());
                            self.live.add(live.end());
                            Input::LiveRefused {
                                connection,
                                origin,
                                bytes,
                                reason,
                            }
                        }
                        None => Input::Qos0EmitRefused {
                            effect: id,
                            connection,
                            reason,
                        },
                    }),
                }
                decision
            }
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::SessionLifecycle(_)) =>
            {
                offer.submit_with(|effect| self.submit_cold(effect))
            }
            Effect::Persist { command } => {
                if self.inflight.len() >= self.limits.in_flight || !self.writer_reply_room() {
                    return offer.refuse(SubmitBlock::InFlightLimit);
                }
                let operation_id = command.recipe.operation();
                let record_submitted = self.events.records("command_submitted");
                let submitted_meta = record_submitted.then(|| {
                    (
                        crate::writer::recipe_kind(command.recipe.get()),
                        recipe_details(command.recipe.get()),
                    )
                });
                #[cfg(feature = "test-hooks")]
                if MUTANT_EARLY_QOS0
                    && let Recipe::ConsumeDelivery(c) = command.recipe.get()
                    && let Some(item) = self.work_cache.get(&c.delivery)
                    && let Some(g) = self.bindings.get(&c.target)
                    && let Some(peer) = self.peers.get(g)
                    && let Ok(bytes) = codec::encode_qos0(&item.topic, &item.payload)
                {
                    let _ = peer.io.try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    });
                }
                #[cfg(feature = "test-hooks")]
                let early_finish = if MUTANT_EARLY_FINISH
                    && let Recipe::FinishDelivery(f) = command.recipe.get()
                {
                    Some(Input::StoreResult {
                        effect: id,
                        operation: operation_id,
                        reply: StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished {
                                delivery: f.delivery,
                                target: f.target,
                                packet_id: f.packet_id,
                                claim: f.claim,
                            },
                        )),
                    })
                } else {
                    None
                };
                #[cfg(feature = "test-hooks")]
                if MUTANT_EARLY_OUTGOING
                    && let Recipe::ClaimDelivery(c) = command.recipe.get()
                    && let Some(item) = self.work_cache.get(&c.delivery)
                    && let Some(generation) = self.bindings.get(&c.target)
                    && let Some(peer) = self.peers.get(generation)
                    && let Ok(bytes) =
                        codec::encode_publish(c.packet_id, &item.topic, &item.payload, false)
                {
                    let _ = peer.io.try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    });
                }
                #[cfg(feature = "test-hooks")]
                if MUTANT_EARLY_ACK
                    && let mqttiumd_contract::command::Recipe::AdmitPublication(admission) =
                        command.recipe.get()
                    && admission.qos == mqttiumd_contract::packet::Qos::ExactlyOnce
                    && let Some(p) = self.peers.values().find(|p| {
                        p.receiving_serial(admission.source.packet_id.get())
                            .is_some()
                    })
                {
                    let _ = p.io.try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(
                            codec::encode(OutboundFrame::Pubrec {
                                packet_id: admission.source.packet_id,
                                reason: mqttiumd_contract::packet::AckReason::Success,
                            })
                            .unwrap_or_default(),
                        ),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    });
                }
                #[cfg(feature = "test-hooks")]
                if MUTANT_EARLY_PUBACK
                    && let mqttiumd_contract::command::Recipe::AdmitPublication(admission) =
                        command.recipe.get()
                    && admission.qos == mqttiumd_contract::packet::Qos::AtLeastOnce
                    && let Some(p) = self.peers.values().find(|p| {
                        p.receiving_serial(admission.source.packet_id.get())
                            .is_some()
                    })
                {
                    let _ = p.io.try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(
                            codec::encode(OutboundFrame::Puback {
                                packet_id: admission.source.packet_id,
                                reason: mqttiumd_contract::packet::PubackReason::Success,
                            })
                            .unwrap_or_default(),
                        ),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    });
                }
                if self.writer.is_direct() {
                    let (effect, accepted) = offer.accept();
                    let (id, Effect::Persist { command }) = effect.into_parts() else {
                        unreachable!("matched Effect::Persist");
                    };
                    let reply = self.writer.apply_persist_direct(
                        command,
                        operation_id,
                        self.pending_work_targets,
                    );
                    self.inputs.push_back(Input::StoreResult {
                        effect: id,
                        operation: operation_id,
                        reply,
                    });
                    if let Some((command_kind, details)) = submitted_meta
                        && self
                            .events
                            .emit(
                                "command_submitted",
                                json!({
                                    "operation": operation(operation_id),
                                    "command_kind": command_kind,
                                    "details": details,
                                }),
                            )
                            .is_err()
                    {
                        self.error = Some(Failure::plain("events_unavailable"));
                    }
                    return accepted.into();
                }
                let touches_routes = recipe_touches_routes(command.recipe.get());
                #[cfg(feature = "model-trace")]
                let lease_submit =
                    crate::delivery_shard::lease_trace::coord_traced().and_then(|traced| {
                        crate::delivery_shard::lease_trace::submitted(command.recipe.get(), traced)
                    });
                offer.submit_with(
                    |effect| match self.writer.try_send(Request::Effect(effect)) {
                        Ok(()) => {
                            #[cfg(feature = "model-trace")]
                            if let Some(obs) = lease_submit {
                                crate::model_trace::emit_in("lease", || {
                                    crate::delivery_shard::lease_trace::coord("Submit", obs)
                                });
                            }
                            self.inflight.insert(id, operation_id);
                            *self.writer_pending += 1;
                            if touches_routes {
                                self.inflight_route_ops.insert(id, ());
                            }
                            #[cfg(feature = "test-hooks")]
                            if let Some(input) = early_finish {
                                self.inputs.push_back(input);
                            }
                            if let Some((command_kind, details)) = submitted_meta
                                && self
                                    .events
                                    .emit(
                                        "command_submitted",
                                        json!({
                                            "operation": operation(operation_id),
                                            "command_kind": command_kind,
                                            "details": details,
                                        }),
                                    )
                                    .is_err()
                            {
                                self.error = Some(Failure::plain("events_unavailable"));
                            }
                            SubmitResult::Accepted
                        }
                        Err(TrySendError::Full(Request::Effect(effect))) => {
                            SubmitResult::NotSubmitted {
                                effect,
                                reason: SubmitBlock::QueueFull,
                            }
                        }
                        Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                            self.error = Some(Failure::plain("writer_disconnected"));
                            SubmitResult::NotSubmitted {
                                effect,
                                reason: SubmitBlock::Closed,
                            }
                        }
                        _ => unreachable!(),
                    },
                )
            }
            Effect::EmitFrame {
                connection,
                frame,
                publish_order,
                pubrel,
            } => {
                let (connection, frame) = (*connection, *frame);
                let receive_serial = *publish_order;
                let terminal = match frame {
                    OutboundFrame::Puback { .. } => Some(Terminal::Puback),
                    OutboundFrame::Pubcomp { .. } => Some(Terminal::Pubcomp),
                    OutboundFrame::Pubrec { reason, .. }
                        if reason != mqttiumd_contract::packet::AckReason::Success =>
                    {
                        Some(Terminal::RejectedPubrec)
                    }
                    _ => None,
                };
                let generation = connection.generation;
                let (kind, packet_id) = frame_info(frame);
                if self
                    .terminal_inputs
                    .len()
                    .checked_add(self.frames.len())
                    .is_none_or(|used| used >= self.limits.terminal_inputs)
                    || self.frames.len() >= self.limits.frames
                {
                    return offer.refuse(SubmitBlock::QueueFull);
                }
                let Some(peer) = self.peers.get_mut(&generation).filter(|peer| {
                    peer.closing().is_none()
                        && self.bindings.get(&connection.session) == Some(&generation)
                }) else {
                    if self
                        .events
                        .emit_with("frame_failed", || {
                            json!({
                                "connection": generation.get().to_string(),
                                "details": {
                                    "effect": effect_text(id),
                                    "packet_kind": kind.as_str(),
                                    "code": "unusable_generation",
                                },
                            })
                        })
                        .is_err()
                    {
                        self.error = Some(Failure::plain("events_unavailable"));
                    }
                    if pubrel.is_some() {
                        self.unsent(generation, id);
                    }
                    self.push_terminal(Input::FrameResult {
                        effect: id,
                        connection,
                        progress: FrameProgress::Failed,
                    });
                    return offer.accept_mut(|_| {});
                };
                // The answer of one unit request of a larger SUBSCRIBE or
                // UNSUBSCRIBE: it is kept for the one acknowledgement of
                // the whole request and reported to the core as written.
                if matches!(kind, FrameKind::Suback | FrameKind::Unsuback)
                    && let Some(cold) = peer.cold.as_deref_mut()
                {
                    // An end that reached its limit gave up the rest of such
                    // a request: a part of its answer is no answer.
                    let given_up = cold.end_wait.as_ref().is_some_and(|w| w.since.is_none());
                    let part_of = matches!(frame, OutboundFrame::Unsuback { .. });
                    let part = cold.requests.as_mut().filter(|requests| {
                        requests.awaiting
                            && Some(requests.left.packet_id.get()) == packet_id
                            && requests.left.unsubscribe == part_of
                    });
                    if given_up || part.is_some() {
                        let version = peer.version.unwrap_or_default();
                        let Ok(bytes) = codec::encode_for(version, frame) else {
                            self.close.push((generation, "failure_without_wire_ack"));
                            return offer.refuse(SubmitBlock::Closed);
                        };
                        if let Some(requests) = part {
                            requests
                                .codes
                                .extend_from_slice(codec::filter_ack_codes(version, &bytes));
                            requests.awaiting = false;
                        }
                        self.push_terminal(Input::FrameResult {
                            effect: id,
                            connection,
                            progress: FrameProgress::Written {
                                confirmed: bytes.len() as u64,
                                total: bytes.len() as u64,
                            },
                        });
                        return offer.accept_mut(|_| {});
                    }
                }
                let bytes = match codec::encode_frame_bytes(peer.version.unwrap_or_default(), frame)
                {
                    #[cfg(feature = "mutants")]
                    Ok(bytes)
                        if bytes.len() > peer.max_packet_bytes()
                            && crate::mutant::active(
                                crate::mutant::Mutant::SinkSizeCheckLifted,
                            ) =>
                    {
                        bytes
                    }
                    Ok(bytes) if bytes.len() <= peer.max_packet_bytes() => bytes,
                    Err(error) if error.code() == "AckNotEncodableInMqtt311" => {
                        let code = if matches!(
                            frame,
                            OutboundFrame::Puback {
                                reason: mqttiumd_contract::packet::PubackReason::QuotaExceeded,
                                ..
                            } | OutboundFrame::Pubrec {
                                reason: mqttiumd_contract::packet::AckReason::QuotaExceeded,
                                ..
                            }
                        ) {
                            "capacity_exceeded"
                        } else {
                            "failure_without_wire_ack"
                        };
                        self.close.push((generation, code));
                        return offer.refuse(SubmitBlock::Closed);
                    }
                    _ => {
                        self.close.push((generation, "outgoing_queue_full"));
                        return offer.refuse(SubmitBlock::Closed);
                    }
                };
                // The CONNACK of an assigned ClientID carries it (0x12), and
                // the values the broker uses in place of the client's (0x11,
                // 0x13); the CONNECT was refused if the client's Maximum
                // Packet Size could not hold them (`Runtime::connack_size`).
                let bytes = match frame {
                    OutboundFrame::Connack { session_present } => {
                        // Read, not taken: a CONNACK the output does not take
                        // now is offered again with them (they are cleared
                        // once it enters the output).
                        let (assigned, values) = peer.cold.as_ref().map_or((None, None), |cold| {
                            (cold.assigned_client_id.clone(), cold.connack_values)
                        });
                        let values = values.unwrap_or_default();
                        if assigned.is_none() && values == super::ConnackValues::default() {
                            bytes
                        } else {
                            match codec::encode_connack(
                                peer.version.unwrap_or_default(),
                                &codec::ConnackInfo {
                                    session_present,
                                    assigned_client_id: assigned
                                        .as_ref()
                                        .map(SharedBytes::as_slice),
                                    session_expiry: values.session_expiry,
                                    server_keep_alive: values.server_keep_alive,
                                },
                            ) {
                                Ok(with_values) if with_values.len() <= peer.max_packet_bytes() => {
                                    with_values
                                }
                                _ => {
                                    self.close.push((generation, "outgoing_queue_full"));
                                    return offer.refuse(SubmitBlock::Closed);
                                }
                            }
                        }
                    }
                    _ => bytes,
                };
                #[cfg(feature = "mutants")]
                let bytes =
                    crate::mutant::after_size_check(peer.version.unwrap_or_default(), frame, bytes);
                // `max_inflight_messages` and `max_packet_size`: the CONNACK
                // announces them.
                let settings = &self.limits.settings;
                let (window, packet) = (settings.window(), settings.announced_packet_bytes());
                let defaults = (
                    crate::settings::DEFAULT_INFLIGHT,
                    codec::ANNOUNCED_PACKET_BYTES,
                );
                let bytes = if (window, packet) != defaults
                    && matches!(frame, OutboundFrame::Connack { .. })
                {
                    codec::announcing(bytes.as_slice(), window, packet).unwrap_or(bytes)
                } else {
                    bytes
                };
                let report = if cfg!(any(test, feature = "test-hooks")) && terminal.is_some() {
                    net::WriteReport::CompleteAndWireProgress
                } else {
                    net::WriteReport::Complete
                };
                let write = net::Write {
                    expiry: None,
                    correlation: Some((id, connection)),
                    bytes,
                    payload: None,
                    report,
                    live: None,
                };
                let sent = if self.shards_active && kind == FrameKind::Suback {
                    peer.io.try_send_suback(write)
                } else {
                    peer.io.try_send_outgoing(write)
                };
                match sent {
                    Ok(()) => {
                        if kind == FrameKind::Connack {
                            #[cfg(debug_assertions)]
                            if let Some((now, started, span)) = self.budget {
                                debug_assert!(
                                    !peer.connect_taken()
                                        || peer.connect_at(started, span).is_none_or(|at| now < at),
                                    "the CONNACK of connection {} entered its output past its budget",
                                    generation.get()
                                );
                            }
                            if let Some(cold) = peer.cold.as_mut() {
                                cold.assigned_client_id = None;
                                cold.connack_values = None;
                            }
                            // Pipeline processing starts only after the core's
                            // CONNACK occupies the ordered socket output queue.
                            peer.pending = false;
                            self.mark_pending_peers.push(generation);
                            // Readiness is effective only after the ordered
                            // CONNACK enters the bounded writer queue. The
                            // earlier cache-install fence deliberately kept
                            // this destination ineligible for discovery.
                            // Its work notification takes an ordinary place
                            // if one is free, else waits with the others
                            // for one (`Runtime::queue_work`): the CONNACK
                            // never waits for the ordinary lane, whose
                            // packets may wait for the box it holds.
                            let session = connection.session;
                            if self.shards_active {
                                self.shard_attach_ready.push(connection);
                            } else if ordinary_room(
                                self.inputs,
                                self.ordinary_reserved,
                                self.limits.ordinary_inputs,
                            ) == 0
                            {
                                if self.pending_work.len() < self.limits.capacities().sessions() {
                                    self.pending_work.push_back(session);
                                }
                            } else if self.queued_work_sessions.insert(session) {
                                self.inputs.push_back(Input::WorkAvailable { session });
                            }
                        } else if self.shards_active && kind == FrameKind::Suback {
                            self.shard_suback_ready.push(connection.session);
                        }
                        self.frames.insert(
                            id,
                            PendingFrame {
                                connection,
                                kind,
                                packet_id,
                                receive_serial,
                                terminal,
                                wire_released: false,
                                was_retained: peer.submitted_output(id),
                                before: peer.last_frame.follow(id),
                            },
                        );
                        if kind != FrameKind::Pingresp
                            && self
                                .events
                                .emit_with("frame_queued", || {
                                    json!({
                                        "connection": generation.get().to_string(),
                                        "details": {
                                            "packet_kind": kind.as_str(),
                                            "effect": effect_text(id),
                                            "packet_id": packet_id.unwrap_or(0),
                                        },
                                    })
                                })
                                .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        offer.accept_mut(|_| {})
                    }
                    Err(TrySendError::Full(_)) => {
                        self.mark_pending_peers.push(generation);
                        if peer.cold_mut().blocked_output.replace(id) != Some(id)
                            && self
                                .events
                                .emit_with("effect_retained", || {
                                    json!({
                                        "connection": generation.get().to_string(),
                                        "details": {
                                            "code": "output_queue_full",
                                            "effect": effect_text(id),
                                            "packet_kind": kind.as_str(),
                                        },
                                    })
                                })
                                .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        offer.refuse(SubmitBlock::TransportBackpressure)
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        self.close.push((generation, "outgoing_queue_full"));
                        // A failure of the transport (`Runtime::close_at_transport_end`).
                        self.output_ended.push(generation);
                        offer.refuse(SubmitBlock::Closed)
                    }
                }
            }
            Effect::ArmDeadline { token, after } => {
                if self.timers.len() >= self.limits.timers {
                    return offer.refuse(SubmitBlock::QueueFull);
                }
                let Some(due) = crate::mono::now().checked_add(Duration::from_millis(after.get()))
                else {
                    self.error = Some(Failure::plain("timer_overflow"));
                    return offer.refuse(SubmitBlock::Closed);
                };
                self.timers.insert(*token, due);
                offer.accept_mut(|_| {})
            }
            Effect::EmitPublish {
                expiry,
                properties,
                report,
                connection,
                delivery,
                cause,
                qos,
                packet_id,
                claim,
                topic,
                payload,
                dup,
                retain,
            } => {
                let (connection, delivery, packet_id, claim, dup, retain) =
                    (*connection, *delivery, *packet_id, *claim, *dup, *retain);
                #[cfg(feature = "test-hooks")]
                if self
                    .hooks
                    .pause
                    .iter()
                    .any(|point| point == "publish.emission")
                    && !self.releasing_qos0
                {
                    if self.emission_barriers.len() >= IN_FLIGHT {
                        return offer.refuse(SubmitBlock::QueueFull);
                    }
                    if self
                        .events
                        .emit(
                            "barrier_hit",
                            json!({
                                "point": "publish.emission",
                                "command_kind": "Claim",
                                "operation": operation(claim),
                                "details": {"delivery": delivery_text(delivery)},
                            }),
                        )
                        .is_err()
                    {
                        self.error = Some(Failure::plain("events_unavailable"));
                        return offer.refuse(SubmitBlock::Closed);
                    }
                    let (effect, accepted) = offer.accept();
                    self.emission_barriers.push_back(HeldEmission {
                        point: "publish.emission",
                        effect,
                        since: crate::mono::now(),
                        released: false,
                    });
                    return accepted.into();
                }
                if self
                    .terminal_inputs
                    .len()
                    .checked_add(self.frames.len())
                    .is_none_or(|used| used >= self.limits.terminal_inputs)
                    || self.frames.len() >= self.limits.frames
                {
                    return offer.refuse(SubmitBlock::QueueFull);
                }
                let generation = connection.generation;
                let Some(peer) = self.peers.get_mut(&generation).filter(|p| {
                    p.closing().is_none()
                        && self.bindings.get(&connection.session) == Some(&generation)
                }) else {
                    if self
                        .events
                        .emit_with("frame_failed", || {
                            json!({
                                "connection": generation.get().to_string(),
                                "details": {"effect": effect_text(id), "packet_kind": "PUBLISH",
                                            "code": "unusable_generation"}
                            })
                        })
                        .is_err()
                    {
                        self.error = Some(Failure::plain("events_unavailable"));
                    }
                    self.unsent(generation, id);
                    self.push_terminal(Input::FrameResult {
                        effect: id,
                        connection,
                        progress: FrameProgress::Failed,
                    });
                    return offer.accept_mut(|_| {});
                };
                let version = peer.version.unwrap_or_default();
                let retain = retain
                    && (version == Version::V5
                        || peer.bridge
                        || *cause == DeliveryCause::RetainedReplay
                        || codec::legacy_live_retain_kept());
                let expiry_val = expiry.as_deref().copied();
                let encoded = match codec::encode_delivery_segments(
                    version,
                    (packet_id, *qos),
                    topic,
                    payload,
                    dup,
                    retain,
                    expiry_val.map(|value| value.interval),
                    properties.as_deref(),
                ) {
                    Ok(encoded) if encoded.total_len <= peer.max_packet_bytes() => encoded,
                    _ => {
                        self.close.push((generation, "outgoing_packet_limit"));
                        return offer.refuse(SubmitBlock::Closed);
                    }
                };
                let write_expiry = expiry_val.map(|expiry| {
                    Box::new(net::WriteExpiry {
                        expiry,
                        value_offset: encoded.expiry_value_offset,
                        started: dup,
                    })
                });
                let written = if self.events.records("frame_written") {
                    net::WriteReport::Complete
                } else if *report || write_expiry.is_some() || peer.blocked_output() == Some(id) {
                    net::WriteReport::Room
                } else {
                    net::WriteReport::None
                };
                let track_written = written != net::WriteReport::None;
                let mut sent = Ok(());
                // The payload moves from the emission into its frame; a
                // refused frame gives it back (`Lent`).
                let decision = offer.submit_with(|effect| {
                    let Ok((lent, Taken { payload, .. })) = Lent::take(effect) else {
                        unreachable!("matched Effect::EmitPublish");
                    };
                    let (frame, reason) = match peer.io.try_send_outgoing(net::Write {
                        expiry: write_expiry,
                        correlation: track_written.then_some((id, connection)),
                        bytes: encoded.header,
                        payload,
                        report: written,
                        live: None,
                    }) {
                        Ok(()) => return SubmitResult::Accepted,
                        Err(TrySendError::Full(frame)) => {
                            (frame, SubmitBlock::TransportBackpressure)
                        }
                        Err(TrySendError::Disconnected(frame)) => (frame, SubmitBlock::Closed),
                    };
                    sent = Err(reason);
                    SubmitResult::NotSubmitted {
                        effect: lent.restore(frame.into()),
                        reason,
                    }
                });
                match sent {
                    Ok(()) => {
                        let was_retained = peer.submitted_output(id);
                        if track_written {
                            self.frames.insert(
                                id,
                                PendingFrame {
                                    connection,
                                    kind: FrameKind::Publish,
                                    packet_id: Some(packet_id.get()),
                                    receive_serial: None,
                                    terminal: None,
                                    wire_released: false,
                                    was_retained,
                                    before: peer.last_frame.follow(id),
                                },
                            );
                        }
                        if self
                            .events
                            .emit_with("frame_queued", || {
                                json!({
                                    "connection": generation.get().to_string(),
                                    "details": {
                                        "packet_kind": "PUBLISH",
                                        "effect": effect_text(id),
                                        "delivery": delivery_text(delivery),
                                        "target": connection.session.get().to_string(),
                                        "packet_id": packet_id.get(),
                                        "claim": operation_text(claim),
                                        "dup": dup,
                                        "retain": retain,
                                    },
                                })
                            })
                            .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        decision
                    }
                    Err(SubmitBlock::TransportBackpressure) => {
                        self.mark_pending_peers.push(generation);
                        if peer.cold_mut().blocked_output.replace(id) != Some(id)
                            && self
                                .events
                                .emit_with("effect_retained", || {
                                    json!({
                                        "connection": generation.get().to_string(),
                                        "details": {
                                            "code": "output_queue_full",
                                            "effect": effect_text(id),
                                            "packet_kind": "PUBLISH",
                                        },
                                    })
                                })
                                .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        decision
                    }
                    Err(_) => {
                        self.close.push((generation, "outgoing_queue_full"));
                        // The output lane has ended: a failure of the
                        // transport (`Runtime::close_at_transport_end`).
                        self.output_ended.push(generation);
                        decision
                    }
                }
            }
            _ => offer.submit_with(|effect| self.submit_cold(effect)),
        }
    }
}

impl Sink<'_, '_> {
    /// The frame `id` of a delivery is given up: its connection closes
    /// (`Runtime::ack_target`).
    fn unsent(&mut self, generation: ConnectionGeneration, id: EffectId) {
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            && cold.closing.is_some()
        {
            cold.unsent_from.get_or_insert(id.sequence);
        }
    }

    /// The effects of `try_submit` that neither the QoS 0/1 publish, the
    /// PUBACK nor the persist path of a plain load reaches: session
    /// lifecycle commands, resolutions, closes, receipt
    /// collections, continuations, reads and journal-only effects.
    #[cold]
    #[inline(never)]
    fn submit_cold(&mut self, effect: OwnedEffect) -> SubmitResult {
        let id = effect.id();
        let refused = |effect, reason| SubmitResult::NotSubmitted { effect, reason };
        match effect.effect() {
            Effect::SessionChanged {
                operation,
                connection,
                client_id,
                change,
            } => {
                self.session_change = Some(AppliedSessionChange {
                    operation: *operation,
                    connection: *connection,
                    client_id: client_id.clone(),
                    change: *change,
                });
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::SessionRefused { connection, reason } => {
                let generation = *connection;
                let reason = *reason;
                // A connection closing or retiring is answered by nothing
                // more (its close was decided first, a CONNECT past its
                // budget among them): the refusal is consumed. `answered`
                // is journaled true only when the refusal entered the
                // connection's output.
                let peer = self
                    .peers
                    .get_mut(&generation)
                    .filter(|peer| peer.closing().is_none() && peer.retire_code().is_none());
                let mut answered = false;
                if let Some(peer) = peer {
                    #[cfg(debug_assertions)]
                    if let Some((now, started, span)) = self.budget {
                        debug_assert!(
                            !peer.connect_taken()
                                || peer.connect_at(started, span).is_none_or(|at| now < at),
                            "the refusal of connection {} was answered past its budget",
                            generation.get()
                        );
                    }
                    let bytes = match codec::session_refusal_for(
                        peer.version.unwrap_or_default(),
                        reason,
                    ) {
                        Ok(bytes) => bytes,
                        Err(_) => {
                            self.error = Some(Failure::plain("invalid_session_refusal"));
                            return refused(effect, SubmitBlock::Closed);
                        }
                    };
                    if bytes.len() <= peer.max_packet_bytes()
                        && peer
                            .io
                            .try_send_outgoing(net::Write {
                                expiry: None,
                                correlation: None,
                                bytes: net::FrameBytes::from(bytes),
                                payload: None,
                                report: net::WriteReport::Complete,
                                live: None,
                            })
                            .is_ok()
                    {
                        answered = true;
                        peer.set_closing(("session_refused", crate::mono::now()));
                        self.mark_pending_peers.push(generation);
                    } else {
                        self.close.push((generation, "session_refused"));
                    }
                }
                if self.events.emit("session_refused", json!({
                    "connection": generation.get().to_string(),
                    "details": {"reason_code": reason, "code": "lifecycle_rejected_certain", "answered": answered},
                })).is_err() {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            // The per-session queue bound records it once that bound exists.
            Effect::SessionQueueDropped { .. } => {
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::AwaitOutput { connection, point } => {
                let connection = *connection;
                if !self.terminal_room() {
                    return SubmitResult::NotSubmitted {
                        effect,
                        reason: SubmitBlock::QueueFull,
                    };
                }
                // One that has closed says nothing more.
                let peer = self.peers.get(&connection.generation);
                if let Some(gone) = peer.and_then(|peer| peer.io.await_output(*point)) {
                    self.push_terminal(Input::OutputGone {
                        connection,
                        gone,
                        waited: false,
                    });
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::Qos0Dropped {
                origin,
                target,
                receivers,
                reason,
            } => {
                let (origin, target, receivers, reason) = (*origin, *target, *receivers, *reason);
                if self
                    .events
                    .qos0_dropped(origin, target, receivers, reason)
                    .is_err()
                {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::DeliveryDiscarded {
                delivery,
                target,
                operation: finished,
                reason,
            } => {
                let (delivery, target, finished, reason) = (*delivery, *target, *finished, *reason);
                if self
                    .events
                    .emit_with("delivery_discarded", || {
                        json!({
                            "operation": operation(finished),
                            "command_kind": "Finish",
                            "details": {
                                "delivery": delivery_text(delivery),
                                "target": target.get().to_string(),
                                "reason": reason.code(),
                            },
                        })
                    })
                    .is_err()
                {
                    self.error = Some(Failure::plain("events_unavailable"));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::SessionLifecycle(_)) =>
            {
                let conflicts_with_route_ops = !self.inflight_route_ops.is_empty()
                    && match command.recipe.get() {
                        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
                            SessionAction::Close { .. }
                            | SessionAction::EndWill {
                                expiry: SessionExpiry::OnDisconnect,
                                ..
                            }
                            | SessionAction::Expire { .. } => true,
                            SessionAction::Open {
                                client_id,
                                expected: Some(guard),
                                clean_start,
                                ..
                            } => {
                                *clean_start
                                    || self.sessions.get(client_id.as_slice()).is_none_or(|s| {
                                        s.id != guard.session
                                            || s.expiry == SessionExpiry::OnDisconnect
                                    })
                            }
                            SessionAction::OpenAt {
                                client_id,
                                expected: Some(guard),
                                clean_start,
                                now,
                                ..
                            }
                            | SessionAction::OpenWillAt {
                                client_id,
                                expected: Some(guard),
                                clean_start,
                                now,
                                ..
                            } => {
                                *clean_start
                                    || self.sessions.get(client_id.as_slice()).is_none_or(|s| {
                                        s.id != guard.session
                                            || s.expiry == SessionExpiry::OnDisconnect
                                            || s.detached
                                                .as_deref()
                                                .and_then(|d| d.deadline)
                                                .is_some_and(|deadline| deadline <= *now)
                                    })
                            }
                            _ => false,
                        },
                        _ => false,
                    };
                if conflicts_with_route_ops {
                    return refused(effect, SubmitBlock::QueueFull);
                }
                if let Recipe::SessionLifecycle(lifecycle) = command.recipe.get()
                    && let SessionAction::Open {
                        expected: Some(guard),
                        ..
                    }
                    | SessionAction::OpenAt {
                        expected: Some(guard),
                        ..
                    }
                    | SessionAction::OpenWillAt {
                        expected: Some(guard),
                        ..
                    } = &lifecycle.action
                    && self
                        .peers
                        .values()
                        .any(|p| p.session == Some(guard.session) && p.closing().is_some())
                {
                    return refused(effect, SubmitBlock::QueueFull);
                }
                self.submit_lifecycle(effect)
            }
            Effect::ResolveAndFence { operation } if self.lifecycle_ops.contains(operation) => {
                self.submit_lifecycle(effect)
            }
            Effect::ResolveAndFence { .. } if self.outbox_lifecycle_resolves.remove(&id) => {
                // Already settled (e.g. a late Persist reply finished the
                // operation while this ResolveAndFence waited in the outbox):
                // drop it rather than routing a stale lifecycle probe onto the
                // business lane, even if its Finished record was evicted.
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::ResolveAndFence { operation } => {
                if self.inflight.len() >= self.limits.in_flight || !self.writer_reply_room() {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                let op = *operation;
                match self.writer.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        self.inflight.insert(id, op);
                        *self.writer_pending += 1;
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(e))) => {
                        refused(e, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(e))) => {
                        refused(e, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            Effect::CloseConnection { connection, reason } => {
                let code = match reason {
                    CloseReason::ProtocolError => "protocol_error",
                    CloseReason::SessionTakenOver => "session_taken_over",
                    CloseReason::OutcomeUnknown => "outcome_unknown",
                    CloseReason::CapacityExceeded => "capacity_exceeded",
                };
                let mut flushing = false;
                // An MQTT 5 client is told why a limit of the broker was
                // exceeded (Quota exceeded). A take-over is closed by the
                // runtime (`Runtime::takeover_close`): what the transport
                // decoded before comes first, its notice is written then.
                let notice = match reason {
                    CloseReason::CapacityExceeded => Some(0x97),
                    CloseReason::SessionTakenOver
                    | CloseReason::ProtocolError
                    | CloseReason::OutcomeUnknown => None,
                };
                if let Some(notice) = notice
                    && let Some(peer) = self.peers.get_mut(connection)
                {
                    if peer.closing().is_some() {
                        flushing = true;
                    } else if peer.version != Some(Version::V311) {
                        let bytes = codec::disconnect_reason(notice);
                        if bytes.len() <= peer.max_packet_bytes()
                            && peer
                                .io
                                .try_send_outgoing(net::Write {
                                    expiry: None,
                                    correlation: None,
                                    bytes: net::FrameBytes::from(bytes),
                                    payload: None,
                                    report: net::WriteReport::Complete,
                                    live: None,
                                })
                                .is_ok()
                        {
                            peer.set_closing((code, crate::mono::now()));
                            self.mark_pending_peers.push(*connection);
                            flushing = true;
                        }
                    }
                }
                if !flushing {
                    self.close.push((*connection, code));
                }
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::CollectReceipts { collection } => {
                let collection = *collection;
                // The coordinator's collector slot: its answer is read and
                // selected whatever the control lane holds.
                let Some(permit) = self
                    .reply_pools
                    .take(crate::writer::permits::Pool::Collector, None)
                else {
                    return refused(effect, SubmitBlock::InFlightLimit);
                };
                match self.writer.try_send_control(ControlRequest::Collect {
                    effect: id,
                    collection,
                    permit,
                }) {
                    Ok(()) => {
                        if self
                            .events
                            .emit_with("receipt_collection_submitted", || {
                                let mut details = crate::writer::collection_details(collection);
                                details["effect"] = json!(effect_text(id));
                                json!({"command_kind":"ReceiptCollection","details":details})
                            })
                            .is_err()
                        {
                            self.error = Some(Failure::plain("events_unavailable"));
                        }
                        let _ = effect.into_parts();
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(_)) => refused(effect, SubmitBlock::QueueFull),
                    Err(TrySendError::Disconnected(_)) => {
                        self.error = Some(Failure::plain("writer_control_disconnected"));
                        refused(effect, SubmitBlock::Closed)
                    }
                }
            }
            // A continuation takes no ordinary place: it keeps its own
            // (`ordinary_room`), one per continuation the core runs, so it
            // never waits for packets that may wait for the box it holds.
            Effect::Continue { continuation } => {
                self.inputs.push_front(Input::Continue {
                    continuation: *continuation,
                    budget: self.limits.turn_work,
                });
                let _ = effect.into_parts();
                SubmitResult::Accepted
            }
            Effect::LoadWills { .. } => {
                if self.will_reads.is_some() || !self.writer_reply_room() {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                match self.writer.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        *self.will_reads = Some(id);
                        *self.writer_pending += 1;
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(effect))) => {
                        refused(effect, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(effect))) => {
                        refused(effect, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            Effect::LoadWork { session, .. } => {
                // Without delivery shards the read is prepaid: its page
                // permit was taken before the core emitted it, so no room
                // refuses it here, where a refusal would stop the outbox
                // ahead of the command that frees the payload cache.
                if self.shards_active
                    && (self.work_reads.len() >= self.limits.in_flight || !self.writer_reply_room())
                {
                    return refused(effect, SubmitBlock::InFlightLimit);
                }
                let session = *session;
                match self.writer.try_send(Request::Effect(effect)) {
                    Ok(()) => {
                        self.work_reads.insert(id, session);
                        *self.writer_pending += usize::from(self.shards_active);
                        SubmitResult::Accepted
                    }
                    Err(TrySendError::Full(Request::Effect(e))) => {
                        refused(e, SubmitBlock::QueueFull)
                    }
                    Err(TrySendError::Disconnected(Request::Effect(e))) => {
                        self.error = Some(Failure::plain("writer_disconnected"));
                        refused(e, SubmitBlock::Closed)
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!("hot effect classified by try_submit"),
        }
    }
}
