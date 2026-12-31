//! What the test hooks hold back or copy for a later replay, and the orders a test
//! leaves in their directory.
use super::*;
use mqttiumd_store_api::WorkPage;

#[derive(Default)]
pub(super) struct HeldForHooks {
    pub(super) deferred_work: VecDeque<Response>,
    pub(super) emission_barriers: VecDeque<HeldEmission>,
    pub(super) last_consume_result: Option<(EffectId, OperationId, StoreReply)>,
    pub(super) captured: Option<(ConnectionGeneration, codec::Connect)>,
    pub(super) deferred_ack: Option<(EffectId, ConnectionKey, usize, Instant)>,
    pub(super) deferred_ack_used: bool,
    pub(super) copied_puback: Option<CopiedPuback>,
    pub(super) deferred_outgoing_written: Option<(EffectId, ConnectionKey, usize, Instant)>,
    pub(super) copied_outgoing_frame: Option<(EffectId, ConnectionKey, FrameProgress)>,
    pub(super) last_finish_result: Option<(EffectId, OperationId, StoreReply)>,
    pub(super) copied_session_change: Option<AppliedSessionChange>,
    pub(super) copied_session_close: Option<SessionCloseObservation>,
}

impl Runtime<'_> {
    /// Whether a test holds the end of this write, to give it later.
    pub(super) fn holds_written(
        &mut self,
        generation: ConnectionGeneration,
        effect: EffectId,
        connection: ConnectionKey,
        bytes: usize,
    ) -> Result<bool, Failure> {
        if self
            .frames
            .get(&effect)
            .is_some_and(|frame| frame.kind == FrameKind::Publish)
            && self
                .hooks
                .directory
                .as_ref()
                .is_some_and(|dir| consume_control(&dir.join("hold-next-outgoing-written")))
        {
            if self.held_for_hooks.deferred_outgoing_written.is_some() {
                return Err(Failure::plain("outgoing_written_hold_overlap"));
            }
            self.held_for_hooks.copied_outgoing_frame = Some((
                effect,
                connection,
                FrameProgress::Written {
                    confirmed: bytes as u64,
                    total: bytes as u64,
                },
            ));
            self.held_for_hooks.deferred_outgoing_written =
                Some((effect, connection, bytes, crate::mono::now()));
            self.events
                .emit(
                    "outgoing_written_held",
                    json!({
                        "connection": connection.generation.get().to_string(),
                        "details": {
                            "effect": effect_text(effect),
                            "socket_write_complete": true,
                            "bytes": bytes,
                        },
                    }),
                )
                .map_err(event_failure)?;
            return Ok(true);
        }
        if !self.held_for_hooks.deferred_ack_used
            && self.hooks.pause.iter().any(|p| p == "ack.receipt")
            && let Some(pending) = self.frames.get(&effect)
            && pending.kind == FrameKind::Puback
        {
            self.events.emit("barrier_hit", json!({
                "point": "ack.receipt",
                "connection": generation.get().to_string(),
                "details": {
                    "effect": effect_text(effect),
                    "packet_id": pending.packet_id.unwrap_or(0),
                    "publish_order": pending.receive_serial.map(|v|v.to_string()).unwrap_or_default(),
                    "bytes": bytes,
                    "socket_write_complete": true,
                },
            })).map_err(event_failure)?;
            self.held_for_hooks.deferred_ack_used = true;
            self.held_for_hooks.deferred_ack =
                Some((effect, connection, bytes, crate::mono::now()));
            return Ok(true);
        }
        Ok(false)
    }

    /// Whether a test holds this page of stored work, to give it later: nothing
    /// comes back.
    pub(super) fn holds_work_page(
        &mut self,
        effect: EffectId,
        session: SessionId,
        result: Result<WorkPage, ReadError>,
    ) -> Result<Option<Result<WorkPage, ReadError>>, Failure> {
        if result.is_ok()
            && self
                .hooks
                .directory
                .as_ref()
                .is_some_and(|d| d.join("hold-work-pages").exists())
        {
            if self.held_for_hooks.deferred_work.len() >= IN_FLIGHT {
                return Err(Failure::plain("held_work_budget"));
            }
            self.held_for_hooks.deferred_work.push_back(Response::Work {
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
            return Ok(None);
        }
        Ok(Some(result))
    }

    pub(super) fn controls(&mut self) -> Result<(), Failure> {
        if let Some(dir) = self.hooks.directory.clone() {
            if consume_control(&dir.join("replay-copied-puback-observation")) {
                let copied = self
                    .held_for_hooks
                    .copied_puback
                    .ok_or_else(|| Failure::plain("puback_copy_missing"))?;
                self.events
                    .emit("puback_observation_replayed", copied.fields("replayed"))
                    .map_err(event_failure)?;
                self.queue(copied.input())?;
            }
            if let Some((effect, connection, bytes, since)) =
                self.held_for_hooks.deferred_outgoing_written
            {
                if !self.frames.contains_key(&effect) {
                    self.held_for_hooks.deferred_outgoing_written = None;
                    self.events.emit("outgoing_written_discarded",json!({
                        "connection": connection.generation.get().to_string(),
                        "details": {"effect": effect_text(effect), "code": "connection_closed"},
                    })).map_err(event_failure)?;
                } else if crate::mono::since(since) > Duration::from_secs(30) {
                    return Err(Failure::plain("outgoing_written_deadline"));
                } else if consume_control(&dir.join("release-outgoing-written")) {
                    self.held_for_hooks.deferred_outgoing_written = None;
                    self.written_complete(effect, connection, bytes)?;
                    self.events
                        .emit(
                            "outgoing_written_released",
                            json!({
                                "connection": connection.generation.get().to_string(),
                                "details": {"effect": effect_text(effect)},
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
            if consume_control(&dir.join("replay-last-outgoing-frame-result")) {
                let (effect, connection, progress) = self
                    .held_for_hooks
                    .copied_outgoing_frame
                    .ok_or_else(|| Failure::plain("outgoing_frame_copy_missing"))?;
                self.queue(Input::FrameResult {
                    effect,
                    connection,
                    progress,
                })?;
                self.events
                    .emit(
                        "outgoing_frame_result_replayed",
                        json!({
                            "connection": connection.generation.get().to_string(),
                            "details": {"effect": effect_text(effect)},
                        }),
                    )
                    .map_err(event_failure)?;
            }
            if consume_control(&dir.join("replay-last-finish-result")) {
                let (effect, operation_id, reply) = self
                    .held_for_hooks
                    .last_finish_result
                    .ok_or_else(|| Failure::plain("finish_result_copy_missing"))?;
                self.queue(Input::StoreResult {
                    effect,
                    operation: operation_id,
                    reply,
                })?;
                self.events
                    .emit(
                        "finish_result_replayed",
                        json!({
                            "operation": operation(operation_id),
                            "command_kind": "Finish",
                            "details": {"effect": effect_text(effect)},
                        }),
                    )
                    .map_err(event_failure)?;
            }
        }
        if self
            .hooks
            .directory
            .as_ref()
            .is_none_or(|d| !d.join("hold-work-pages").exists())
        {
            while let Some(response) = self.held_for_hooks.deferred_work.pop_front() {
                let Response::Work {
                    effect,
                    session,
                    result,
                } = response
                else {
                    return Err(Failure::plain("held_work_kind"));
                };
                self.work_page(effect, session, result)?;
            }
        }
        if let Some(dir) = &self.hooks.directory {
            let replay = dir.join("replay-last-consume-result");
            if replay.exists() {
                std::fs::remove_file(replay).map_err(|_| Failure::plain("hook_release"))?;
                let (effect, operation, reply) = self
                    .held_for_hooks
                    .last_consume_result
                    .ok_or_else(|| Failure::plain("no_consume_result"))?;
                self.queue(Input::StoreResult {
                    effect,
                    operation,
                    reply,
                })?;
                self.events
                    .emit(
                        "consume_result_replayed",
                        json!({"operation":crate::events::operation(operation)}),
                    )
                    .map_err(event_failure)?;
            }
        }
        if let Some((effect, connection, bytes, since)) = self.held_for_hooks.deferred_ack {
            if !self.frames.contains_key(&effect) {
                self.held_for_hooks.deferred_ack = None;
            } else if crate::mono::since(since) > Duration::from_secs(30) {
                return Err(Failure::plain("ack_receipt_deadline"));
            } else if let Some(dir) = &self.hooks.directory {
                let release = dir.join("release-ack.receipt");
                if release
                    .try_exists()
                    .map_err(|_| Failure::plain("hook_release"))?
                {
                    std::fs::remove_file(release).map_err(|_| Failure::plain("hook_release"))?;
                    self.held_for_hooks.deferred_ack = None;
                    self.written_complete(effect, connection, bytes)?;
                    self.events
                        .emit(
                            "barrier_released",
                            json!({
                                "point": "ack.receipt",
                                "connection": connection.generation.get().to_string(),
                                "details": {"effect": effect_text(effect)},
                            }),
                        )
                        .map_err(event_failure)?;
                }
            }
        }
        if let Some(dir) = &self.hooks.directory
            && consume_control(&dir.join("replay-session-close"))
        {
            let copied = self
                .held_for_hooks
                .copied_session_close
                .ok_or_else(|| Failure::plain("no_copied_session_close"))?;
            self.events
                .emit("session_close_replayed", copied.fields())
                .map_err(event_failure)?;
            self.queue(Input::ConnectionClosed {
                connection: copied.generation,
            })?;
        }
        if let Some(dir) = &self.hooks.directory
            && consume_control(&dir.join("replay-session-change"))
        {
            let copied = self
                .held_for_hooks
                .copied_session_change
                .clone()
                .ok_or_else(|| Failure::plain("no_copied_session_change"))?;
            self.events
                .emit("session_change_replayed", copied.fields())
                .map_err(event_failure)?;
            self.session_changed(copied)?;
        }
        if let Some(dir) = &self.hooks.directory {
            let replay = dir.join("replay-captured");
            if replay.exists() {
                std::fs::remove_file(replay).map_err(|_| Failure::plain("hook_release"))?;
                let (generation, connect) = self
                    .held_for_hooks
                    .captured
                    .clone()
                    .ok_or_else(|| Failure::plain("no_captured_input"))?;
                if self.admit_generation(generation)? {
                    self.connect(generation, connect)?;
                }
            }
        }
        Ok(())
    }
}

impl AppliedSessionChange {
    pub(super) fn fields(&self) -> serde_json::Value {
        let (action, session) = match self.change {
            SessionChange::Opened { session, .. } => ("Opened", session),
            SessionChange::Closed { session, .. } => ("Closed", session),
            SessionChange::Detached { session, .. } => ("Detached", session),
        };
        let mut fields = json!({
            "operation": operation(self.operation),
            "details": {"action": action, "session": session.get().to_string()},
        });
        if let Some(connection) = self.connection {
            fields["connection"] = json!(connection.get().to_string());
        }
        fields
    }
}
#[derive(Clone, Copy)]
pub(super) struct SessionCloseObservation {
    pub(super) generation: ConnectionGeneration,
    pub(super) session: SessionId,
    pub(super) opened_by: Option<OperationId>,
}
impl SessionCloseObservation {
    pub(super) fn fields(self) -> serde_json::Value {
        let mut fields = json!({
            "connection": self.generation.get().to_string(),
            "details": {"session": self.session.get().to_string()},
        });
        if let Some(token) = self.opened_by {
            fields["operation"] = operation(token);
        }
        fields
    }
}
#[derive(Clone, Copy)]
pub(super) struct CopiedPuback {
    pub(super) connection: ConnectionKey,
    pub(super) packet_id: OutboundPacketId,
    pub(super) reason: u8,
    pub(super) target: Option<PubackTarget>,
    pub(super) observation: u64,
}
impl CopiedPuback {
    pub(super) fn input(self) -> Input {
        Input::ObservedPuback {
            connection: self.connection,
            packet_id: self.packet_id,
            reason: self.reason,
            target: self.target,
        }
    }
    pub(super) fn fields(self, code: &str) -> serde_json::Value {
        puback_fields(
            self.connection,
            self.packet_id,
            self.reason,
            self.target,
            Some(self.observation),
            code,
        )
    }
}
pub(super) fn consume_control(path: &std::path::Path) -> bool {
    path.exists() && std::fs::remove_file(path).is_ok()
}
pub(super) struct HeldEmission {
    pub(super) point: &'static str,
    pub(super) effect: OwnedEffect,
    pub(super) since: Instant,
    pub(super) released: bool,
}
