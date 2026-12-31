//! What the transport reports of the frames it was given: written, not
//! started, or lost with their connection. Each report is applied once, in
//! the order of the frames, and gives back what the frame held.
use super::*;

pub(super) struct PendingFrame {
    pub(super) connection: ConnectionKey,
    pub(super) kind: FrameKind,
    pub(super) packet_id: Option<u16>,
    pub(super) receive_serial: Option<u64>,
    pub(super) terminal: Option<Terminal>,
    pub(super) wire_released: bool,
    pub(super) was_retained: bool,
    /// The frame recorded before it on its connection (`Peer::last_frame`).
    pub(super) before: FrameLink,
}

impl Runtime<'_> {
    /// Collect exact frame facts independently of whether transport retirement
    /// was requested. A terminal task does not order the other input channel.
    pub(super) fn collect_written(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<&'static str>, Failure> {
        Ok(self.collect_written_once(generation)?.0)
    }

    /// `collect_written` until the lane is empty, the inputs it queued
    /// applied between two chunks (the caller applies the last chunk's):
    /// what a task published past the lane's slots at its end is read
    /// before anything is failed by a close.
    pub(super) fn collect_written_to_empty(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<&'static str>, Failure> {
        let mut first = None;
        loop {
            if !self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.has_pending_written())
            {
                return Ok(first);
            }
            let (close, status) = self.collect_written_once(generation)?;
            if let Some(code) = close {
                first.get_or_insert(code);
            }
            if status != net::DrainStatus::More {
                return Ok(first);
            }
            // The inputs of a chunk are applied before the next: the
            // terminal lane holds at most one chunk's.
            self.drain_inputs()?;
        }
    }

    /// One chunk of the receipt lane (`WRITTEN_SLOTS`): the failure code
    /// that ends the connection, if one was read, and whether more waits.
    fn collect_written_once(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(Option<&'static str>, net::DrainStatus), Failure> {
        let mut batch = std::mem::take(&mut self.scratch_written);
        batch.clear();
        let (tls, status) = match self.peers.get(&generation) {
            Some(peer) => (
                peer.io.is_tls(),
                peer.io.drain_written(&mut batch, net::WRITTEN_SLOTS),
            ),
            None => {
                self.scratch_written = batch;
                return Ok((None, net::DrainStatus::Empty));
            }
        };
        let mut tls_close = None;
        let res = (|| -> Result<(), Failure> {
            for written in batch.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                match written {
                    net::Written::NotStarted { correlation } => {
                        if let Some((effect, connection)) = correlation
                            && let Some(pending) = self.frames.remove(&effect)
                        {
                            if pending.connection != connection {
                                return Err(Failure::plain("frame_connection_mismatch"));
                            }
                            self.not_started(effect, connection.generation)?;
                            if pending.kind == FrameKind::Publish0 {
                                self.queue(Input::Qos0EmitRefused {
                                    effect,
                                    connection,
                                    reason: Qos0DropReason::MessageExpired,
                                })?;
                            } else {
                                self.queue(Input::FrameResult {
                                    effect,
                                    connection,
                                    progress: FrameProgress::Expired,
                                })?;
                            }
                        }
                    }
                    net::Written::Complete { correlation, bytes } => {
                        if let Some((effect, connection)) = correlation {
                            #[cfg(feature = "test-hooks")]
                            if self
                                .frames
                                .get(&effect)
                                .is_some_and(|frame| frame.kind == FrameKind::Publish)
                                && self.hooks.directory.as_ref().is_some_and(|dir| {
                                    consume_control(&dir.join("hold-next-outgoing-written"))
                                })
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
                                continue;
                            }
                            #[cfg(feature = "test-hooks")]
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
                                continue;
                            }
                            self.written_complete(effect, connection, bytes)?;
                            #[cfg(feature = "model-trace")]
                            self.trace_collect(effect, connection, "Complete");
                        } else if let Some(peer) = self.peers.get_mut(&generation) {
                            peer.arrived.has_left(bytes);
                        }
                    }
                    net::Written::Failed { correlation, code } => {
                        if let Some((effect, connection)) = correlation {
                            if let Some(frame) = self.frames.remove(&effect) {
                                self.retained_write_failed(effect, &frame, code)?;
                            }
                            self.queue(Input::FrameResult {
                                effect,
                                connection,
                                progress: FrameProgress::Failed,
                            })?;
                            #[cfg(feature = "model-trace")]
                            self.trace_collect(effect, connection, "Failed");
                        }
                        self.no_longer_reads(generation);
                        tls_close.get_or_insert(code);
                    }
                    net::Written::Live(live) => {
                        if let net::FrameEnd::Failed { code } = live.end {
                            tls_close.get_or_insert(code);
                        }
                        self.live_ended(*live)?;
                    }
                }
            }
            if status == net::DrainStatus::Disconnected {
                self.no_longer_reads(generation);
                if tls {
                    let reason = self
                        .peers
                        .get(&generation)
                        .and_then(|peer| peer.io.terminal_reason());
                    tls_close.get_or_insert(reason.unwrap_or("writer_closed"));
                } else {
                    tls_close.get_or_insert("writer_closed");
                }
            }
            Ok(())
        })();
        batch.clear();
        self.scratch_written = batch;
        res?;
        Ok((tls_close, status))
    }

    /// The core waited for the output of the connection to get so far.
    #[inline]
    pub(super) fn output_passed(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        let Some(session) = peer.session else {
            return Ok(());
        };
        let [at_most_once, exchanges] =
            [Line::AtMostOnce, Line::Exchanges].map(|line| peer.io.output_passed(line));
        let connection = ConnectionKey {
            session,
            generation,
        };
        if let Some(gone) = at_most_once {
            self.queue(Input::OutputGone {
                connection,
                gone,
                waited: true,
            })?;
        }
        if let Some(gone) = exchanges {
            self.queue(Input::ExchangesGone { connection, gone })?;
        }
        Ok(())
    }

    /// The record of the end of a live message.
    pub(super) fn live_ended(&mut self, live: net::LiveEnd) -> Result<(), Failure> {
        let (effect, connection) = (live.effect, live.connection);
        let generation = connection.generation;
        #[cfg(feature = "model-trace")]
        self.trace_collect(effect, connection, live.end.name());
        let reason = match live.end {
            net::FrameEnd::Written { bytes } => {
                return self.publish_written(live.line, effect, generation, bytes);
            }
            net::FrameEnd::Expired => {
                self.not_started(effect, generation)?;
                Qos0DropReason::MessageExpired
            }
            net::FrameEnd::Failed { .. } => Qos0DropReason::WriteFailed,
        };
        // As for one that has a row, nothing more says what became of it.
        if live.line == Line::Exchanges {
            return Ok(());
        }
        self.events
            .qos0_dropped(
                Qos0Origin::Live(live.origin),
                Some(connection.session),
                1,
                reason,
            )
            .map_err(event_failure)
    }

    /// The record of a message that expired before the first byte of its frame
    /// left.
    fn not_started(
        &self,
        effect: EffectId,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "message_transmission_not_started",
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "effect": effect_text(effect),
                        "reason": "Expired",
                        "authority": "zero_socket_bytes",
                    },
                }),
            )
            .map_err(event_failure)
    }

    /// The record of a PUBLISH written that has no row: one at QoS 0, or one
    /// whose exchange its connection runs.
    fn publish_written(
        &self,
        line: Line,
        effect: EffectId,
        generation: ConnectionGeneration,
        bytes: usize,
    ) -> Result<(), Failure> {
        self.counted()
            .emit_with("frame_written", || {
                let mut record = json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "packet_kind": "PUBLISH",
                        "effect": effect_text(effect),
                        "bytes": bytes,
                    },
                });
                if line == Line::AtMostOnce {
                    record["details"]["qos"] = 0.into();
                }
                record
            })
            .map_err(event_failure)
    }

    /// Network completion and core receipt consumption have separate lanes.
    /// No lock is held across I/O. Scope/occurrence/QoS are checked for every
    /// early receive-credit release; stale progress is never inferred by PI.
    pub(super) fn wire_progress(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        let mut batch = std::mem::take(&mut self.scratch_progress);
        batch.clear();
        if let Some(peer) = self.peers.get(&generation) {
            peer.io
                .drain_wire_progress(&mut batch, net::OUTPUT_SLOTS + 1 + 8);
        }
        if batch.is_empty() {
            self.scratch_progress = batch;
            return Ok(());
        }
        let res = (|| -> Result<(), Failure> {
            let Some(peer) = self.peers.get_mut(&generation) else {
                return Ok(());
            };
            for progress in batch.drain(..) {
                self.progress = self.progress.wrapping_add(1);
                // Written may already have consumed a completion between two
                // polls of these independent lanes. Its late copy is harmless.
                let Some(frame) = self.frames.get_mut(&progress.effect) else {
                    continue;
                };
                if frame.connection != progress.connection
                    || progress.connection.generation != generation
                {
                    return Err(Failure::plain("wire_progress_connection_mismatch"));
                }
                if let Some((id, terminal)) = frame.packet_id.zip(frame.terminal) {
                    let released = peer.receiving_complete(id, frame.receive_serial, terminal);
                    frame.wire_released |= released;
                    let frame_kind = frame.kind;
                    let frame_serial = frame.receive_serial;
                    self.events.counted(&self.local_tallies).emit_with("wire_receive_credit",||json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "effect": effect_text(progress.effect),
                            "packet_kind": frame_kind.as_str(),
                            "packet_id": id,
                            "publish_order": frame_serial.map(|v|v.to_string()).unwrap_or_default(),
                            "released": released,
                        },
                    })).map_err(event_failure)?;
                }
            }
            Ok(())
        })();
        batch.clear();
        self.scratch_progress = batch;
        res
    }

    pub(super) fn retry_deferred_publish(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        if self.ordinary_room() == 0 {
            return Ok(());
        }
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let Some(deferred) = peer.deferred_publish() else {
            return Ok(());
        };
        // Once the connection's close is decided nothing of it is admitted:
        // the decision came first.
        if peer.closing().is_some() {
            return Ok(());
        }
        let InboundPacket::Publish {
            packet_id: Some(id),
            qos,
            ..
        } = &deferred.packet
        else {
            return Err(Failure::plain("deferred_publish_kind"));
        };
        let (id_raw, qos_val, ingress_order) = (id.get(), *qos, deferred.ingress_order);
        if peer
            .receiving_mut()
            .publish_qos(id_raw, ingress_order, qos_val)
            .is_ok()
        {
            let deferred = peer
                .cold
                .as_mut()
                .and_then(|c| c.deferred_publish.take())
                .ok_or_else(|| Failure::plain("deferred_publish_missing"))?;
            peer.gc_cold();
            self.note_end_progress(generation);
            self.queue(Input::Packet {
                connection: generation,
                ingress_order: deferred.ingress_order,
                packet: deferred.packet,
            })?;
        }
        Ok(())
    }
    /// A socket write receipt is local progress, not evidence of peer receipt.
    pub(super) fn written_complete(
        &mut self,
        effect: EffectId,
        connection: ConnectionKey,
        bytes: usize,
    ) -> Result<(), Failure> {
        let Some(pending) = self.frames.remove(&effect) else {
            if !self.peers.contains_key(&connection.generation) {
                self.events
                    .emit(
                        "frame_result_ignored",
                        json!({
                            "connection": connection.generation.get().to_string(),
                            "details": {"effect": effect_text(effect), "code": "retired_transport"},
                        }),
                    )
                    .map_err(event_failure)?;
                return Ok(());
            }
            return Err(Failure::plain("uncorrelated_frame_result"));
        };
        self.session_cardinality_dirty = true;
        if pending.connection != connection {
            return Err(Failure::plain("frame_connection_mismatch"));
        }
        let generation = connection.generation;
        let (kind, id) = (pending.kind, pending.packet_id);
        if kind == FrameKind::Publish0 {
            self.publish_written(Line::AtMostOnce, effect, generation, bytes)?;
        } else if kind != FrameKind::Pingresp || pending.was_retained {
            let serial = pending.receive_serial;
            self.counted()
                .emit_with("frame_written", || {
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "packet_kind": kind.as_str(),
                            "effect": effect_text(effect),
                            "packet_id": id.unwrap_or(0),
                            "publish_order": serial.map(|v|v.to_string()).unwrap_or_default(),
                            "bytes": bytes,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        if kind == FrameKind::Pubrec
            && pending.terminal.is_none()
            && let Some(id) = id
            && let Some(peer) = self.peers.get_mut(&generation)
            && let Some(window) = peer.receiving.as_mut()
        {
            window.pubrec_written(id, pending.receive_serial);
        }
        if let Some(terminal) = pending.terminal
            && let Some(p) = self.peers.get_mut(&generation)
            && let Some(id) = id
        {
            let released_now = p.receiving_complete(id, pending.receive_serial, terminal);
            // If no newer occurrence occupies the identifier, this receipt
            // confirms its own already published wire completion. A newer
            // occurrence still meets the exact guards and is left untouched.
            let released = released_now || (pending.wire_released && !p.receiving_contains(id));
            let serial = pending.receive_serial;
            self.counted()
                .emit_with("receive_credit", || {
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {
                            "packet_kind": kind.as_str(),
                            "effect": effect_text(effect),
                            "packet_id": id,
                            "publish_order": serial.map(|v|v.to_string()).unwrap_or_default(),
                            "released": released,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        #[cfg(feature = "test-hooks")]
        if kind == FrameKind::Publish
            && self
                .hooks
                .directory
                .as_ref()
                .is_some_and(|dir| consume_control(&dir.join("copy-next-outgoing-frame-result")))
        {
            self.held_for_hooks.copied_outgoing_frame = Some((
                effect,
                connection,
                FrameProgress::Written {
                    confirmed: bytes as u64,
                    total: bytes as u64,
                },
            ));
            self.events
                .emit(
                    "outgoing_frame_result_copied",
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {"effect": effect_text(effect), "bytes": bytes},
                    }),
                )
                .map_err(event_failure)?;
        }
        self.queue(Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Written {
                confirmed: bytes as u64,
                total: bytes as u64,
            },
        })
    }
}

impl Runtime<'_> {
    pub(super) fn retained_write_failed(
        &self,
        effect: EffectId,
        frame: &PendingFrame,
        code: &str,
    ) -> Result<(), Failure> {
        if frame.was_retained {
            self.counted()
                .emit(
                    "frame_failed",
                    json!({"connection":frame.connection.generation.get().to_string(),
                "details":{"effect":effect_text(effect),"packet_kind":frame.kind.as_str(),"code":code}}),
                )
                .map_err(event_failure)?;
        }
        Ok(())
    }
}
