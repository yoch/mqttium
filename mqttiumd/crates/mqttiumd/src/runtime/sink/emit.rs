//! What the sink puts in the output of a connection: a QoS 0 message, a
//! delivery of QoS 1 or 2, a control packet.

use super::*;
use crate::emission::{Lent, Taken};
use mqttiumd_contract::effects::{EffectOffer, SubmitDecision};
use mqttiumd_contract::live::Qos0Frame;

/// The connection a frame is for, unless it closes or its session has
/// another one.
fn usable<'p>(
    peers: &'p mut PeerTable,
    bindings: &SegmentedMap<SessionId, ConnectionGeneration>,
    connection: ConnectionKey,
) -> Option<&'p mut Peer> {
    peers.get_mut(&connection.generation).filter(|peer| {
        peer.closing().is_none()
            && bindings.get(&connection.session) == Some(&connection.generation)
    })
}

/// What an exchange waits for once `frame` is written, if it ends there.
fn terminal_of(frame: OutboundFrame) -> Option<Terminal> {
    match frame {
        OutboundFrame::Puback { .. } => Some(Terminal::Puback),
        OutboundFrame::Pubcomp { .. } => Some(Terminal::Pubcomp),
        OutboundFrame::Pubrec { reason, .. }
            if reason != mqttiumd_contract::packet::AckReason::Success =>
        {
            Some(Terminal::RejectedPubrec)
        }
        _ => None,
    }
}

/// The answer of one unit request of a larger SUBSCRIBE or UNSUBSCRIBE: it is
/// kept for the one acknowledgement of the whole request and reported to the
/// core as written. The bytes it would have taken, or `None` for another
/// frame, which is sent.
fn keep_part(
    peer: &mut Peer,
    frame: OutboundFrame,
    packet_id: Option<u16>,
) -> Option<Result<u64, codec::Error>> {
    let unsubscribe = match frame {
        OutboundFrame::Suback { .. } => false,
        OutboundFrame::Unsuback { .. } => true,
        _ => return None,
    };
    let version = peer.version.unwrap_or_default();
    let cold = peer.cold.as_deref_mut()?;
    // An end that reached its limit gave up the rest of such a request: a part
    // of its answer is no answer.
    let given_up = cold.end_wait.as_ref().is_some_and(|w| w.since.is_none());
    let part = cold.requests.as_mut().filter(|requests| {
        requests.awaiting
            && Some(requests.left.packet_id.get()) == packet_id
            && requests.left.unsubscribe == unsubscribe
    });
    if !given_up && part.is_none() {
        return None;
    }
    let bytes = match codec::encode_for(version, frame) {
        Ok(bytes) => bytes,
        Err(error) => return Some(Err(error)),
    };
    if let Some(requests) = part {
        requests
            .codes
            .extend_from_slice(codec::filter_ack_codes(version, &bytes));
        requests.awaiting = false;
    }
    Some(Ok(bytes.len() as u64))
}

/// The bytes of a control packet, or why the connection closes: its client
/// takes none of that size, or has no such packet.
fn control_bytes(
    peer: &Peer,
    frame: OutboundFrame,
    settings: &crate::settings::Applied,
) -> Result<net::FrameBytes, &'static str> {
    const TOO_LARGE: &str = "outgoing_queue_full";
    let version = peer.version.unwrap_or_default();
    let connack = matches!(frame, OutboundFrame::Connack { .. });
    let bytes = if let OutboundFrame::Connack { session_present } = frame {
        // The CONNACK of an assigned ClientID carries it (0x12), and the values
        // the broker uses in place of the client's (0x11, 0x13); the CONNECT
        // was refused if the client's Maximum Packet Size could not hold them
        // (`Runtime::connack_size`). They are read, not taken: a CONNACK the
        // output does not take now is offered again with them.
        let cold = peer.cold.as_ref();
        let values = cold
            .and_then(|cold| cold.connack_values)
            .unwrap_or_default();
        codec::encode_connack(
            version,
            &codec::ConnackInfo {
                session_present,
                assigned_client_id: cold
                    .and_then(|cold| cold.assigned_client_id.as_ref())
                    .map(SharedBytes::as_slice),
                session_expiry: values.session_expiry,
                server_keep_alive: values.server_keep_alive,
            },
        )
    } else {
        codec::encode_frame_bytes(version, frame)
    }
    .map_err(|error| match error.code() {
        "AckNotEncodableInMqtt311" if quota_exceeded(frame) => "capacity_exceeded",
        "AckNotEncodableInMqtt311" => "failure_without_wire_ack",
        _ => TOO_LARGE,
    })?;
    let fits = bytes.len() <= peer.max_packet_bytes();
    #[cfg(feature = "mutants")]
    let fits = fits || crate::mutant::active(crate::mutant::Mutant::SinkSizeCheckLifted);
    if !fits {
        return Err(TOO_LARGE);
    }
    #[cfg(feature = "mutants")]
    let bytes = crate::mutant::after_size_check(version, frame, bytes);
    // `max_inflight_messages`, `max_packet_size` and `max_topic_alias`: the
    // CONNACK announces them.
    let announced = (
        settings.window(),
        settings.announced_packet_bytes(),
        peer.aliases.maximum(),
    );
    let defaults = (
        crate::capacities::DEFAULT_INFLIGHT,
        codec::ANNOUNCED_PACKET_BYTES,
        crate::topic_aliases::DEFAULT,
    );
    if !connack || announced == defaults {
        return Ok(bytes);
    }
    let (window, packet, aliases) = announced;
    Ok(codec::announcing(bytes.as_slice(), window, packet, aliases).unwrap_or(bytes))
}

/// Whether `frame` says that a limit of the broker is reached.
fn quota_exceeded(frame: OutboundFrame) -> bool {
    matches!(
        frame,
        OutboundFrame::Puback {
            reason: mqttiumd_contract::packet::PubackReason::QuotaExceeded,
            ..
        } | OutboundFrame::Pubrec {
            reason: mqttiumd_contract::packet::AckReason::QuotaExceeded,
            ..
        }
    )
}

impl Sink<'_, '_> {
    /// Whether a frame that is reported has no place: among those under way,
    /// or for the report of its end.
    fn frames_full(&self) -> bool {
        !self.terminal_room() || self.frames.len() >= self.limits.frames
    }

    /// The output of a connection has no room for the frame `id`, which is
    /// offered again.
    #[cold]
    fn no_room(&mut self, generation: ConnectionGeneration, id: EffectId, kind: FrameKind) {
        self.mark_pending_peers.push(generation);
        let Some(peer) = self.peers.get_mut(&generation) else {
            return;
        };
        if peer.cold_mut().blocked_output.replace(id) != Some(id) {
            self.tell("effect_retained", || {
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "code": "output_queue_full",
                        "effect": effect_text(id),
                        "packet_kind": kind.as_str(),
                    },
                })
            });
        }
    }

    /// The output lane of a connection has ended: a failure of the transport
    /// (`Runtime::close_at_transport_end`).
    #[cold]
    fn output_over(&mut self, generation: ConnectionGeneration) {
        self.close.push((generation, "outgoing_queue_full"));
        self.output_ended.push(generation);
    }

    /// The frame `id` is for a connection that takes none any more: the core
    /// is told that it is not written. `delivers`: it is of a delivery, which
    /// goes on in the next connection of the session.
    #[cold]
    fn undeliverable(
        &mut self,
        id: EffectId,
        connection: ConnectionKey,
        kind: FrameKind,
        delivers: bool,
    ) {
        self.tell("frame_failed", || {
            json!({
                "connection": connection.generation.get().to_string(),
                "details": {
                    "effect": effect_text(id),
                    "packet_kind": kind.as_str(),
                    "code": "unusable_generation",
                },
            })
        });
        if delivers {
            self.unsent(connection.generation, id);
        }
        self.push_terminal(Input::FrameResult {
            effect: id,
            connection,
            progress: FrameProgress::Failed,
        });
    }

    /// The frame `id` of a delivery is given up: its connection closes
    /// (`Runtime::ack_target`).
    fn unsent(&mut self, generation: ConnectionGeneration, id: EffectId) {
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            && cold.closing().is_some()
        {
            cold.unsent_from.get_or_insert(id.sequence);
        }
    }

    /// One attempt: a message whose connection has no room for it, or cannot
    /// take it, is lost, and the core is told.
    #[inline]
    pub(super) fn emit_qos0<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        let id = offer.effect().id();
        let Effect::EmitQos0 {
            expiry,
            properties,
            connection,
            frame,
            cause,
            retain,
            topic,
            payload,
        } = offer.effect().effect()
        else {
            unreachable!("matched by the offer");
        };
        let (connection, origin, live) = (*connection, frame.origin(), frame.is_live());
        // A live message has no place among `frames`: only its loss
        // is reported, and by itself (`net::LiveEnd`).
        if !self.terminal_room() || !live && self.frames.len() >= self.limits.frames {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        #[cfg(feature = "test-hooks")]
        if let Qos0Origin::Consumed {
            operation: consumed,
            ..
        } = origin
            && self.holds("consume.emission")
        {
            let fields = json!({"command_kind": "Consume", "operation": operation(consumed)});
            return self.hold(offer, "consume.emission", fields);
        }
        let generation = connection.generation;
        let replay = *cause == DeliveryCause::RetainedReplay;
        let ready = match usable(self.peers, self.bindings, connection) {
            None => Err(Qos0DropReason::ConnectionClosed),
            Some(peer) => {
                let expiry = expiry.as_deref().copied();
                match codec::encode_live_segments(
                    peer.version.unwrap_or_default(),
                    Qos::AtMostOnce,
                    topic,
                    payload,
                    *retain && peer.is_told_retain(replay || origin.is_present_value()),
                    expiry.map(|value| value.interval),
                    properties.as_deref(),
                ) {
                    Ok(encoded) if encoded.total_len <= peer.max_packet_bytes() => {
                        Ok((peer, encoded, expiry))
                    }
                    _ => Err(Qos0DropReason::PacketTooLarge),
                }
            }
        };
        let mut before = FrameLink::NONE;
        // Why the message is lost, and what a live one that no frame carries
        // held.
        let (mut reason, mut lost) = (None, None);
        let decision = match ready {
            Ok((peer, encoded, expiry)) => {
                let expiry = expiry.map(|expiry| {
                    Box::new(net::WriteExpiry {
                        expiry,
                        value_offset: encoded.expiry_value_offset,
                        started: false,
                    })
                });
                let report = if live && !self.events.records("frame_written") {
                    net::WriteReport::None
                } else {
                    net::WriteReport::Complete
                };
                // The payload moves from the emission into its
                // frame; a refused frame gives it back (`Lent`).
                offer.submit_with(|effect| {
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
                    let sent = peer.io.try_send_outgoing(net::Write {
                        expiry,
                        correlation: Some((id, connection)),
                        bytes: encoded.header,
                        payload,
                        report,
                        live: frame,
                    });
                    let (frame, refused) = match sent {
                        Ok(()) => {
                            if live {
                                peer.live_given = true;
                            } else {
                                before = peer.last_frame.follow(id);
                            }
                            return SubmitResult::Accepted;
                        }
                        Err(TrySendError::Full(frame)) => (frame, Qos0DropReason::OutputSaturated),
                        Err(TrySendError::Disconnected(frame)) => {
                            (frame, Qos0DropReason::ConnectionClosed)
                        }
                    };
                    let taken = Taken::from(frame);
                    if replay && refused == Qos0DropReason::OutputSaturated {
                        return SubmitResult::NotSubmitted {
                            effect: lent.restore(taken),
                            reason: SubmitBlock::TransportBackpressure,
                        };
                    }
                    (reason, lost) = (Some(refused), taken.live);
                    SubmitResult::Accepted
                })
            }
            Err(refused) => {
                reason = Some(refused);
                offer.submit_with(|effect| {
                    if let Effect::EmitQos0 {
                        frame: Qos0Frame::Live(live),
                        ..
                    } = effect.into_parts().1
                    {
                        lost = Some(live);
                    }
                    SubmitResult::Accepted
                })
            }
        };
        if matches!(decision, SubmitDecision::Refused(_)) {
            return decision;
        }
        let Some(reason) = reason else {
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
            self.tell("frame_queued", || {
                json!({
                    "connection": generation.get().to_string(),
                    "details": {
                        "packet_kind": "PUBLISH",
                        "qos": 0,
                        "origin": qos0_origin(origin),
                        "effect": effect_text(id),
                    },
                })
            });
            return decision;
        };
        self.push_terminal(match lost {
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
        });
        decision
    }

    /// A delivery of QoS 1 or 2, which waits for room.
    #[inline]
    pub(super) fn emit_publish<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        let id = offer.effect().id();
        let Effect::EmitPublish {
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
        } = offer.effect().effect()
        else {
            unreachable!("matched by the offer");
        };
        let (connection, delivery, packet_id, claim, dup, retain) =
            (*connection, *delivery, *packet_id, *claim, *dup, *retain);
        #[cfg(feature = "test-hooks")]
        if self.holds("publish.emission") {
            let fields = json!({
                "command_kind": "Claim",
                "operation": operation(claim),
                "details": {"delivery": delivery_text(delivery)},
            });
            return self.hold(offer, "publish.emission", fields);
        }
        if self.frames_full() {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        let generation = connection.generation;
        let Some(peer) = usable(self.peers, self.bindings, connection) else {
            self.undeliverable(id, connection, FrameKind::Publish, true);
            return offer.accept_mut(|_| {});
        };
        let retain = retain && peer.is_told_retain(*cause == DeliveryCause::RetainedReplay);
        let expiry = expiry.as_deref().copied();
        let encoded = match codec::encode_delivery_segments(
            peer.version.unwrap_or_default(),
            (packet_id, *qos),
            topic,
            payload,
            dup,
            retain,
            expiry.map(|value| value.interval),
            properties.as_deref(),
        ) {
            Ok(encoded) if encoded.total_len <= peer.max_packet_bytes() => encoded,
            _ => {
                self.close.push((generation, "outgoing_packet_limit"));
                return offer.refuse(SubmitBlock::Closed);
            }
        };
        let expiry = expiry.map(|expiry| {
            Box::new(net::WriteExpiry {
                expiry,
                value_offset: encoded.expiry_value_offset,
                started: dup,
            })
        });
        let report = if self.events.records("frame_written") {
            net::WriteReport::Complete
        } else if *report || expiry.is_some() || peer.blocked_output() == Some(id) {
            net::WriteReport::Room
        } else {
            net::WriteReport::None
        };
        let reported = report != net::WriteReport::None;
        let mut sent = Ok(());
        // The payload moves from the emission into its frame; a
        // refused frame gives it back (`Lent`).
        let decision = offer.submit_with(|effect| {
            let Ok((lent, Taken { payload, .. })) = Lent::take(effect) else {
                unreachable!("matched Effect::EmitPublish");
            };
            let (frame, reason) = match peer.io.try_send_outgoing(net::Write {
                expiry,
                correlation: reported.then_some((id, connection)),
                bytes: encoded.header,
                payload,
                report,
                live: None,
            }) {
                Ok(()) => return SubmitResult::Accepted,
                Err(TrySendError::Full(frame)) => (frame, SubmitBlock::TransportBackpressure),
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
                if reported {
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
                self.tell("frame_queued", || {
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
                });
            }
            Err(SubmitBlock::TransportBackpressure) => {
                self.no_room(generation, id, FrameKind::Publish);
            }
            Err(_) => self.output_over(generation),
        }
        decision
    }

    /// A control packet, which waits for room.
    #[inline]
    pub(super) fn emit_frame<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        let id = offer.effect().id();
        let Effect::EmitFrame {
            connection,
            frame,
            publish_order,
            pubrel,
        } = offer.effect().effect()
        else {
            unreachable!("matched by the offer");
        };
        let (connection, frame) = (*connection, *frame);
        let (receive_serial, delivers) = (*publish_order, pubrel.is_some());
        let generation = connection.generation;
        let (kind, packet_id) = frame_info(frame);
        if self.frames_full() {
            return offer.refuse(SubmitBlock::QueueFull);
        }
        let Some(peer) = usable(self.peers, self.bindings, connection) else {
            self.undeliverable(id, connection, kind, delivers);
            return offer.accept_mut(|_| {});
        };
        match keep_part(peer, frame, packet_id) {
            Some(Ok(bytes)) => {
                self.push_terminal(Input::FrameResult {
                    effect: id,
                    connection,
                    progress: FrameProgress::Written {
                        confirmed: bytes,
                        total: bytes,
                    },
                });
                return offer.accept_mut(|_| {});
            }
            Some(Err(_)) => {
                self.close.push((generation, "failure_without_wire_ack"));
                return offer.refuse(SubmitBlock::Closed);
            }
            None => {}
        }
        let bytes = match control_bytes(peer, frame, &self.limits.settings) {
            Ok(bytes) => bytes,
            Err(code) => {
                #[cfg(feature = "mutants")]
                if code == "capacity_exceeded"
                    && crate::mutant::active(crate::mutant::Mutant::LegacyCapacityKeptOpen)
                {
                    return offer.refuse(SubmitBlock::Closed);
                }
                self.close.push((generation, code));
                return offer.refuse(SubmitBlock::Closed);
            }
        };
        let terminal = terminal_of(frame);
        let report = if cfg!(any(test, feature = "test-hooks")) && terminal.is_some() {
            net::WriteReport::CompleteAndWireProgress
        } else {
            net::WriteReport::Complete
        };
        match peer.io.try_send_outgoing(net::Write {
            expiry: None,
            correlation: Some((id, connection)),
            bytes,
            payload: None,
            report,
            live: None,
        }) {
            Ok(()) => {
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
                if kind == FrameKind::Connack {
                    self.connack_left(connection);
                }
                if kind != FrameKind::Pingresp {
                    self.tell("frame_queued", || {
                        json!({
                            "connection": generation.get().to_string(),
                            "details": {
                                "packet_kind": kind.as_str(),
                                "effect": effect_text(id),
                                "packet_id": packet_id.unwrap_or(0),
                            },
                        })
                    });
                }
                offer.accept_mut(|_| {})
            }
            Err(TrySendError::Full(_)) => {
                self.no_room(generation, id, kind);
                offer.refuse(SubmitBlock::TransportBackpressure)
            }
            Err(TrySendError::Disconnected(_)) => {
                self.output_over(generation);
                offer.refuse(SubmitBlock::Closed)
            }
        }
    }

    /// The CONNACK of a connection entered its output: the packets that came
    /// behind its CONNECT are served from now on, and its session is ready.
    ///
    /// Readiness is effective only after the ordered CONNACK enters the
    /// bounded writer queue: the earlier cache-install fence deliberately kept
    /// this destination ineligible for discovery. Its work notification takes
    /// an ordinary place if one is free, else waits with the others for one
    /// (`Runtime::queue_work`): the CONNACK never waits for the ordinary lane,
    /// whose packets may wait for the box it holds.
    #[cold]
    fn connack_left(&mut self, connection: ConnectionKey) {
        let generation = connection.generation;
        if let Some(peer) = self.peers.get_mut(&generation) {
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
            peer.gc_cold();
            peer.pending = false;
        }
        self.mark_pending_peers.push(generation);
        let session = connection.session;
        let room = ordinary_room(
            self.inputs,
            self.ordinary_reserved,
            self.limits.ordinary_inputs,
        );
        if !self.pending_work.is_empty() || !turn_room(room, self.queued_work_sessions) {
            if self.pending_work.len() < self.limits.capacities().sessions() {
                self.pending_work.push_back(session);
            }
        } else if self.queued_work_sessions.insert(session) {
            self.inputs.push_back(Input::WorkAvailable { session });
        }
    }
}
