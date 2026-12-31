//! A packet that a client sent: judged, decoded, then given to the core or answered.
use super::*;

impl Runtime<'_> {
    pub(super) fn packet_at(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: impl Into<net::FrameBytes>,
        observed: net::FrameObservation,
    ) -> Result<(), Failure> {
        let mut body = body.into();
        let (has_wire_progress, version, bridge) = match self.peers.get(&generation) {
            Some(peer) => (
                peer.io.has_pending_wire_progress(),
                peer.version,
                peer.bridge,
            ),
            None => {
                if !self.admit_generation(generation)? {
                    return Ok(());
                }
                (false, None, false)
            }
        };
        if has_wire_progress {
            self.wire_progress(generation)?;
        }
        #[cfg(feature = "mutants")]
        if first >> 4 == 1
            && let Some(version) = version
        {
            if crate::mutant::second_connect_ignored(version) {
                return Ok(());
            }
            if version == codec::Version::V5
                && crate::mutant::active(crate::mutant::Mutant::SecondConnectAnswered)
                && let Some(p) = self.peers.get_mut(&generation)
                && p.io
                    .try_send_outgoing(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from(vec![0x20, 3, 0, 0, 0]),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                return self.closing_reply(generation, "second_connect");
            }
        }
        if let Some(refusal) =
            verdict::before_decoding(&self.limits.settings, version, first, body.len())
        {
            return self.refuse(generation, first, &body, refusal);
        }
        // Decoded where it stays: each return through a function moves it.
        if first >> 4 == 1 {
            self.before_a_connect(generation, &body);
        }
        let bounds = Bounds {
            bridge,
            ..self.bounds()
        };
        let mut aliases = AliasesOf(&mut self.peers, generation);
        let mut decoded = match codec::decode_frame(
            version.unwrap_or_default(),
            first,
            &mut body,
            bounds,
            Some(&mut self.topic_cache),
            Some(&mut aliases),
        ) {
            Ok(decoded) => decoded,
            Err(error) => {
                return self.refuse(generation, first, &body, Refusal::Malformed(error));
            }
        };
        if self.security.is_some() && !self.has_the_right(generation, first, &body, &mut decoded)? {
            return Ok(());
        }
        if let Packet::TimedPublish { packet, interval } = decoded {
            decoded = Packet::Core(self.dated(generation, packet, interval, observed)?);
        }
        self.sys.counts.received(&decoded);
        let started = self.started;
        let p = (self.peers.get_mut(&generation))
            .ok_or_else(|| Failure::plain("generation_missing"))?;
        if p.keep_alive != 0 && p.io.last_heard().is_none() {
            p.last_packet_ns =
                u64::try_from(crate::mono::since(started).as_nanos()).unwrap_or(u64::MAX);
            self.peer_deadlines.touch(generation);
        }
        if let Some(refusal) =
            verdict::after_decoding(&decoded, p.connected, p.max_packet, p.connect_expiry)
        {
            return self.refuse(generation, first, &body, refusal);
        }
        match decoded {
            Packet::TimedPublish { .. } => Err(Failure::plain("timed_publish_not_anchored")),
            Packet::Connect(connect) => match self.admit_connect(generation, &connect)? {
                ConnectAdmission::Ready => self.connect(generation, connect),
                // The CONNECT waits for its verdict (`drain_auth_results`).
                ConnectAdmission::Pending => self.wait_for_credentials(generation, connect),
                ConnectAdmission::Answered => Ok(()),
            },
            Packet::Requests(requests) => self.requests_came(generation, requests, body),
            Packet::Disconnect {
                expiry,
                publish_will,
            } => self.client_disconnects(generation, expiry, publish_will),
            Packet::Core(packet) => {
                p.ingress = p
                    .ingress
                    .checked_add(1)
                    .ok_or_else(|| Failure::plain("ingress_exhausted"))?;
                let (ingress_order, session) = (p.ingress, p.session);
                match packet {
                    InboundPacket::Publish {
                        packet_id: Some(id),
                        qos,
                        dup,
                        ..
                    } => {
                        // A publication with an identifier needs a place of the
                        // window of its client.
                        let placed = (p.receiving_mut())
                            .publish_qos(id.get(), ingress_order, qos)
                            .is_ok();
                        self.events
                            .counted(&self.local_tallies)
                            .emit_with("publish_validated", || {
                                json!({
                                    "connection": generation.get().to_string(),
                                    "details": {
                                        "packet_id": id.get(),
                                        "qos": qos.to_wire(),
                                        "dup": dup,
                                        "publish_order": ingress_order.to_string(),
                                    },
                                })
                            })
                            .map_err(event_failure)?;
                        if !placed && !self.a_place_came(generation, ingress_order, id, qos)? {
                            return self.finds_no_place(
                                generation,
                                ingress_order,
                                first,
                                &body,
                                packet,
                            );
                        }
                    }
                    InboundPacket::Pubrel { packet_id } => {
                        if let Some(window) = p.receiving.as_mut() {
                            window.pubrel_observed(packet_id.get());
                        }
                    }
                    InboundPacket::Puback { packet_id, reason } => {
                        // The durable identity belongs to this transport's
                        // confirmed CONNECT. A takeover may already have moved
                        // owner authority while its old Close effect is blocked.
                        // Preserve the original key, never retarget or fail other
                        // connections merely because this generation is stale.
                        let session =
                            session.ok_or_else(|| Failure::plain("puback_session_unconfirmed"))?;
                        let connection = ConnectionKey {
                            session,
                            generation,
                        };
                        return self.puback_came(connection, packet_id, reason);
                    }
                    InboundPacket::Qos2Ack {
                        kind,
                        packet_id,
                        reason,
                    } => {
                        let session = session
                            .ok_or_else(|| Failure::plain("qos2_ack_session_unconfirmed"))?;
                        let connection = ConnectionKey {
                            session,
                            generation,
                        };
                        let target = self.ack_target(connection, packet_id);
                        return self.queue(Input::ObservedQos2Ack {
                            connection,
                            kind,
                            packet_id,
                            reason,
                            target,
                        });
                    }
                    _ => {}
                }
                self.queue(Input::Packet {
                    connection: generation,
                    ingress_order,
                    packet,
                })
            }
        }
    }

    /// What the decoding of a CONNECT alone reads: whether its listener offers
    /// credentials (elsewhere the decoder refuses them as outside the profile),
    /// the versions that it serves, and whether the client is a bridge.
    #[cold]
    fn before_a_connect(&mut self, generation: ConnectionGeneration, body: &[u8]) {
        codec::offer_credentials(self.credentials_offered(generation));
        codec::serve_versions(self.versions(generation));
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.bridge = codec::of_a_bridge(body);
        }
    }

    /// Whether the client may send `decoded`; the refusal is told otherwise. A
    /// SUBSCRIBE is marked with the filters that are refused.
    fn has_the_right(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: &[u8],
        decoded: &mut Packet,
    ) -> Result<bool, Failure> {
        let Some(security) = &self.security else {
            return Ok(true);
        };
        let principal = (self.peers.get(&generation)).and_then(|peer| peer.io.principal());
        if let Some(refusal) = verdict::rights(&security.policy, principal, decoded, body) {
            #[cfg(feature = "mutants")]
            if refusal == Refusal::NotAuthorized("publish")
                && (self.peers.get(&generation))
                    .is_some_and(|peer| peer.version == Some(codec::Version::V311))
                && crate::mutant::active(crate::mutant::Mutant::LegacyUnauthorizedPublishDropped)
            {
                return Ok(false);
            }
            return self
                .refuse(generation, first, body, refusal)
                .map(|()| false);
        }
        if let Packet::Core(InboundPacket::Subscribe {
            filters, denied, ..
        }) = decoded
            && let Some(principal) = principal
        {
            *denied = security.policy.denied_filters(principal, filters);
            if *denied != 0 {
                self.events
                    .emit("authorization_refused", subscribe_denied(generation))
                    .map_err(event_failure)?;
            }
        }
        Ok(true)
    }

    /// A publication that expires, dated from the moment its frame was read whole.
    fn dated(
        &mut self,
        generation: ConnectionGeneration,
        mut packet: InboundPacket,
        interval: u32,
        observed: net::FrameObservation,
    ) -> Result<InboundPacket, Failure> {
        // This may be older than the reactor's latest clock reading:
        // channel and pending-CONNECT waits consume message lifetime.
        let observed = observed.map_err(|error| Failure::plain(error.code()))?;
        let expiry = MessageExpiry { observed, interval };
        let InboundPacket::Publish {
            expiry: saved,
            topic,
            qos,
            retain,
            ..
        } = &mut packet
        else {
            return Err(Failure::plain("timed_publish_kind"));
        };
        *saved = Some(expiry);
        let topic =
            std::str::from_utf8(topic.as_slice()).map_err(|_| Failure::plain("invalid_topic"))?;
        self.events
            .emit_with("message_expiry_received", || {
                let mut details = json!({
                    "qos": qos.to_wire(),
                    "retain": retain,
                    "interval": interval,
                    "authority": "reader_frame_completion",
                    "logical": observed.logical.to_string(),
                });
                crate::events::insert_text(&mut details, "topic", topic);
                json!({
                    "connection": generation.get().to_string(),
                    "details": details,
                })
            })
            .map_err(event_failure)?;
        self.message_clock_needed = true;
        Ok(packet)
    }

    /// A request for several filters, served by turns.
    fn requests_came(
        &mut self,
        generation: ConnectionGeneration,
        requests: codec::FilterRequests,
        body: net::FrameBytes,
    ) -> Result<(), Failure> {
        let p = (self.peers.get_mut(&generation))
            .ok_or_else(|| Failure::plain("generation_missing"))?;
        if p.cold
            .as_deref()
            .is_some_and(|cold| cold.requests.is_some())
        {
            return Err(Failure::plain("requests_overlap"));
        }
        if !requests.unsubscribe
            && let Some(session) = p.session
        {
            self.owner.owe_suback(session, true);
        }
        // `serve_requests` answers it at once when it refuses each filter.
        let length = p.arrived.take(p.ingress + 1).unwrap_or_default();
        let cold = p.cold_mut();
        cold.requests = Some(Requests {
            left: requests,
            body,
            length,
            codes: Vec::with_capacity(requests.filters),
            awaiting: false,
            denied: false,
        });
        self.pending_peers.insert(generation);
        self.serve_requests(generation)
    }

    /// Whether the answers that have left freed a place for this publication,
    /// which had none.
    #[cold]
    fn a_place_came(
        &mut self,
        generation: ConnectionGeneration,
        ingress_order: u64,
        id: mqttiumd_contract::ids::InboundPacketId,
        qos: mqttiumd_contract::packet::Qos,
    ) -> Result<bool, Failure> {
        if !(self.peers.get(&generation)).is_some_and(|peer| peer.io.has_pending_written()) {
            return Ok(false);
        }
        // A failure of the transport does not overtake the packets it decoded
        // before: the visit closes on it once those read with this one are
        // applied.
        if let Some(code) = self.collect_written(generation)? {
            if let Some(peer) = self.peers.get_mut(&generation) {
                peer.cold_mut().write_failure.get_or_insert(code);
            }
            self.pending_peers.insert(generation);
        }
        Ok((self.peers.get_mut(&generation)).is_some_and(|peer| {
            (peer.receiving_mut())
                .publish_qos(id.get(), ingress_order, qos)
                .is_ok()
        }))
    }

    /// A publication over the window of its client.
    #[cold]
    fn finds_no_place(
        &mut self,
        generation: ConnectionGeneration,
        ingress_order: u64,
        first: u8,
        body: &[u8],
        packet: InboundPacket,
    ) -> Result<(), Failure> {
        let answer_leaves = self.window_releases(generation).next().is_some();
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        // The publication waits while a place comes free without
        // the client, so the broker never has more of them than
        // the Receive Maximum. Once every place waits for a
        // PUBREL, one more is a violation of MQTT 5. MQTT 3.1.1
        // announces no maximum: there it is pressure, and the
        // PUBREL is looked for behind it (record 0060).
        if answer_leaves
            || p.version == Some(codec::Version::V311)
            || p.receiving
                .as_ref()
                .is_some_and(|window| window.frees_a_place())
        {
            let cold = p.cold_mut();
            if cold.deferred_publish.is_some() {
                return Err(Failure::plain("deferred_publish_overlap"));
            }
            cold.deferred_publish = Some(DeferredPublish {
                packet,
                ingress_order,
            });
            self.pending_peers.insert(generation);
            self.events
                .emit(
                    "publish_waiting_wire",
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {"publish_order": ingress_order.to_string()},
                    }),
                )
                .map_err(event_failure)?;
            return Ok(());
        }
        self.refuse(generation, first, body, Refusal::ReceiveMaximum)
    }

    fn puback_came(
        &mut self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        reason: u8,
    ) -> Result<(), Failure> {
        // This is the authoritative observation boundary: decoded
        // bytes have left the reader channel, but this input has
        // not entered either owner queue. Missing means finalNone.
        let target = self.ack_target(connection, packet_id);
        self.puback_observation = self
            .puback_observation
            .checked_add(1)
            .ok_or_else(|| Failure::plain("puback_observation_exhausted"))?;
        let observation = self.puback_observation;
        self.counted()
            .emit_with("puback_observed", || {
                puback_fields(
                    connection,
                    packet_id,
                    reason,
                    target,
                    Some(observation),
                    "observed",
                )
            })
            .map_err(event_failure)?;
        #[cfg(feature = "test-hooks")]
        if self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|dir| consume_control(&dir.join("copy-next-puback-observation")))
        {
            let copied = CopiedPuback {
                connection,
                packet_id,
                reason,
                target,
                observation: self.puback_observation,
            };
            self.events
                .emit("puback_observation_copied", copied.fields("copied"))
                .map_err(event_failure)?;
            self.held_for_hooks.copied_puback = Some(copied);
        }
        self.queue(Input::ObservedPuback {
            connection,
            packet_id,
            reason,
            target,
        })
    }
}

impl Runtime<'_> {
    /// A PUBACK the owner ignored, journalled (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn journal_puback_ignored(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        reason: u8,
        target: Option<PubackTarget>,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.counted()
            .emit(
                "puback_ignored",
                puback_fields(connection, packet_id, reason, target, None, code),
            )
            .map_err(event_failure)
    }

    /// The deliveries that an acknowledgement read now would name (tests).
    #[cfg(test)]
    pub(super) fn awaited_acks(&self) -> Vec<(ConnectionKey, OutboundPacketId)> {
        self.peers
            .iter()
            .filter_map(|(&generation, peer)| {
                let session = peer.session?;
                Some(ConnectionKey {
                    session,
                    generation,
                })
            })
            .flat_map(|connection| {
                self.owner
                    .outgoing_packet_ids(connection.session)
                    .filter(move |&packet_id| self.ack_target(connection, packet_id).is_some())
                    .map(move |packet_id| (connection, packet_id))
            })
            .collect()
    }

    /// The delivery that an acknowledgement read now names
    /// (`Owner::sent_ack_target`), unless its frame was given up.
    pub(super) fn ack_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
    ) -> Option<PubackTarget> {
        let target = self.owner.sent_ack_target(connection, packet_id)?;
        #[cfg(feature = "test-hooks")]
        if self
            .held_for_hooks
            .emission_barriers
            .iter()
            .any(|held| held.effect.id() == target.frame)
        {
            return None;
        }
        let unsent_from = self
            .peers
            .get(&connection.generation)?
            .cold
            .as_deref()
            .and_then(|cold| cold.unsent_from);
        unsent_from
            .is_none_or(|first| target.frame.sequence < first)
            .then_some(target)
    }

    pub(super) fn admit_generation(
        &self,
        generation: ConnectionGeneration,
    ) -> Result<bool, Failure> {
        if self.peers.contains_key(&generation) {
            return Ok(true);
        }
        self.events
            .emit(
                "stale_generation_ignored",
                json!({"connection":generation.get().to_string()}),
            )
            .map_err(event_failure)?;
        Ok(false)
    }
}
