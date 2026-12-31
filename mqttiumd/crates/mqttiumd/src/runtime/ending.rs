//! The end of a connection: what decides it, what it waits for, what it leaves.
use super::*;

impl Runtime<'_> {
    /// A decision to close the connection without a closing reply
    /// (`Peer::set_closing` takes one with it): its code and the clocks, and
    /// for the client's DISCONNECT (`disconnect`: its session expiry, its
    /// Will decision and the session clock at its decoding) its intent.
    /// Returns what is decided (`PeerCold::decide_close`): a later call
    /// changes nothing.
    pub(super) fn latch_close_facts(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
        disconnect: Option<(Option<SessionExpiry>, Option<bool>, u64)>,
    ) -> Result<Option<CloseFacts>, Failure> {
        if !self.peers.contains_key(&generation) {
            return Ok(None);
        }
        self.abandon_pending_connect(generation);
        let peer = &self.peers[&generation];
        if let Some(facts) = peer.cold.as_ref().and_then(|c| c.closing()) {
            return Ok(Some(facts));
        }
        let facts = CloseFacts {
            code,
            decided: crate::mono::now(),
            observed_at: match disconnect {
                Some((_, _, observed_at)) => observed_at,
                None => self.session_now()?,
            },
            expiry: disconnect.and_then(|(expiry, _, _)| expiry),
            will: disconnect.and_then(|(_, will, _)| will),
        };
        self.no_longer_reads(generation);
        let peer = self.peers.get_mut(&generation).expect("live peer");
        Ok(Some(
            peer.cold_mut().decide_close(facts, disconnect.is_some()),
        ))
    }

    /// The end of `generation` begins, by a decision to close it, by the end of
    /// its client's input or of its transport, or by a write that failed.
    /// Whatever that end waits for (`end_waits`), what is published from now on
    /// is for its session, as if it were away (`Owner::connection_leaves`). The
    /// mark also covers the case of a pending CONNECT. A
    /// CONNECT is still answered, for what its client sent behind it: the step
    /// that gives the core the settings then gives it the mark too.
    pub(super) fn no_longer_reads(&mut self, generation: ConnectionGeneration) {
        if let Some(peer) = self.peers.get(&generation) {
            peer.io.mark_leaving();
            self.owner.connection_leaves(generation);
        }
    }

    /// The closing flush (ADR 0076): the facts are latched now,
    /// and the connection retires once every frame
    /// admitted so far has left its transport (the watermark,
    /// `Connection::flush_complete`), at the closing fallback, or when its
    /// transport ends. Taken for a closing reply the core queued (a
    /// refusal, its DISCONNECT, a take-over) and for the end of the peer's
    /// input (`on_input_ended`); a second call raises the target to what
    /// was admitted since.
    fn begin_closing_flush(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let Some(facts) = self.latch_close_facts(generation, code, None)? else {
            return Ok(());
        };
        let peer = self.peers.get_mut(&generation).expect("live peer");
        if peer.retire_code().is_some() {
            return Ok(());
        }
        let (target, done) = peer.io.arm_flush();
        // On TLS the visit of the connection retires it, once the frame
        // facts before the flush are applied (its terminal grace).
        if done >= target && !peer.io.is_tls() {
            return self.close(generation, facts.code);
        }
        peer.cold_mut().flush_to(target);
        self.pending_peers.insert(generation);
        Ok(())
    }

    /// The close of a connection is decided by the failure of its
    /// transport or the end of its peer's input while no decision is
    /// latched. Every complete packet the transport decoded before is older
    /// than that decision (record 0076, point 5): that prefix is read once,
    /// in reception order (what waits behind a publication, the held
    /// packet, the transport's lane without waiting, no later bytes) and
    /// judged as `Runtime::judge_prefix` does, a packet held behind a
    /// pending Open included. Nothing of it is admitted: no publication is
    /// taken or acknowledged, no request applied, a PUBREL leaves its
    /// exchange awaiting it. The first established protocol error decides
    /// the close, as a loss; otherwise the first valid DISCONNECT decides
    /// it with its own facts. The read stops at a refused header, a second
    /// CONNECT or an end. With neither, the caller's decision stands. The
    /// deciding packet ends the connection as in its turn
    /// (`Runtime::end_on`): its refusal is written while the
    /// output still writes (a half-close).
    pub(super) fn take_up_decoded_prefix(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<PrefixOutcome, Failure> {
        let Some((packet, decision)) = self.decoded_prefix_decision(generation) else {
            return Ok(PrefixOutcome::Nothing);
        };
        // As in its turn, with its refusal while the output writes (a
        // half-close); its decision latched should that reading not decide.
        if self.end_on(generation, &packet, decision)? {
            return Ok(PrefixOutcome::Read);
        }
        self.latch_prefix_decision(generation, decision)?;
        Ok(PrefixOutcome::Latched(decision))
    }

    /// What the decoded prefix of `generation` decides, read once and
    /// judged (`Runtime::judge_prefix`) without reading any packet of it:
    /// the deciding packet and its decision, or `None`.
    pub(super) fn decoded_prefix_decision(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<((u8, net::FrameBytes, net::FrameObservation), PrefixDecision)> {
        let peer = self.peers.get_mut(&generation)?;
        if peer.closing().is_some() {
            return None;
        }
        // Before its CONNECT is read a connection has no prefix to read.
        peer.version?;
        let mut prefix: Vec<behind::Packet> = Vec::new();
        if let Some(cold) = peer.cold.as_deref() {
            prefix.extend(cold.behind.iter().cloned());
            if let Some(packet) = &cold.held_packet {
                prefix.push(packet.clone());
            }
        }
        let kept = prefix.len();
        if peer.io.has_pending_incoming() {
            let mut lane = VecDeque::new();
            let _ = peer.io.drain_incoming(&mut lane, net::INPUT_SLOTS + 1);
            for incoming in lane {
                match incoming {
                    net::Incoming::Packet {
                        first,
                        body,
                        observed,
                    } => prefix.push((first, body, observed)),
                    net::Incoming::Authenticated { .. } => {}
                    _ => break,
                }
            }
        }
        if prefix.is_empty() {
            return None;
        }
        let mut aliases = self.peers.get(&generation)?.aliases.clone();
        let decided = self.judge_prefix(generation, 0, &mut aliases, prefix.iter());
        // What the lane had before that packet is read once and goes with it.
        let end = decided.map_or(prefix.len(), |(at, _)| at);
        for &(first, ..) in prefix.get(kept..end).unwrap_or_default() {
            if first >> 4 == 3
                && let Some(peer) = self.peers.get_mut(&generation)
            {
                peer.cold_mut().note_not_taken(first);
            }
        }
        let (at, decision) = decided?;
        Some((prefix.swap_remove(at), decision))
    }

    /// A close the broker decides for its own reason (a deadline, the
    /// bound of what is kept behind a waiting publication, a take-over,
    /// a delivery over the client's maximum packet size, the shutdown),
    /// at an instant when packets of the connection may be decoded and
    /// unread: what they decide comes first, in reception order
    /// (`Runtime::take_up_decoded_prefix`); `code` decides only when
    /// nothing in them does.
    pub(super) fn close_decided(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        match self.take_up_decoded_prefix(generation)? {
            PrefixOutcome::Nothing => self.close(generation, code),
            PrefixOutcome::Read => Ok(()),
            PrefixOutcome::Latched(decision) => {
                self.drain_inputs()?;
                self.close(generation, decision.code())
            }
        }
    }

    /// The occurrences of `generation`'s receive window whose terminal
    /// answer is queued and may be written: each may free its slot. A
    /// publication over the window waits for one (`Runtime::packet_at`),
    /// and takes its place when read in a prefix (`ShadowWindow`).
    pub(super) fn window_releases(
        &self,
        generation: ConnectionGeneration,
    ) -> impl Iterator<Item = (u16, Option<u64>, crate::receiving::Terminal)> + '_ {
        let peer = self.peers.get(&generation);
        let waiting = peer.map_or_else(Vec::new, |p| self.waiting_frames(generation, p.last_frame));
        waiting.into_iter().filter_map(move |effect| {
            let frame = self.frames.get(&effect)?;
            let (id, terminal) = frame.packet_id.zip(frame.terminal)?;
            peer?
                .receiving_can_complete(id, frame.receive_serial, terminal)
                .then_some((id, frame.receive_serial, terminal))
        })
    }

    /// What `packets`, decoded by `generation`'s transport and read next in
    /// order after its waiting publication, would decide, admitting none of
    /// them: the first protocol error the broker establishes, else the
    /// first valid DISCONNECT, else nothing. With the ordinary decoder and
    /// the checks that need no owner or store state: a second CONNECT, the
    /// MQTT 5 maximum packet size, and the receive window as reading each
    /// publication would leave it (`ShadowWindow`, the releases those of
    /// `Runtime::packet_at`), once the session is open. The first `judged` of
    /// them were judged before and end nothing: they only take their places in
    /// the window. `aliases` are those that these leave, and then those that
    /// all of them do.
    fn judge_prefix<'b>(
        &self,
        generation: ConnectionGeneration,
        judged: usize,
        aliases: &mut TopicAliases,
        packets: impl Iterator<Item = &'b behind::Packet>,
    ) -> Option<(usize, PrefixDecision)> {
        let peer = self.peers.get(&generation)?;
        let version = peer.version?;
        let mut window = (version == codec::Version::V5 && peer.connected).then(|| ShadowWindow {
            window: match peer.receiving.as_deref() {
                Some(window) => window.clone(),
                None => crate::receiving::Window::new(peer.window),
            },
            releases: self.window_releases(generation).collect(),
        });
        if let Some(window) = &mut window
            && let Some(InboundPacket::Publish {
                packet_id: Some(id),
                qos,
                ..
            }) = peer
                .cold
                .as_deref()
                .and_then(|cold| cold.deferred_publish.as_ref())
                .map(|deferred| &deferred.packet)
        {
            // Pressure, judged when it was read: it takes the place it
            // waits for.
            let _ = window.admit(id.get(), *qos);
        }
        let judge = prefix::Judge {
            version,
            bounds: Bounds {
                bridge: peer.bridge,
                ..self.bounds()
            },
            settings: &self.limits.settings,
            max_packet: peer.max_packet,
            connect_expiry: peer.connect_expiry,
            policy: (self.security.as_ref())
                .map(|security| (&*security.policy, peer.io.principal())),
        };
        let decided = judge.first_decision(window, judged, aliases, packets);
        #[cfg(test)]
        if decided.is_some() {
            prefix::DECIDED.with(|decided| decided.set(decided.get() + 1));
        }
        decided
    }

    /// A packet that may pass the waiting publication
    /// (`Peer::overtakes_deferred`) cannot pass one kept behind it
    /// that ends the connection, received first: what the packets kept
    /// behind decide, if anything (`Runtime::judge_prefix`). Those that were
    /// judged are not read again: the window can only have more room since.
    pub(super) fn blocking_decision(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Option<(usize, PrefixDecision)> {
        let peer = self.peers.get(&generation)?;
        let behind = &peer.cold.as_deref()?.behind;
        if behind.all_judged() {
            return None;
        }
        let (judged, aliases) = behind.judged();
        let mut aliases = aliases.unwrap_or(&peer.aliases).clone();
        let decided = self.judge_prefix(generation, judged, &mut aliases, behind.iter());
        if decided.is_none() {
            let peer = self.peers.get_mut(&generation)?;
            peer.cold.as_deref_mut()?.behind.note_judged(aliases);
        }
        decided
    }

    /// Latches what a prefix decided as the decision to close.
    pub(super) fn latch_prefix_decision(
        &mut self,
        generation: ConnectionGeneration,
        decision: PrefixDecision,
    ) -> Result<(), Failure> {
        match decision {
            PrefixDecision::Refused(refusal) => self
                .latch_close_facts(generation, refusal.code(), None)
                .map(drop),
            PrefixDecision::Disconnect(expiry, publish_will) => {
                self.latch_client_disconnect(generation, expiry, publish_will)
            }
        }
    }

    /// One that may pass found a packet kept behind the waiting publication that
    /// ends the connection (`Runtime::blocking_decision`): that packet is
    /// taken now, ahead of the publication, as in its turn, with the
    /// ordinary refusal and closing flush. Waiting would hold the
    /// connection with nothing able to free its window. A publication over
    /// what the window can become is refused as `Runtime::packet_at`
    /// refuses one (`Runtime::refuse_receive_maximum`).
    pub(super) fn close_on_blocking_decision(
        &mut self,
        generation: ConnectionGeneration,
        at: usize,
        decision: PrefixDecision,
    ) -> Result<(), Failure> {
        let Some(packet) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.behind.remove(at))
        else {
            return Ok(());
        };
        // The packet ends the connection as in its turn; should it
        // not, its decision does.
        if !self.end_on(generation, &packet, decision)? {
            self.latch_prefix_decision(generation, decision)?;
            self.drain_inputs()?;
            return self.close(generation, decision.code());
        }
        Ok(())
    }

    /// Ends the connection on the packet that decides a prefix
    /// (`Runtime::judge_prefix`), as its reading in its turn does. Whether the
    /// connection's close is decided after it.
    fn end_on(
        &mut self,
        generation: ConnectionGeneration,
        (first, body, _): &behind::Packet,
        decision: PrefixDecision,
    ) -> Result<bool, Failure> {
        if (self.peers.get(&generation)).is_some_and(|peer| peer.io.has_pending_wire_progress()) {
            self.wire_progress(generation)?;
        }
        match decision {
            PrefixDecision::Refused(refusal) => self.refuse(generation, *first, body, refusal)?,
            PrefixDecision::Disconnect(expiry, publish_will) => {
                self.client_disconnects(generation, expiry, publish_will)?;
            }
        }
        Ok(self
            .peers
            .get(&generation)
            .is_none_or(|peer| peer.closing().is_some()))
    }

    /// Ends a connection on a packet of its client that is refused, and says why
    /// to the client where the protocol has a packet for it.
    #[cold]
    #[inline(never)]
    pub(super) fn refuse(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: &[u8],
        refusal: Refusal,
    ) -> Result<(), Failure> {
        match refusal {
            Refusal::TooLarge => self.header_refused(generation, refusal.code()),
            Refusal::Malformed(error) => self.refuse_malformed(generation, first, body, error),
            Refusal::NotAuthorized(stage) => self.authorization_refusal(generation, stage, None),
            Refusal::ExpiryForbidden => {
                let told = ("SessionExpiryIncreaseForbidden", 0x82);
                self.close_told(generation, told, refusal.code())
            }
            Refusal::ReceiveMaximum => self.refuse_receive_maximum(generation),
            Refusal::SecondConnect
            | Refusal::NoPrincipal
            | Refusal::BeforeConnack
            | Refusal::AnswerTooLong => self.close(generation, refusal.code()),
        }
    }

    /// A packet that does not decode: the answer of its error, a CONNACK to a
    /// CONNECT, then the closing flush.
    fn refuse_malformed(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: &[u8],
        error: codec::Error,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "packet_refused",
                json!({
                    "connection": generation.get().to_string(),
                    "details": {"code": error.code(), "reason": error.reason_code()},
                }),
            )
            .map_err(event_failure)?;
        // Refusal output has the same bounded absolute write path as business frames.
        if let Some(p) = self.peers.get_mut(&generation) {
            let cap = if p.connected {
                Some(p.max_packet)
            } else {
                error.peer_maximum()
            };
            #[cfg(feature = "mutants")]
            let cap = cap.map(|cap| {
                if crate::mutant::refusal_unbounded() {
                    u32::MAX
                } else {
                    cap
                }
            });
            #[cfg(feature = "mutants")]
            let cap = cap.or_else(|| {
                (!p.connected)
                    .then(|| crate::mutant::malformed_legacy_connect_cap(first, body))
                    .flatten()
            });
            let response_version = p
                .version
                .or_else(|| {
                    (first >> 4 == 1)
                        .then(|| codec::connect_response_version(body))
                        .flatten()
                })
                .unwrap_or_default();
            let before_connack = !p.connected;
            if let Some(cap) = cap
                && let Some(bytes) = codec::refusal_for(response_version, error, before_connack)
                && bytes.len() <= cap as usize
                && p.io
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
                #[cfg(feature = "mutants")]
                let kept_open = (!p.connected
                    && crate::mutant::refusal_kept_open(response_version, error.code()))
                    || (p.connected
                        && crate::mutant::connected_refusal_kept_open(
                            response_version,
                            error.reason_code(),
                        ));
                #[cfg(feature = "mutants")]
                if !p.connected && first >> 4 == 1 {
                    crate::mutant::note_refused_connect(response_version);
                }
                #[cfg(feature = "mutants")]
                if kept_open {
                    self.pending_peers.insert(generation);
                    return Ok(());
                }
                return self.closing_reply(generation, "packet_refused");
            }
        }
        self.close(generation, "packet_refused")
    }

    /// The client's DISCONNECT ends its connection.
    pub(super) fn client_disconnects(
        &mut self,
        generation: ConnectionGeneration,
        expiry: Option<SessionExpiry>,
        publish_will: bool,
    ) -> Result<(), Failure> {
        self.latch_client_disconnect(generation, expiry, publish_will)?;
        // Earlier decoded packets precede this close in the TCP stream.
        // Apply their facts while this generation is authoritative;
        // accepted durable work then outlives its transport.
        self.drain_inputs()?;
        self.close(generation, "client_disconnect")
    }

    /// A publication beyond the MQTT 5 Receive Maximum ends the connection:
    /// DISCONNECT 0x93 when it fits the client's maximum and the output
    /// takes it, then the closing flush; at once otherwise. MQTT 3.1.1
    /// writes no refusal.
    fn refuse_receive_maximum(&mut self, generation: ConnectionGeneration) -> Result<(), Failure> {
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        if p.tell_disconnect(0x93) {
            return self.closing_reply(generation, "receive_maximum");
        }
        self.close(generation, "receive_maximum")
    }

    /// The facts of the client's DISCONNECT, latched as the decision to
    /// close: its Session Expiry Interval and its Will decision, at the
    /// session clock of now, also given to an Open still pending.
    fn latch_client_disconnect(
        &mut self,
        generation: ConnectionGeneration,
        expiry: Option<SessionExpiry>,
        publish_will: bool,
    ) -> Result<(), Failure> {
        // `persistent_client_expiration` bounds the new interval too.
        let expiry = expiry.map(|expiry| self.limits.settings.session_expiry(expiry));
        let observed_at = self.session_now()?;
        let p = self
            .peers
            .get(&generation)
            .ok_or_else(|| Failure::plain("generation_missing"))?;
        let connect_expiry = p.connect_expiry;
        let will_managed = p.will_managed;
        self.latch_close_facts(
            generation,
            "client_disconnect",
            Some((expiry, Some(publish_will), observed_at)),
        )?;
        if let Some(pending) = self.session_requests.of_mut(generation) {
            pending.close_intent = Some(CloseIntent {
                expiry: expiry.unwrap_or(connect_expiry),
                observed_at,
                explicit: expiry.is_some(),
                will: will_managed.then_some(publish_will),
            });
        }
        Ok(())
    }

    /// A close the failure of the transport decided (`code`): what the
    /// transport decoded before may decide it first
    /// (`Runtime::take_up_decoded_prefix`).
    pub(super) fn close_at_transport_end(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.take_up_before_transport_end(generation)?;
        self.close(generation, code)
    }

    /// What decides the close of `generation`, whose transport failed or
    /// ended, before that failure: a packet it had decoded, else the end of
    /// its input that waits (`end_waits`), read before.
    pub(super) fn take_up_before_transport_end(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        self.take_up_decoded_prefix(generation)?;
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            && cold.closing().is_none()
            && let Some(mut end) = cold.end_wait.as_mut().and_then(|wait| wait.input.take())
        {
            end.decided = crate::mono::now();
            cold.input_end = Some(end);
        }
        Ok(())
    }

    /// The peer ended its input (`code`) and its transport still writes:
    /// the end is taken once everything received before it is
    /// (`take_input_end`), as a DISCONNECT is.
    pub(super) fn on_input_ended(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let end = CloseFacts {
            code,
            decided: crate::mono::now(),
            observed_at: self.session_now()?,
            expiry: None,
            will: None,
        };
        self.take_input_end(generation, end)
    }

    /// Takes the end of the peer's input, or keeps it until nothing that
    /// was received before it waits (`end_waits`). It is the decision to
    /// close, unless one came before. Its facts are reserved
    /// (`PeerCold::input_end`) before the inputs already queued are applied,
    /// as the connection's last: their replies are queued, and a closing
    /// reply or a close among them takes the end's facts (the end was
    /// decided before it), even when its flush is done at once. Then
    /// everything queued for the connection is flushed before it retires.
    fn take_input_end(
        &mut self,
        generation: ConnectionGeneration,
        mut end: CloseFacts,
    ) -> Result<(), Failure> {
        let closing = |runtime: &Self| {
            runtime
                .peers
                .get(&generation)
                .is_none_or(|peer| peer.closing().is_some())
        };
        if !closing(self)
            && let Some(peer) = self.peers.get_mut(&generation)
        {
            // The flush that follows has its whole time.
            end.decided = crate::mono::now();
            peer.cold_mut().input_end = Some(end);
        }
        self.end_begins(generation);
        self.drain_inputs()?;
        if !closing(self) && self.end_waits(generation, Some(end)) {
            return Ok(());
        }
        self.begin_closing_flush(generation, end.code)
    }

    /// Whether an end of `generation` waits: the end `input` of its input
    /// for everything received before it, any other (`None`) for what the
    /// core has put aside. It waits until its turn, or until nothing of the
    /// client was taken for a time (`EndWait::span`). One that
    /// waits behind other packets of the line only is not visited meanwhile
    /// (`rests_in_line`).
    #[cold]
    #[inline(never)]
    pub(super) fn end_waits(
        &mut self,
        generation: ConnectionGeneration,
        input: Option<CloseFacts>,
    ) -> bool {
        let in_line = self.deferred_inputs.holds_packets_of(generation);
        let in_core = in_line
            || self.inputs.all().any(|input| {
                matches!(input, Input::Packet { connection, .. } if *connection == generation)
            });
        let progress = self.progress_at;
        let span = self.limits.settings.bounds.credit;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return false;
        };
        let behind = input.is_some() && peer.cold.as_deref().is_some_and(PeerCold::holds_packets);
        if !in_core && !behind {
            // Nothing is before it. The limit, once reached, stays so.
            if let Some(cold) = peer.cold.as_mut()
                && cold
                    .end_wait
                    .as_ref()
                    .is_some_and(|wait| wait.since.is_some())
            {
                cold.end_wait = None;
            }
            return false;
        }
        let now = crate::mono::now();
        let taken = peer.io.output_progress().taken;
        let cold = peer.cold_mut();
        // A connection that waited for a credit already goes on with that
        // wait: closed for it, it waits no more.
        let since = cold
            .capacity_wait
            .map_or(now, |since| since.max(progress.credit));
        let wait = cold.end_wait.get_or_insert(EndWait {
            since: Some(since),
            span,
            input: None,
            in_line,
            taken,
        });
        wait.stands(in_line, progress.line);
        shorten_for_room(&mut self.peer_deadlines, generation, peer, self.started);
        let at_limit = self.end_at_limit(generation, now);
        if at_limit {
            self.give_up_before_end(generation);
        }
        let peer = self.peers.get_mut(&generation).expect("live peer");
        let cold = peer.cold_mut();
        // What is left then asks for no new work, and may be a DISCONNECT: it
        // is read first.
        if at_limit && !(input.is_some() && cold.holds_packets()) {
            return false;
        }
        cold.end_wait.as_mut().expect("the wait above").input = input;
        cold.input_end = None;
        self.peer_deadlines
            .arm(generation, peer, self.started, progress);
        if self.rests_in_line(generation) {
            self.pending_peers.remove(&generation);
        } else {
            self.pending_peers.insert(generation);
        }
        true
    }

    /// The turn, in a visit, of the end of an input that waits
    /// (`EndWait`), or that the transport reported and the connection has
    /// not reached: taken if nothing is before it any more. At its limit,
    /// the requests for new work that the connection still holds are given
    /// up; so is, once everything received is read, a publication that waits
    /// for its window when each place of it waits for a PUBREL, which cannot
    /// come.
    #[cold]
    #[inline(never)]
    pub(super) fn input_end_turn(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        if (self.peers.get(&generation)).is_some_and(|peer| peer.io.input_ended()) {
            self.no_longer_reads(generation);
        }
        let in_line = self.deferred_inputs.holds_packets_of(generation);
        let progress = self.progress_at;
        let span = self.limits.settings.bounds.credit;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        if !peer.connected || peer.closing().is_some() {
            return Ok(());
        }
        let ended = peer.io.input_ended();
        let blocked = peer.lookahead_blocked();
        let taken = peer.io.output_progress().taken;
        let window_stuck = peer
            .receiving
            .as_ref()
            .is_some_and(|window| window.all_wait_for_remote_pubrel());
        let Some(cold) = peer.cold.as_deref_mut() else {
            return Ok(());
        };
        if cold.end_wait.is_none() && !(ended && cold.holds_packets()) {
            return Ok(());
        }
        let now = crate::mono::now();
        let wait = cold.end_wait.get_or_insert(EndWait {
            since: Some(now),
            span,
            input: None,
            in_line,
            taken,
        });
        wait.stands(in_line, progress.line);
        // Nothing of the transport is left to read, or nothing can be.
        let read_on = wait.input.is_none() && !blocked;
        let gives_up = window_stuck && !read_on && cold.deferred_publish.is_some();
        if gives_up {
            cold.give_up_deferred();
        }
        shorten_for_room(&mut self.peer_deadlines, generation, peer, self.started);
        if gives_up {
            self.visit_again(generation);
        } else if self.end_at_limit(generation, now) {
            self.give_up_before_end(generation);
        }
        let end = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.end_wait.as_mut())
            .and_then(|wait| wait.input.take());
        match end {
            Some(end) => self.take_input_end(generation, end),
            None => Ok(()),
        }
    }

    /// Whether the end of `generation` waits for nothing more at `now`
    /// (`EndWait::limit`). For a publication that waits for its window behind
    /// the answers to others, the bytes that the client took since the limit
    /// was last read are progress: it gets that time again, as long as these
    /// answers are being written. The limit of a write ends a client that
    /// takes nothing. An end for room gives no such time: others wait for it.
    pub(super) fn end_at_limit(&mut self, generation: ConnectionGeneration, now: Instant) -> bool {
        let Some((peer, cold, wait)) = self.peers.get(&generation).and_then(|peer| {
            let cold = peer.cold.as_deref()?;
            Some((peer, cold, cold.end_wait.as_ref()?))
        }) else {
            return true;
        };
        if (wait.limit(self.progress_at.line)).is_some_and(|limit| now < limit) {
            return false;
        }
        let taken = peer.io.output_progress().taken;
        let mut ends = cold.input_end.iter().chain(&wait.input);
        let reads = ends.all(|end| end.code != net::ROOM_NEEDED)
            && wait.since.is_some()
            && cold.deferred_publish.is_some()
            && taken > wait.taken
            && self.window_releases(generation).next().is_some();
        if reads
            && let Some(wait) = self
                .peers
                .get_mut(&generation)
                .and_then(|peer| peer.cold.as_deref_mut())
                .and_then(|cold| cold.end_wait.as_mut())
        {
            wait.since = Some(now);
            wait.taken = taken;
        }
        !reads
    }

    /// Whether a visit of `generation`, whose end waits, does nothing until a
    /// packet of it leaves the line (`packet_left_line`) or its limit is
    /// reached: nothing else of it is left to read, or what is next waits for
    /// the same (`business_waits`).
    pub(super) fn rests_in_line(&self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get(&generation) else {
            return false;
        };
        let Some(cold) = peer.cold.as_deref().filter(|cold| cold.waits_in_line()) else {
            return false;
        };
        if cold.retires() {
            return true;
        }
        match cold.behind.front().or(cold.held_packet.as_ref()) {
            Some(&(first, ..)) => {
                business_header(first)
                    && self.deferred_inputs.packets_of(generation) >= usize::from(peer.window)
            }
            None => !peer.io.has_pending_incoming(),
        }
    }

    /// The end of `generation` reached its limit: it waits for nothing more,
    /// and the requests for new work that the connection holds are given up.
    /// The next visit reads what is left. The first time it asks for that
    /// visit: no deadline and no answer may come any more.
    fn give_up_before_end(&mut self, generation: ConnectionGeneration) {
        let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
        else {
            return;
        };
        cold.give_up_waiting();
        if let Some(wait) = cold.end_wait.as_mut()
            && wait.since.take().is_some()
        {
            self.visit_again(generation);
        }
    }

    /// The connection is visited again without a wait: a visit changed what
    /// it holds, which signals nothing.
    fn visit_again(&mut self, generation: ConnectionGeneration) {
        self.pending_peers.insert(generation);
        self.progress = self.progress.wrapping_add(1);
    }

    /// A packet that came before an end that waits was taken.
    pub(super) fn note_end_progress(&mut self, generation: ConnectionGeneration) {
        if let Some(since) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
            .and_then(|cold| cold.end_wait.as_mut())
            .and_then(|wait| wait.since.as_mut())
        {
            *since = crate::mono::now();
        }
    }

    /// The end of a connection's input, or of its transport, reserved
    /// before the inputs already queued are applied (record 0076): what they
    /// publish is kept for its session (`no_longer_reads`), and for a
    /// CONNECT not yet answered it is the first terminal decision of the
    /// work not yet submitted for it, which lets it go at once
    /// (`abandon_pending_connect`). That final drain still applies what
    /// was admitted before the end; an open submitted already stays for
    /// the reconciliation of its close.
    pub(super) fn end_begins(&mut self, generation: ConnectionGeneration) {
        self.no_longer_reads(generation);
        if self
            .peers
            .get(&generation)
            .is_some_and(|peer| !peer.connected)
        {
            self.abandon_pending_connect(generation);
        }
    }

    /// Begins the retirement of a connection under the facts of the first
    /// decision to close it (`code` when there was none). Every receipt its
    /// transport published is read first, to the lane's end. While a
    /// tracked frame of the connection remains, of any kind, for a connection
    /// that says its end (`Connection::says_end`), and for one that was given a
    /// live message, the transport must finish before the close: its last receipts then follow, and the
    /// close fails only what none of them answered.
    pub(super) fn close(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        if peer.retire_code().is_some() {
            return Ok(());
        }
        let code = self
            .latch_close_facts(generation, code, None)?
            .map_or(code, |facts| facts.code);
        // The latch let its CONNECT go (`abandon_pending_connect`).
        let peer = self.peers.get_mut(&generation).expect("live peer");
        let cold = peer.cold_mut();
        cold.retire();
        peer.io.mark_closing();
        self.pending_peers.insert(generation);
        #[cfg(feature = "model-trace")]
        self.trace_takeover(
            generation,
            "BeginClose",
            serde_json::json!({ "code": code }),
        );
        self.peers[&generation].io.close();
        self.collect_written_to_empty(generation)?;
        let says_end = self.peers[&generation].io.says_end();
        if says_end || self.frames_of(generation) || self.terminal_inputs_of(generation) {
            self.drain_inputs()?;
        }
        if says_end || self.frames_of(generation) || self.terminal_inputs_of(generation) {
            // The transport's last receipts are published before
            // `is_finished` reads true.
            if !self.peers[&generation].io.is_finished() {
                return Ok(());
            }
            // `takeover`: the load above returned true.
            #[cfg(feature = "model-trace")]
            self.trace_seen_finished(generation);
            self.collect_written_to_empty(generation)?;
            self.drain_inputs()?;
            if self.terminal_inputs_of(generation) {
                return Ok(());
            }
        }
        self.finish_close(generation, code)
    }

    /// Ends `generation` with `code` on the reply just given to its output (a
    /// refusal, a DISCONNECT): its close is decided, whole, in this step. The
    /// visit of the connection retires it once the reply is written.
    #[cold]
    pub(super) fn closing_reply(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let observed_at = self.session_now()?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.set_closing(code, observed_at);
        }
        self.settle_closing(generation);
        Ok(())
    }

    /// What the coordinator holds of a connection that a closing reply ends
    /// (`Peer::set_closing`): its CONNECT, if it waits, is abandoned, what is
    /// published from now on is for its session, and it is visited.
    pub(super) fn settle_closing(&mut self, generation: ConnectionGeneration) {
        self.pending_peers.insert(generation);
        self.abandon_pending_connect(generation);
        self.no_longer_reads(generation);
    }

    /// Whether a tracked frame of `generation`, of any kind, waits for its
    /// receipt: a publication, whose outcome is the message's, a PUBREL, an
    /// acknowledgement, a CONNACK. Its receipt may still be in the
    /// transport's hands when the close begins (written, not yet
    /// published): the close waits for the transport to finish rather than
    /// fail a frame the peer may have received.
    ///
    /// Nobody here knows which live messages are still in the output. Their
    /// transport says which were lost, and how far it has got does not tell
    /// that it has: it publishes the reports after. So a connection that was
    /// ever given one waits for the end of its transport.
    pub(super) fn frames_of(&self, generation: ConnectionGeneration) -> bool {
        self.peers.get(&generation).is_some_and(|peer| {
            peer.live_given || !self.waiting_frames(generation, peer.last_frame).is_empty()
        })
    }

    /// The frames of `generation`, whose last recorded is `last`, that wait
    /// for the report of their write, the first recorded first.
    #[cfg_attr(not(any(test, feature = "test-hooks")), allow(unused_variables))]
    #[cfg_attr(not(feature = "test-hooks"), allow(unused_mut))]
    pub(super) fn waiting_frames(
        &self,
        generation: ConnectionGeneration,
        last: FrameLink,
    ) -> Vec<EffectId> {
        let mut waiting = waiting_frames(last, self.owner.outbox().id().into(), |id| {
            self.frames.get(id).map(|frame| frame.before)
        });
        // A report a hook holds back leaves its frame waiting behind those
        // reported since.
        #[cfg(feature = "test-hooks")]
        for (id, connection, ..) in [
            self.held_for_hooks.deferred_outgoing_written,
            self.held_for_hooks.deferred_ack,
        ]
        .into_iter()
        .flatten()
        {
            if connection.generation == generation
                && self.frames.contains_key(&id)
                && !waiting.contains(&id)
            {
                waiting.insert(0, id);
            }
        }
        #[cfg(test)]
        assert_eq!(
            waiting.len(),
            self.frames
                .values()
                .filter(|frame| frame.connection.generation == generation)
                .count(),
            "the frames of {generation:?} that wait are the last recorded"
        );
        waiting
    }

    /// Whether a frame result of `generation` waits in the terminal lane.
    pub(super) fn terminal_inputs_of(&mut self, generation: ConnectionGeneration) -> bool {
        self.terminal_inputs.holds(generation)
    }

    fn finish_close(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        // What the core has put aside of the client is taken before its end.
        if self.end_waits(generation, None) {
            return Ok(());
        }
        // Its CONNECT went from everywhere it waited at the decision to close.
        #[cfg(test)]
        self.assert_abandoned(generation);
        let origin = self.origin();
        if let Some(mut peer) = self.peers.remove(&generation) {
            if let Some(on) = self.listeners.get_mut(peer.listener.index()) {
                on.open = on.open.saturating_sub(1);
                on.arriving -= usize::from(peer.is_arriving());
            }
            self.peer_deadlines.forget(generation, &peer, self.started);
            self.pending_peers.remove(&generation);
            let cold = peer.cold.as_deref().expect("a decided close");
            let facts = cold.closing().expect("a decided close");
            let will_disconnect = facts.will;
            if cold.capacity_wait.is_some() {
                self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
            }
            let opened_by = peer.opened_by(origin);
            self.sessions.bindings_may_move();
            let observed_monotonic_ns = peer
                .io
                .terminal_observed_ns()
                .or_else(crate::events::monotonic_ns);
            self.session_cardinality_dirty = true;
            // A member refused may go now.
            self.lifecycle.clear_latch();
            #[cfg(feature = "test-hooks")]
            if let Some(session) = peer.session
                && self
                    .hooks
                    .directory
                    .as_ref()
                    .is_some_and(|dir| consume_control(&dir.join("capture-next-session-close")))
            {
                let observation = SessionCloseObservation {
                    generation,
                    session,
                    opened_by,
                };
                self.events
                    .emit("session_close_copied", observation.fields())
                    .map_err(event_failure)?;
                self.held_for_hooks.copied_session_close = Some(observation);
            }
            #[cfg(feature = "mutants")]
            let will_disconnect = if will_disconnect == Some(false)
                && peer.will_managed
                && crate::mutant::active(match peer.version {
                    Some(codec::Version::V311) => {
                        crate::mutant::Mutant::LegacyWillKeptAfterDisconnect
                    }
                    _ => crate::mutant::Mutant::WillKeptAfterNormalDisconnect,
                }) {
                None
            } else {
                will_disconnect
            };
            #[cfg(feature = "mutants")]
            let will_disconnect = if will_disconnect.is_none()
                && peer.will_managed
                && peer.version == Some(codec::Version::V311)
                && crate::mutant::active(crate::mutant::Mutant::LegacyWillNotPublishedOnClose)
            {
                Some(false)
            } else {
                will_disconnect
            };
            let intent = CloseIntent {
                expiry: facts.expiry.unwrap_or(peer.connect_expiry),
                observed_at: facts.observed_at,
                explicit: facts.expiry.is_some(),
                will: peer.will_managed.then_some(will_disconnect.unwrap_or({
                    #[cfg(feature = "mutants")]
                    let on_loss = !(peer.will_managed
                        && will_disconnect.is_none()
                        && crate::mutant::active(crate::mutant::Mutant::WillNotPublishedOnLoss));
                    #[cfg(not(feature = "mutants"))]
                    let on_loss = true;
                    on_loss
                })),
            };
            let mut opening = None;
            if let Some(pending) = self.session_requests.of_mut(generation) {
                let kept = *pending.close_intent.get_or_insert(intent);
                if pending.operation.is_some() {
                    opening = Some(kept);
                }
            }
            // The seal: the generation's identity is fixed here, its
            // session the one it was opened on, whatever the owner did to
            // its binding since.
            let mut closing = ClosingGeneration {
                session: peer.session,
                close_intent: opening.or(peer.session.map(|_| intent)),
                undisposed_inputs: 0,
                suppressed_pubrels: BTreeMap::new(),
                opening: opening.is_some(),
                intent_queued: false,
                settled: std::cell::Cell::new(false),
            };
            if let Some(session) = peer.session
                && let Some(input) = Self::closure_input(session, generation, opened_by, intent)
                && !self.left_to_the_next_start(&input, peer.connect_expiry)
            {
                closing.intent_queued = Self::intent_gates_successor(&input, peer.connect_expiry);
                self.queue(input)?;
            }
            self.session_requests.connection_left(generation);
            // Accepted writes may have completed or failed before their local
            // receipt was collected. Closure ends each exact attempt, never
            // granting a volatile retry or abandoning its bounded owner row.
            for id in self.waiting_frames(generation, peer.last_frame) {
                let frame = self
                    .frames
                    .remove(&id)
                    .ok_or_else(|| Failure::plain("frame_missing_on_close"))?;
                self.retained_write_failed(id, &frame, code)?;
                if frame.kind == FrameKind::Publish0 {
                    self.queue(Input::Qos0EmitRefused {
                        effect: id,
                        connection: frame.connection,
                        reason: Qos0DropReason::ConnectionClosed,
                    })?;
                } else {
                    self.queue(Input::FrameResult {
                        effect: id,
                        connection: frame.connection,
                        progress: FrameProgress::Failed,
                    })?;
                }
            }
            let mut not_taken = peer.not_taken();
            // Nothing of the sealed generation stays deferred: its
            // deferred PUBRELs of known exchanges are consumed in the
            // ordinary lane, the rest discarded (`seal_inputs`).
            self.seal_inputs(generation, &mut closing, &mut not_taken);
            self.closing_generations.insert(generation, closing);
            peer.io.close();
            self.retiring.retire(generation, peer.io);
            crate::events::lifecycle::connection_closed(
                &self.events,
                generation,
                code,
                observed_monotonic_ns,
                not_taken,
            )
            .map_err(event_failure)?;
            self.queue(Input::ConnectionClosed {
                connection: generation,
            })?;
        }
        Ok(())
    }

    /// Whether the connection `generation` is gone, closing or retiring:
    /// nothing may answer or advance its CONNECT any more.
    pub(super) fn peer_terminal(&self, generation: ConnectionGeneration) -> bool {
        !self.peers.contains_key(&generation) || self.peer_closing(generation)
    }

    /// The first terminal decision on the connection `generation` (the
    /// writer of its close facts, `latch_close_facts`, or a closing reply
    /// whose facts it latches): every structure where its CONNECT waits
    /// lets it go at once, not when its transport has finished. Its
    /// password check is forgotten (its source's slot given back), the
    /// reload's held set, both Will indexes and the lifecycle queue's
    /// opens and parked members forget it, and its unsubmitted session
    /// requests go; a submitted one (its operation bound) stays for the
    /// reconciliation of its close (record 0071). An answer read later
    /// for any of them finds nothing to advance.
    fn abandon_pending_connect(&mut self, generation: ConnectionGeneration) {
        self.auth.forget(generation);
        if let Some(cold) = self
            .peers
            .get_mut(&generation)
            .and_then(|peer| peer.cold.as_deref_mut())
        {
            cold.authenticating = false;
        }
        self.reload_forget(generation);
        self.will_connects.remove(&generation);
        if self.lifecycle.forget_open_of(generation) {
            self.lifecycle.clear_latch();
        }
        if self.session_requests.remove_unsubmitted_of(generation) {
            self.closes_may_settle();
        }
    }

    /// No closing connection waits in a structure its CONNECT left at its
    /// first terminal decision (`abandon_pending_connect`), checked at the
    /// end of every turn in tests.
    #[cfg(test)]
    pub(super) fn assert_closing_abandoned(&self) {
        for (&generation, peer) in self.peers.iter() {
            if peer.closing().is_some() {
                self.assert_abandoned(generation);
            }
        }
    }

    #[cfg(test)]
    fn assert_abandoned(&self, generation: ConnectionGeneration) {
        debug_assert!(
            !self.auth.is_waiting(generation)
                && !self.will_connects.contains_key(&generation)
                && !self.reload_holds(generation)
                && self
                    .session_requests
                    .of(generation)
                    .is_none_or(|request| request.operation.is_some())
                && !self
                    .lifecycle
                    .all()
                    .any(|w| w.connection == Some(generation) && lane::is_open(&w.input)),
            "the closing connection {generation:?} still waits for its CONNECT"
        );
    }

    /// Whether the connection `generation` is closing or retiring.
    pub(super) fn peer_closing(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .is_some_and(|peer| peer.closing().is_some())
    }

    /// One turn of a retiring connection: its last frame facts, then its
    /// close once its task finished and no terminal input of it waits
    /// (cold).
    #[cold]
    #[inline(never)]
    pub(super) fn step_retiring(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        self.wire_progress(generation)?;
        self.collect_written_to_empty(generation)?;
        self.drain_inputs()?;
        if !self
            .peers
            .get(&generation)
            .is_some_and(|peer| peer.io.is_finished())
        {
            return Ok(());
        }
        // `takeover`: the load above returned true.
        #[cfg(feature = "model-trace")]
        self.trace_seen_finished(generation);
        // JoinHandle completion makes the producer's final sends visible:
        // read to the lane's end, past its slots, before the close fails
        // anything.
        self.collect_written_to_empty(generation)?;
        self.drain_inputs()?;
        if self.terminal_inputs_of(generation) {
            return Ok(());
        }
        self.finish_close(generation, code)?;
        Ok(())
    }
}
