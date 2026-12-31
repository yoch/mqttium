//! The session of a connection taken over by a later CONNECT of the same client.
use super::*;

impl Runtime<'_> {
    /// The generation a CONNECT of `successor` for `client_id` waits for,
    /// if any: the connection of an earlier CONNECT of the same Client
    /// Identifier (earlier by arrival, `SessionRequests`, whatever the
    /// order of the sockets) whose open is outstanding; the incumbent of the session the identifier
    /// names while its peer is in the table, unbound by the owner or not
    /// (the barrier pump closes it, `live_incumbent`); or that incumbent
    /// sealed while its close condition does not hold or its close intent
    /// is not yet in the lifecycle order (`intent_queued`). The Will barrier is
    /// sent, its answer consumed, its open stepped and its next deadline
    /// computed (`will_barrier_due`) only while it is none.
    pub(super) fn takeover_blocked_by(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        if let Some(earlier) = self.session_requests.earliest_of(client_id)
            && earlier.connection != successor
        {
            return Some(earlier.connection);
        }
        let old = self.incumbent_of(client_id, successor)?;
        if self.peers.contains_key(&old)
            || self
                .closing_generations
                .get(&old)
                .is_some_and(|closing| closing.intent_queued || !closing.is_settled(&self.owner))
        {
            return Some(old);
        }
        None
    }

    /// The incumbent of the session `client_id` names, other than
    /// `successor`.
    #[inline]
    pub(super) fn incumbent_of(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        let session = self.sessions.get(client_id)?.id;
        self.incumbents
            .get(&session)
            .copied()
            .filter(|old| *old != successor)
    }

    /// Whether `client_id`'s session belongs to another principal than the
    /// one the CONNECT of `generation` established: the owner of the
    /// session the coordinator holds, or the principal of the connection
    /// that holds it now. Only the owner may take a session over; the
    /// store's comparison at Open stays the authority.
    pub(super) fn foreign_session(
        &self,
        generation: ConnectionGeneration,
        client_id: &[u8],
    ) -> bool {
        let Some(principal) = self
            .peers
            .get(&generation)
            .map(|peer| peer.auth.principal())
        else {
            return false;
        };
        let owner_differs = self
            .sessions
            .get(client_id)
            .and_then(|cached| self.owner.session_owner(cached.id))
            .is_some_and(|owner| owner.map(SharedBytes::as_slice) != principal);
        owner_differs
            || self
                .live_incumbent(client_id, generation)
                .and_then(|old| self.peers.get(&old))
                .is_some_and(|incumbent| incumbent.auth.principal() != principal)
    }

    /// A CONNECT found, after it was admitted, that the session it would
    /// take over belongs to another principal: it is refused, its incumbent
    /// untouched.
    pub(super) fn refuse_foreign_takeover(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        self.will_connects.remove(&generation);
        let max_packet = self
            .peers
            .get(&generation)
            .map_or(usize::MAX, |peer| peer.max_packet as usize);
        let named = self.named_by_attempt(generation);
        self.connect_refusal(
            generation,
            &named,
            "session_owner",
            crate::auth::gate::REFUSAL,
            max_packet,
        )
    }

    /// Who the CONNECT of `generation` named, once it was admitted: its session
    /// request and the principal of the connection keep it.
    pub(super) fn named_by_attempt(&self, generation: ConnectionGeneration) -> Named {
        let request = self.session_requests.of(generation);
        let principal = (self.peers.get(&generation)).and_then(|peer| peer.auth.principal());
        Named {
            client: request.map(|request| request.client_id.clone()),
            user: principal
                .and_then(|user| std::str::from_utf8(user).ok())
                .map(Arc::from),
        }
    }

    /// The incumbent of `client_id`'s session whose peer is still in the
    /// table: a CONNECT taking the session over closes it.
    pub(super) fn live_incumbent(
        &self,
        client_id: &[u8],
        successor: ConnectionGeneration,
    ) -> Option<ConnectionGeneration> {
        self.incumbent_of(client_id, successor)
            .filter(|old| self.peers.contains_key(old))
    }

    /// The closure of an incumbent begins for the CONNECT of `successor`:
    /// its connection records it for the whole attempt.
    pub(super) fn takeover_begun_for(&mut self, successor: ConnectionGeneration) {
        if let Some(peer) = self.peers.get_mut(&successor) {
            peer.cold_mut().takeover_begun = true;
            // Its CONNECT deadline moves later (`Peer::connect_at`): the
            // entry armed before fires early, finds it not due, and is
            // armed again at the new instant.
            self.peer_deadlines.touch(successor);
        }
    }

    /// Whether a takeover began for the CONNECT of `generation`.
    pub(super) fn takeover_begun(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_deref())
            .is_some_and(|cold| cold.takeover_begun)
    }

    /// Idempotent takeover close: if `old` is already flushing a terminal
    /// closing frame (`closing().is_some()`), leave that flush intact so a
    /// second overlapping takeover does not try to enqueue onto the sealed
    /// outgoing lane and abort the incumbent's queued `DISCONNECT 0x8e`.
    pub(super) fn ensure_takeover_closing(
        &mut self,
        old: ConnectionGeneration,
    ) -> Result<(), Failure> {
        if self
            .peers
            .get(&old)
            .is_some_and(|peer| peer.closing().is_some())
        {
            return Ok(());
        }
        // What the client sent on it may wait for its transport to read it: the
        // take-over is then decided by a visit of that connection
        // (`peer_deadline_check`), whatever becomes of this CONNECT.
        let until = self.clock_now() + READ_DEFER_STEP;
        if let Some(peer) = self.peers.get_mut(&old) {
            if (peer.cold.as_deref()).is_some_and(|cold| cold.takeover_look.is_some()) {
                return Ok(());
            }
            if peer.io.may_hold_input() {
                peer.cold_mut().takeover_look = Some(until);
                self.peer_deadlines.touch(old);
                self.peer_deadlines
                    .arm(old, peer, self.started, self.progress_at);
                self.no_longer_reads(old);
                return Ok(());
            }
        }
        self.take_over(old)
    }

    /// Takes over the session of `old`, whose transport has read what its client
    /// sent, or had the time to.
    pub(super) fn take_over(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        // What the old connection sent before the CONNECT precedes it;
        // a DISCONNECT among it ends the connection itself.
        let present = self.peers.contains_key(&old);
        self.apply_framed_before_takeover(old)?;
        if present
            && self
                .peers
                .get(&old)
                .is_none_or(|peer| peer.closing().is_some())
        {
            return Ok(());
        }
        #[cfg(feature = "model-trace")]
        self.trace_takeover(old, "NewConnect", serde_json::json!({}));
        self.start_takeover(old)
    }

    /// Applies, in their order, the packets of `old` its task had already
    /// framed when a CONNECT of the same client takes its session over:
    /// they precede that CONNECT. A PUBACK retires its delivery; a
    /// DISCONNECT 0x00 cancels the Will (MQTT-3.14.4-3) and closes the
    /// connection itself. At most its input slots are read, so later
    /// arrivals cannot postpone the takeover, and a delivery they would
    /// have acknowledged is sent again with DUP. The applied packets are a
    /// prefix: it ends at the first one that would wait (a business packet
    /// held for capacity, a publication behind its window, a SUBSCRIBE
    /// being served, a packet other than DISCONNECT without two ordinary
    /// input places), at a transport event, or once the connection closes.
    /// The packet that would wait is held, and those behind it stay in the
    /// lane: the take-over judges them (`Runtime::take_up_decoded_prefix`).
    /// A refused header within the prefix is answered as on the ordinary
    /// path, and the connection closes with its cause.
    #[cold]
    #[inline(never)]
    fn apply_framed_before_takeover(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        fn waits(peer: &Peer) -> bool {
            !peer.served()
                || peer.cold.as_deref().is_some_and(|c| {
                    c.closing().is_some()
                        || c.requests.is_some()
                        || c.held_packet.is_some()
                        || c.deferred_publish.is_some()
                        || !c.behind.is_empty()
                })
        }
        let mut one = VecDeque::with_capacity(1);
        for _ in 0..net::INPUT_SLOTS {
            let Some(peer) = self.peers.get(&old).filter(|peer| !waits(peer)) else {
                break;
            };
            let _ = peer.io.drain_incoming(&mut one, 1);
            match one.pop_front() {
                Some(net::Incoming::Packet {
                    first,
                    body,
                    observed,
                }) => {
                    // A DISCONNECT queues no ordinary input: the end it records
                    // takes the closing lane, as the takeover's own close would.
                    if (first >> 4 != 14 && self.ordinary_room() < 2)
                        || (business_header(first) && self.business_waits(old))
                    {
                        if let Some(peer) = self.peers.get_mut(&old) {
                            peer.cold_mut().held_packet = Some((first, body, observed));
                        }
                        break;
                    }
                    self.progress = self.progress.wrapping_add(1);
                    self.arrived_packet(old, first, body, observed)?;
                }
                // A refused header ends the connection as on the ordinary
                // path, with its own cause and reason code.
                Some(net::Incoming::Refused { code }) => {
                    self.progress = self.progress.wrapping_add(1);
                    return self.header_refused(old, code);
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// The owner's close of a connection whose session is taken over
    /// (`CloseReason::SessionTakenOver`): as `Runtime::start_takeover`
    /// closes it, unless its close is decided already.
    pub(super) fn takeover_close(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        if self
            .peers
            .get(&generation)
            .is_none_or(|peer| peer.closing().is_some())
        {
            return Ok(());
        }
        self.start_takeover(generation)
    }

    pub(super) fn start_takeover(&mut self, old: ConnectionGeneration) -> Result<(), Failure> {
        #[cfg(feature = "mutants")]
        if crate::mutant::taken_over_left_open(old.get()) {
            return Ok(());
        }
        // What the old transport decoded before comes first: its client's
        // DISCONNECT, or a protocol error, decides its close, and the
        // take-over writes no notice then.
        match self.take_up_decoded_prefix(old)? {
            PrefixOutcome::Nothing => {}
            PrefixOutcome::Read => return Ok(()),
            PrefixOutcome::Latched(decision) => {
                self.drain_inputs()?;
                return self.close(old, decision.code());
            }
        }
        // The old transport closes before the new Will/Open can be accepted.
        if let Some(peer) = self.peers.get_mut(&old) {
            let legacy_close = peer.version == Some(codec::Version::V311);
            #[cfg(feature = "mutants")]
            if legacy_close && crate::mutant::active(crate::mutant::Mutant::LegacyTakeoverKeptOpen)
            {
                return Ok(());
            }
            if legacy_close {
                return self.close(old, "session_taken_over");
            }
            if peer.tell_disconnect(0x8e) {
                #[cfg(feature = "mutants")]
                if crate::mutant::takeover_kept_open(old.get()) {
                    self.pending_peers.insert(old);
                    return Ok(());
                }
                self.closing_reply(old, "session_taken_over")?;
                #[cfg(feature = "test-hooks")]
                if self.hooks.directory.is_some() {
                    self.events
                        .emit(
                            "takeover_disconnect_queued",
                            json!({"connection": old.get().to_string()}),
                        )
                        .map_err(event_failure)?;
                }
            } else {
                self.close(old, "session_taken_over")?;
            }
        }
        Ok(())
    }
}
