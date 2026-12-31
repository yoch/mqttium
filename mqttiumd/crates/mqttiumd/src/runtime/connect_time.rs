//! The time a CONNECT has: what becomes of one that is not answered at its end.
use super::*;

impl Runtime<'_> {
    /// Whether the CONNECT of `generation` was taken, its answer has not
    /// entered the connection's output (no success CONNACK queued, no
    /// refusal nor close decided) and its budget has ended at `now`.
    fn connect_overdue_at(&self, generation: ConnectionGeneration, now: Instant) -> bool {
        self.peers.get(&generation).is_some_and(|peer| {
            peer.connect_taken()
                && !peer.served()
                && peer.closing().is_none()
                && peer
                    .connect_at(self.started, self.limits.settings.bounds.connect)
                    .is_some_and(|at| now >= at)
        })
    }

    /// `connect_overdue_at` the turn's clock (`clock_now`).
    fn connect_overdue(&self, generation: ConnectionGeneration) -> bool {
        self.connect_overdue_at(generation, self.clock_now())
    }

    /// Debug builds: a turn advances no CONNECT past its budget. Every one
    /// was decided at the turn's start (`expire_overdue_connects`), and the
    /// turn's clock is fixed, so none becomes due later in it.
    #[inline]
    pub(super) fn assert_within_budget(&self, generation: ConnectionGeneration) {
        debug_assert!(
            self.pass_now.is_none() || !self.connect_overdue(generation),
            "the CONNECT of connection {} advanced past its budget",
            generation.get()
        );
    }

    /// The first step of a turn at `now`: every CONNECT the coordinator
    /// took whose answer has not entered its connection's output and whose
    /// budget has ended is decided, in two phases. The first decides each
    /// of them without reading any input or closing anything
    /// (`expire_taken_connect`): when it ends, every one is closing, so
    /// that no step after it, and no drain nested in a close, can answer
    /// or advance one of them. The second settles the flushes and performs
    /// the closes it latched (`after_connect_expiry`). The turn's clock is
    /// fixed and a CONNECT taken during the turn is due later than it:
    /// the set decided here is every one the turn could find past its
    /// budget.
    #[cold]
    #[inline(never)]
    pub(super) fn expire_overdue_connects(&mut self, now: Instant) -> Result<(), Failure> {
        let mut due = Vec::new();
        self.peer_deadlines.take_due_connects(
            now,
            &mut self.peers,
            self.started,
            self.progress_at,
            &mut due,
        );
        let mut after = Vec::new();
        for generation in due {
            if let Some(next) = self.expire_taken_connect(generation, now)? {
                after.push(next);
            }
        }
        // Tests: the index missed none (`PeerDeadlines::take_due_connects`).
        #[cfg(test)]
        self.assert_no_connect_overdue(now);
        self.after_connect_expiry(after)
    }

    /// Tests: no CONNECT is past its budget at `now` once the turn's start
    /// has decided (`expire_overdue_connects`, or a guard that found no
    /// entry due): the index missed none.
    #[cfg(test)]
    pub(super) fn assert_no_connect_overdue(&self, now: Instant) {
        for &generation in self.peers.keys() {
            assert!(
                !self.connect_overdue_at(generation, now),
                "the CONNECT of connection {} is past its budget after the turn's expiry: \
                 its deadline is missing from the index",
                generation.get()
            );
        }
    }

    /// The decision for the CONNECT of `generation` when its budget has
    /// ended at `now` (`connect_overdue_at`), its first phase: nothing is
    /// read, nothing closed. When no takeover began for it and the broker
    /// can still withdraw it for certain (its password check waiting, a
    /// hold for a policy reload, its Will lookup, its open unplanned in
    /// the lifecycle queue), it is withdrawn and answered busy; any other
    /// is closed without CONNACK, its open reconciled (record 0071), after
    /// what an unread decoded prefix decides. Returns what the second
    /// phase owes it.
    pub(super) fn expire_taken_connect(
        &mut self,
        generation: ConnectionGeneration,
        now: Instant,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        if !self.connect_overdue_at(generation, now) {
            return Ok(None);
        }
        // A hold ends either way, and what waits is taken out of where it
        // waits, before the decision (`connect_cutoff::cutoff`).
        let (waited, named, version, max_packet) =
            if let Some(connect) = self.reload_release(generation) {
                (
                    Waited::ReloadHold,
                    Named::of(&connect),
                    connect.version,
                    connect.max_packet_size as usize,
                )
            } else if let Some(connect) = self.auth.expire(generation) {
                // The check is cancelled and its source's slot released.
                if !self.end_authenticating(generation) {
                    return Ok(None);
                }
                (
                    Waited::PasswordCheck,
                    Named::of(&connect),
                    connect.version,
                    connect.max_packet_size as usize,
                )
            } else {
                // Read first: the attempt goes with what it named.
                let named = self.named_by_attempt(generation);
                let waited = self.withdraw_cancellable_attempt(generation);
                let (version, max_packet) = self
                    .peers
                    .get(&generation)
                    .map_or((codec::Version::default(), usize::MAX), |peer| {
                        (peer.version.unwrap_or_default(), peer.max_packet as usize)
                    });
                (waited, named, version, max_packet)
            };
        match cutoff(waited, self.takeover_begun(generation)) {
            Cutoff::Busy(stage) => self.expire_busy(generation, &named, stage, version, max_packet),
            Cutoff::Silent => self.expire_silently(generation),
        }
    }

    /// A withdrawn CONNECT past its budget answered busy (MQTT 5 0x89,
    /// MQTT 3.1.1 return code 3) under the version and maximum packet size
    /// of its CONNECT. Queued, it is scheduled as any closing reply: its
    /// connection is listed for a visit in this turn (`pending_peers`),
    /// which begins its flush and arms its fallback, whether or not
    /// anything else is ready. A refusal over that maximum or that the
    /// output does not take closes the connection in the second phase.
    fn expire_busy(
        &mut self,
        generation: ConnectionGeneration,
        named: &Named,
        stage: &'static str,
        version: codec::Version,
        max_packet: usize,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.version = Some(version);
        }
        let Some(code) = self.connect_refusal_queued(
            generation,
            named,
            stage,
            crate::auth::gate::BUSY,
            max_packet,
        )?
        else {
            return Ok(None);
        };
        self.latch_close_facts(generation, code, None)?;
        Ok(Some(ConnectExpiry {
            generation,
            code,
            after_inputs: false,
        }))
    }

    /// A CONNECT past its budget the broker cannot withdraw (a takeover
    /// begun, or its open planned, with the owner or the writer, or its
    /// answer still inside the broker), its first phase: its Will lookup
    /// and an open of it still local to the coordinator go (a late barrier
    /// answer, the barrier pump and the next plan find nothing of it;
    /// an operation bound to its session request stays, reconciled at the
    /// close), and its close is latched: what an unread decoded prefix
    /// decides (a protocol error, or the client's DISCONNECT with its own
    /// expiry and Will decision), else `connect_deadline`, an end of the
    /// peer's input read before it keeping its own facts. No reply is
    /// written for the prefix: nothing precedes a CONNACK.
    fn expire_silently(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<ConnectExpiry>, Failure> {
        // The latch lets its CONNECT go everywhere it waits
        // (`abandon_pending_connect`).
        let after_inputs = match self.decoded_prefix_decision(generation) {
            Some((_, decision)) => {
                self.latch_prefix_decision(generation, decision)?;
                true
            }
            None => {
                self.latch_close_facts(generation, "connect_deadline", None)?;
                false
            }
        };
        Ok(Some(ConnectExpiry {
            generation,
            code: "connect_deadline",
            after_inputs,
        }))
    }

    /// The second phase of the expiry of CONNECTs past their budget, once
    /// every one is closing: the closes latched in the first. A close may
    /// drain the inputs: none of them can answer or advance a CONNECT
    /// decided in the first phase.
    pub(super) fn after_connect_expiry(
        &mut self,
        after: Vec<ConnectExpiry>,
    ) -> Result<(), Failure> {
        for ConnectExpiry {
            generation,
            code,
            after_inputs,
        } in after
        {
            // As `close_decided` closes after a prefix's decision: the
            // inputs before it are applied first.
            if after_inputs {
                self.drain_inputs()?;
            }
            self.close(generation, code)?;
        }
        Ok(())
    }

    /// At its CONNECT deadline, the attempt of `generation` withdrawn if
    /// the broker can still cancel it for certain, and where it waited: for
    /// the Will lookup of its Client Identifier (`WillLookup`), its waiter
    /// removed so that a late answer is ignored; or its open in the
    /// lifecycle queue, local to the coordinator (`OpenQueued`), removed
    /// from it. In both, no closure of an incumbent began for it and
    /// neither the owner nor the writer holds anything of it. Otherwise (a
    /// takeover begun, an open the queue planned, the owner took or the
    /// writer was offered) nothing changes: `Nowhere`, and the connection
    /// is closed silently, its open reconciled (record 0071).
    #[cold]
    #[inline(never)]
    fn withdraw_cancellable_attempt(&mut self, generation: ConnectionGeneration) -> Waited {
        if !self.attempt_withdrawable(generation) {
            return Waited::Nowhere;
        }
        let waited = if self.will_connects.remove(&generation).is_some() {
            Waited::WillLookup
        } else if self.lifecycle.forget_open_of(generation) {
            Waited::OpenQueued
        } else {
            return Waited::Nowhere;
        };
        self.withdraw_attempt(generation);
        waited
    }

    /// Whether nothing of the attempt of `generation` is with the owner or
    /// the writer and no takeover began for it: its one session request
    /// unsubmitted, no lifecycle operation of it recorded.
    fn attempt_withdrawable(&self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get(&generation) else {
            return false;
        };
        if peer.connected
            || !peer.pending
            || peer.closing().is_some()
            || self.takeover_begun(generation)
        {
            return false;
        }
        let unsubmitted = self
            .session_requests
            .of(generation)
            .is_some_and(|request| request.operation.is_none());
        unsubmitted && self.owner.lifecycle_op_for_connection(generation).is_none()
    }

    /// Withdraws the attempt of `generation`, out of its stage already.
    fn withdraw_attempt(&mut self, generation: ConnectionGeneration) {
        // Its session request goes with it, before its refusal is queued:
        // a later CONNECT of its Client Identifier, and the choice of an
        // assigned one, no longer wait for this connection's retirement.
        self.session_requests.remove_of(generation);
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.pending = false;
        }
        self.closes_may_settle();
    }
}
