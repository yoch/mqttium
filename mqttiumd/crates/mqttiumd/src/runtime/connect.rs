//! A CONNECT: what is asked of it in turn, the wait for its password check, its
//! refusals, until its session is asked for.
use super::*;

pub(super) struct PendingSession {
    pub(super) client_id: mqttiumd_contract::packet::SharedBytes,
    pub(super) connection: ConnectionGeneration,
    pub(super) operation: Option<OperationId>,
    pub(super) close_intent: Option<CloseIntent>,
    /// The time at which the Will that its open takes back would be published.
    pub(super) takes_back_before: Option<u64>,
}

/// What `Runtime::admit_connect` decided for a CONNECT.
pub enum ConnectAdmission {
    /// Served now by `Runtime::connect`.
    Ready,
    /// Waits for the verdict on its credentials.
    Pending,
    /// Refused by its ClientID's own rules, before any credential.
    Answered,
}

/// An assigned ClientID: `prefix`, then 128 random bits written as
/// Mosquitto writes them (8-4-4-4-12 uppercase hexadecimal digits).
pub(super) fn assigned_client_id(prefix: &str) -> Result<String, Failure> {
    use std::fmt::Write as _;
    let mut bits = [0u8; 16];
    #[cfg(test)]
    let drawn =
        ASSIGNED_ID_BITS.with(|seam| seam.borrow_mut().as_mut().map(|draw| draw(&mut bits)));
    #[cfg(not(test))]
    let drawn: Option<()> = None;
    if drawn.is_none() {
        getrandom::fill(&mut bits).map_err(|_| Failure::plain("random_unavailable"))?;
    }
    let mut id = String::with_capacity(prefix.len() + 36);
    id.push_str(prefix);
    for (index, byte) in bits.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        let _ = write!(id, "{byte:02X}");
    }
    Ok(id)
}

/// A draw of the bits of an assigned ClientID (tests of collisions).
#[cfg(test)]
pub(crate) type AssignedIdDraw = Box<dyn FnMut(&mut [u8; 16])>;

#[cfg(test)]
thread_local! {
    /// Draws the bits of the next assigned ClientIDs in place of the
    /// system's random source (tests of collisions).
    pub(crate) static ASSIGNED_ID_BITS: std::cell::RefCell<Option<AssignedIdDraw>> =
        const { std::cell::RefCell::new(None) };
}

impl Runtime<'_> {
    /// Whether a CONNECT can be served now, before `connect`: `Pending`
    /// when its password must be checked off the coordinator (the verdict
    /// comes back through `drain_auth_results`). A second CONNECT is served
    /// at once: `connect` refuses it. The ClientID's own rules are judged
    /// here, once for every first CONNECT and before its password check is
    /// queued: a CONNECT they refuse is answered (`Answered`) and causes no
    /// check.
    pub(super) fn admit_connect(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<ConnectAdmission, Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(ConnectAdmission::Ready);
        };
        // A second CONNECT, for `connect` to refuse. One that comes during the
        // check is not read before its end (`Peer::input_held`).
        if peer.version.is_some() || self.auth.is_waiting(generation) {
            return Ok(ConnectAdmission::Ready);
        }
        let decision = self
            .auth
            .decide(peer.listener.index(), &connect.credentials);
        // The mutant queues the password check first: the ClientID's own
        // rules are judged in `connect`, once the check is decided.
        #[cfg(feature = "mutants")]
        if matches!(decision, crate::auth::gate::Decision::Check)
            && crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCheckQueued)
        {
            return Ok(ConnectAdmission::Pending);
        }
        if !self.connect_client_id_rules(generation, connect)? {
            return Ok(ConnectAdmission::Answered);
        }
        Ok(match decision {
            crate::auth::gate::Decision::Check => ConnectAdmission::Pending,
            _ => ConnectAdmission::Ready,
        })
    }

    /// Queues the password check of `connect`, or has it wait for a place in
    /// the pool behind those that wait already, holding the packets behind
    /// it; it is answered busy at once when as many wait as may.
    pub(super) fn wait_for_credentials(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.take_connect(generation);
        if self.auth.promote_first() {
            self.promote_checks()?;
            if self.peer_terminal(generation) {
                return Ok(());
            }
        }
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(());
        };
        let (listener, source) = (peer.listener.index(), peer.source.map(|from| from.ip()));
        let deadline = peer.connect_since(self.started) + self.limits.settings.bounds.connect;
        match self
            .auth
            .submit(generation, listener, connect, source, deadline, &self.wake)
        {
            Ok(()) => {
                if let Some(peer) = self.peers.get_mut(&generation) {
                    peer.cold_mut().authenticating = true;
                }
                Ok(())
            }
            Err(busy) => self.connect_busy(generation, &busy),
        }
    }

    /// `promote_checks` when it is owed: a place in the pool was given back,
    /// or the listeners' settings changed, while CONNECTs wait for one.
    #[inline]
    pub(super) fn promote_checks_owed(&mut self) -> Result<(), Failure> {
        if self.auth.promote_needed() {
            self.promote_checks()?;
        }
        Ok(())
    }

    /// Gives the free places of the pool to the CONNECTs that wait for one
    /// (`AuthState::promote`), and answers those whose turn came and that
    /// need no check any more, or can have none. A stop never comes here:
    /// it answers nothing.
    #[cold]
    pub(super) fn promote_checks(&mut self) -> Result<(), Failure> {
        while let Some(promoted) = self.auth.promote(&self.wake) {
            self.progress = self.progress.wrapping_add(1);
            match promoted {
                crate::auth::gate::Promoted::Decided(generation, connect, decision) => {
                    self.connect_decided(generation, *connect, decision)?;
                }
                crate::auth::gate::Promoted::Busy(generation, busy) => {
                    if self.end_authenticating(generation) {
                        self.connect_busy(generation, &busy)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Answers a CONNECT whose password check cannot start in time: MQTT 5
    /// Server busy, MQTT 3.1.1 return code 3; then the connection closes.
    pub(super) fn connect_busy(
        &mut self,
        generation: ConnectionGeneration,
        busy: &crate::auth::gate::Busy,
    ) -> Result<(), Failure> {
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.version = Some(busy.connect.version);
        }
        self.connect_refusal(
            generation,
            &Named::of(&busy.connect),
            busy.stage,
            crate::auth::gate::BUSY,
            busy.connect.max_packet_size as usize,
        )
    }

    /// Serves a CONNECT that waited for its password check under the
    /// `decision` that ended the wait.
    fn connect_decided(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
        decision: crate::auth::gate::Decision,
    ) -> Result<(), Failure> {
        if self.end_authenticating(generation) {
            self.auth.decided(generation, decision);
            self.connect(generation, connect)?;
            self.auth.take_decided(generation);
        }
        Ok(())
    }

    /// Reads the verdicts of the credential workers; every turn
    /// (`turn_from`) drains it. A verdict serves its CONNECT under the
    /// decision it gives; one judged under a table a reload has replaced is
    /// checked once more, and one not checked for want of time is answered
    /// busy. The places they leave in the pool go to the CONNECTs that wait
    /// for one.
    pub(super) fn drain_auth_results(&mut self) -> Result<(), Failure> {
        let settled = self
            .auth
            .settle()
            .map_err(|_| Failure::plain("auth_workers_gone"))?;
        for verdict in settled {
            self.progress = self.progress.wrapping_add(1);
            match verdict {
                crate::auth::gate::Settled::Retry(generation) => {
                    match self.auth.retry(generation, &self.wake) {
                        crate::auth::gate::Retried::Queued => {}
                        crate::auth::gate::Retried::Busy(busy) => {
                            if self.end_authenticating(generation) {
                                self.connect_busy(generation, &busy)?;
                            }
                        }
                        // The reload removed the listener's file: decided
                        // as any CONNECT under the new settings.
                        crate::auth::gate::Retried::Decided(connect, decision) => {
                            self.connect_decided(generation, *connect, decision)?;
                        }
                    }
                }
                crate::auth::gate::Settled::Decided(generation, connect, decision) => {
                    self.connect_decided(generation, *connect, decision)?;
                }
                crate::auth::gate::Settled::Busy(generation, busy) => {
                    if self.end_authenticating(generation) {
                        self.connect_busy(generation, &busy)?;
                    }
                }
            }
        }
        self.promote_checks_owed()
    }

    /// The connection no longer waits for a password check: the packets
    /// held behind its CONNECT are read on its next visit. False when it
    /// has gone or is closing.
    pub(super) fn end_authenticating(&mut self, generation: ConnectionGeneration) -> bool {
        let Some(peer) = self.peers.get_mut(&generation) else {
            return false;
        };
        if let Some(cold) = peer.cold.as_deref_mut() {
            cold.authenticating = false;
        }
        if peer.closing().is_some() {
            return false;
        }
        self.pending_peers.insert(generation);
        true
    }

    /// Judges an empty ClientID by the rules that read only the CONNECT
    /// and its listener's settings, before the credentials and before a
    /// password check is queued (`admit_connect`): MQTT 3.1.1 MQTT-3.1.3-8
    /// answers return code 2 to a zero-byte ClientId with CleanSession 0
    /// whoever sends it, as Mosquitto judges the ClientID first, and a
    /// check that cannot be queued never answers in its place. Nothing
    /// stored and no other client is read here: the identifier assigned,
    /// and whether a session exists, are decided after the credentials
    /// (`connect_identify`).
    fn connect_client_id_rules(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        if !connect.client_id.is_empty() {
            return Ok(true);
        }
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCredentials) {
            return Ok(true);
        }
        self.empty_client_id_allowed(generation, connect)
    }

    /// Whether the listener of `generation` serves this empty ClientID
    /// (`codec::check_client_id`); otherwise refuses it. The listener's
    /// setting decides; the pinned-certificate mode binds ClientIDs to
    /// certificates and assigns none.
    fn empty_client_id_allowed(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let allowed = self
            .peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .is_some_and(|listener| {
                !listener.mode.is_pinned()
                    && listener.scope.allow_zero_length_clientid != Some(false)
            });
        if let Err(error) = codec::check_client_id(
            connect.version,
            connect.clean_start,
            allowed,
            connect.max_packet_size,
        ) {
            // Judged before `connect` (`admit_connect`): the CONNECT is
            // taken here, and answered in its own version.
            self.take_connect(generation);
            if let Some(peer) = self.peers.get_mut(&generation) {
                peer.version = Some(connect.version);
            }
            self.connect_refused(generation, error)?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Settles the Client Identifier of a CONNECT: an empty one is
    /// assigned an identifier held by no session nor pending CONNECT.
    fn connect_identify(
        &mut self,
        generation: ConnectionGeneration,
        connect: &mut codec::Connect,
    ) -> Result<bool, Failure> {
        if !connect.client_id.is_empty() {
            return Ok(true);
        }
        // The mutant judges the ClientID's own rules here, once the
        // credentials admitted the client.
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCredentials)
            && !self.empty_client_id_allowed(generation, connect)?
        {
            return Ok(false);
        }
        let prefix = self
            .peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .and_then(|listener| listener.scope.auto_id_prefix.clone())
            .unwrap_or_else(|| crate::security::DEFAULT_AUTO_ID_PREFIX.to_owned());
        // 128 random bits; an identifier held by a live or detached
        // session, or by a pending session request, is drawn again, at most
        // four times: an assigned identifier never takes over a session.
        for _ in 0..5 {
            let id = assigned_client_id(&prefix)?;
            #[cfg(feature = "mutants")]
            let id = crate::mutant::assigned_client_id(connect.version, &prefix, id);
            let taken = self.owner.holds_client(id.as_bytes())
                || self.session_requests.earliest_of(id.as_bytes()).is_some()
                || self
                    .will_connects
                    .values()
                    .any(|pending| pending.connect.client_id.as_slice() == id.as_bytes())
                || self.reload_holds_client(id.as_bytes());
            #[cfg(feature = "mutants")]
            let taken = taken && !crate::mutant::held_client_id_assigned();
            if taken {
                continue;
            }
            connect.client_id = mqttiumd_contract::packet::SharedBytes::copy_from(
                id.as_bytes(),
                crate::writer::MAX_CLIENT,
            )
            .map_err(|_| Failure::plain("assigned_client_id_bound"))?;
            if connect.version == codec::Version::V5
                && let Some(peer) = self.peers.get_mut(&generation)
            {
                let announced = Some(connect.client_id.clone());
                #[cfg(feature = "mutants")]
                let announced = announced.and_then(crate::mutant::announced_client_id);
                peer.cold_mut().assigned_client_id = announced;
            }
            #[cfg(feature = "mutants")]
            if connect.version == codec::Version::V311 {
                crate::mutant::note_legacy_assigned(&connect.client_id);
            }
            return Ok(true);
        }
        self.connect_refused(
            generation,
            codec::client_id_unassigned(connect.max_packet_size),
        )?;
        Ok(false)
    }

    /// Refuses a CONNECT the codec read whole: the CONNACK refusal of
    /// `error` when it fits the client's Maximum Packet Size, then the
    /// close, as a refusal the codec decides.
    fn connect_refused(
        &mut self,
        generation: ConnectionGeneration,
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
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            if let Some(bytes) = codec::refusal_for(version, error, true)
                && error
                    .peer_maximum()
                    .is_some_and(|cap| bytes.len() <= cap as usize)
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
                #[cfg(feature = "mutants")]
                if crate::mutant::checked_refusal_kept_open(version, error.code()) {
                    self.pending_peers.insert(generation);
                    return Ok(());
                }
                return self.closing_reply(generation, "packet_refused");
            }
        }
        self.close(generation, "packet_refused")
    }

    /// Decides the CONNECT's credentials and sets the connection's
    /// principal: before anything about the Client Identifier that reads
    /// stored state or another client (its assignment, whether its session
    /// exists or whose it is) is computed or told; only the ClientID's own
    /// rules precede it (`connect_client_id_rules`).
    fn connect_credentials(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let listener = self
            .peers
            .get(&generation)
            .map_or(0, |peer| peer.listener.index());
        let decision = match self.auth.take_decided(generation) {
            Some(decision) => decision,
            None => self.auth.decide(listener, &connect.credentials),
        };
        match decision {
            crate::auth::gate::Decision::Admit(principal) => {
                if let Some(peer) = self.peers.get_mut(&generation) {
                    peer.auth = principal;
                }
            }
            // Outside the profile, as before credentials were offered: MQTT 5
            // 0x83, MQTT 3.1.1 return code 4.
            crate::auth::gate::Decision::OutsideProfile => {
                let reason = if connect.version == Version::V5 {
                    0x83
                } else {
                    0x86
                };
                self.connect_refusal(
                    generation,
                    &Named::of(connect),
                    "credentials",
                    reason,
                    connect.max_packet_size as usize,
                )?;
                return Ok(false);
            }
            // A password not checked here (no verdict) is refused too.
            crate::auth::gate::Decision::Refuse | crate::auth::gate::Decision::Check => {
                self.connect_refusal(
                    generation,
                    &Named::of(connect),
                    "credentials",
                    crate::auth::gate::REFUSAL,
                    connect.max_packet_size as usize,
                )?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Decides whether the connection's principal may connect with this
    /// CONNECT: the pinned-certificate policy's ClientID and Will checks.
    pub(super) fn connect_authorize(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        if let Some(security) = &self.security {
            let principal = self
                .peers
                .get(&generation)
                .and_then(|peer| peer.io.principal());
            if principal.is_none_or(|principal| {
                !security
                    .policy
                    .allows_client(principal, connect.client_id.as_slice())
            }) {
                self.authorization_refusal(
                    generation,
                    "client_id",
                    Some(connect.max_packet_size as usize),
                )?;
                return Ok(false);
            }
            if let Some(will) = &connect.will
                && principal.is_none_or(|principal| {
                    !security
                        .policy
                        .allows_publish(principal, will.topic.as_slice())
                })
            {
                self.authorization_refusal(
                    generation,
                    "will",
                    Some(connect.max_packet_size as usize),
                )?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Applies the broker's settings to a CONNECT (limits it lowers or
    /// clamps): the outgoing window is an MQTT 5 client's own Receive
    /// Maximum, an MQTT 3.1.1 client's `max_inflight_messages` (as
    /// Mosquitto), at most the broker's maximum.
    #[allow(clippy::unnecessary_wraps)]
    pub(super) fn connect_settings(
        &mut self,
        generation: ConnectionGeneration,
        connect: &mut codec::Connect,
    ) -> Result<bool, Failure> {
        let settings = self.limits.settings;
        let v5 = connect.version == codec::Version::V5;
        connect.receive_maximum = settings.outgoing_window(v5.then_some(connect.receive_maximum));
        let server_keep_alive = match settings.keep_alive(v5, connect.keep_alive) {
            crate::settings::KeepAlive::Asked(_) => None,
            crate::settings::KeepAlive::Server(keep_alive) => {
                #[cfg(feature = "mutants")]
                let asked_keep_alive = connect.keep_alive;
                connect.keep_alive = keep_alive;
                #[cfg(feature = "mutants")]
                if crate::mutant::active(crate::mutant::Mutant::ServerKeepAliveNotEnforced) {
                    connect.keep_alive = asked_keep_alive;
                }
                Some(keep_alive)
            }
            crate::settings::KeepAlive::Refused => {
                self.connect_refused(
                    generation,
                    codec::keep_alive_rejected(connect.max_packet_size),
                )?;
                return Ok(false);
            }
        };
        #[cfg(feature = "mutants")]
        let server_keep_alive = server_keep_alive
            .filter(|_| !crate::mutant::active(crate::mutant::Mutant::ServerKeepAliveUnannounced));
        let asked = connect.expiry;
        connect.expiry = settings.session_expiry(asked);
        let values = ConnackValues {
            session_expiry: (v5 && connect.expiry != asked).then_some(connect.expiry.to_wire()),
            server_keep_alive,
        };
        if values != ConnackValues::default()
            && let Some(peer) = self.peers.get_mut(&generation)
        {
            peer.cold_mut().connack_values = Some(values);
        }
        Ok(true)
    }

    /// Checks that the success CONNACK fits the client's Maximum Packet
    /// Size. Today's CONNACK always fits.
    #[allow(clippy::unnecessary_wraps)]
    pub(super) fn connack_size(
        &mut self,
        generation: ConnectionGeneration,
        connect: &codec::Connect,
    ) -> Result<bool, Failure> {
        let Some(cold) = self
            .peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_ref())
        else {
            return Ok(true);
        };
        let assigned = cold.assigned_client_id.clone();
        let values = cold.connack_values.unwrap_or_default();
        if assigned.is_none() && values == ConnackValues::default() {
            return Ok(true);
        }
        // The largest success CONNACK this CONNECT can receive: Session
        // Present takes no byte of its own.
        let size = codec::connack_wire_size(
            connect.version,
            &codec::ConnackInfo {
                session_present: false,
                assigned_client_id: assigned.as_ref().map(SharedBytes::as_slice),
                session_expiry: values.session_expiry,
                server_keep_alive: values.server_keep_alive,
            },
        )
        .map_err(|_| Failure::plain("connack_encoding"))?;
        if size <= connect.max_packet_size as usize {
            return Ok(true);
        }
        self.connect_refused(
            generation,
            codec::connack_too_large(connect.max_packet_size),
        )?;
        Ok(false)
    }

    /// The coordinator takes the CONNECT of `generation`: from now on its
    /// CONNECT deadline runs from this instant (`Peer::connect_since`). A
    /// CONNECT served after its password check keeps its first take.
    fn take_connect(&mut self, generation: ConnectionGeneration) {
        let now_ns = self.elapsed_ns(crate::mono::now());
        if let Some(peer) = self.peers.get_mut(&generation)
            && !peer.connect_taken()
        {
            peer.connect_taken_ns = now_ns.max(peer.created_ns);
            // The peer's part is met: a deferral of it ends here.
            peer.read_deferred = ReadDeferral::NONE;
            // The deadline moved later without a visit when the password
            // check is queued: the next wait settles it again.
            self.peer_deadlines.touch(generation);
        }
    }

    pub(super) fn connect(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.take_connect(generation);
        if let Some(peer) = self.peers.get_mut(&generation) {
            if peer.version.is_some() {
                return self.close(generation, "second_connect");
            }
            peer.version = Some(connect.version);
        }
        // The hooks run in this order; each returns false once it has
        // refused or closed the connection. The ClientID's own rules were
        // judged once before, at the CONNECT's admission (`admit_connect`).
        let mut connect = connect;
        #[cfg(feature = "mutants")]
        if crate::mutant::active(crate::mutant::Mutant::ClientIdJudgedAfterCheckQueued)
            && !self.connect_client_id_rules(generation, &connect)?
        {
            return Ok(());
        }
        if !self.connect_credentials(generation, &connect)?
            || !self.connect_identify(generation, &mut connect)?
            || !self.connect_authorize(generation, &connect)?
            || !self.connect_settings(generation, &mut connect)?
            || !self.connack_size(generation, &connect)?
        {
            return Ok(());
        }
        // A CONNECT of a principal a policy reload under way touches waits
        // for its end (`reload::Reload`).
        match self.reload_hold(generation, connect) {
            Some(connect) => self.connect_admitted(generation, connect),
            None => Ok(()),
        }
    }

    /// The rest of a CONNECT once its hooks admitted it: its session is
    /// opened.
    pub(super) fn connect_admitted(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.assert_within_budget(generation);
        // Another user's session, stored or connected now, is refused
        // before anything happens to it (its credentials were checked
        // first: nothing is told of a ClientID to an unauthenticated
        // client).
        if self.foreign_session(generation, connect.client_id.as_slice()) {
            return self.connect_refusal(
                generation,
                &Named::of(&connect),
                "session_owner",
                crate::auth::gate::REFUSAL,
                connect.max_packet_size as usize,
            );
        }
        crate::events::lifecycle::connect_validated(&self.events, generation, &connect)
            .map_err(event_failure)?;
        #[cfg(feature = "mutants")]
        let connect = codec::Connect {
            client_id: crate::mutant::legacy_session_client_id(connect.version, connect.client_id),
            ..connect
        };
        let now_ns = self.elapsed_ns(crate::mono::now());
        if let Some(p) = self.peers.get_mut(&generation) {
            if p.connected || p.pending {
                return self.close(generation, "second_connect");
            }
            p.keep_alive = connect.keep_alive;
            p.max_packet = connect.max_packet_size;
            p.receive_maximum = connect.receive_maximum;
            p.last_packet_ns = now_ns;
            self.peer_deadlines.touch(generation);
            self.peer_deadlines
                .arm(generation, p, self.started, self.progress_at);
        }
        #[cfg(feature = "test-hooks")]
        if self.held_for_hooks.captured.is_none() {
            self.events
                .emit(
                    "input_captured",
                    json!({
                        "connection": generation.get().to_string(),
                        "details": {"packet_kind": "CONNECT"},
                    }),
                )
                .map_err(event_failure)?;
            self.held_for_hooks.captured = Some((generation, connect.clone()));
        }
        self.queue(Input::ConnectionSettings {
            connection: generation,
            receive_maximum: connect.receive_maximum,
            // Without a limit of its client it has that of the codec.
            maximum_packet_size: connect.max_packet_size.min(net::MAX_PACKET_BYTES as u32),
        })?;
        if self.session_requests.len() >= self.limits.connections {
            return self.close(generation, "session_request_limit");
        }
        let request = self
            .next_session_request
            .checked_add(1)
            .ok_or_else(|| Failure::plain("session_request_exhausted"))?;
        self.next_session_request = request;
        self.session_requests.insert(
            request,
            PendingSession {
                client_id: connect.client_id.clone(),
                connection: generation,
                operation: None,
                close_intent: None,
                takes_back_before: None,
            },
        );
        if let Some(peer) = self.peers.get_mut(&generation) {
            peer.pending = true;
            peer.connect_expiry = connect.expiry;
            peer.will_managed = connect.will.is_some();
        }
        if let Some(old) = self.live_incumbent(connect.client_id.as_slice(), generation) {
            self.takeover_begun_for(generation);
            self.ensure_takeover_closing(old)?;
        }
        self.waits_for_its_will(generation, connect);
        self.pump_will_connects()?;
        Ok(())
    }

    /// Whether nothing more may be submitted for the CONNECT of
    /// `generation`: its connection is gone, closing or retiring, or, not
    /// yet answered, the end of its input is reserved (`end_begins`).
    pub(super) fn connect_ended(&self, generation: ConnectionGeneration) -> bool {
        self.peer_terminal(generation)
            || self.peers.get(&generation).is_some_and(|peer| {
                !peer.connected && peer.cold.as_ref().is_some_and(|c| c.input_end.is_some())
            })
    }

    pub(super) fn begin_session_open(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) -> Result<(), Failure> {
        self.assert_within_budget(generation);
        // A reload that began since its CONNECT was admitted may touch its
        // principal: it waits with the CONNECTs the event holds.
        let Some(connect) = self.reload_rehold(generation, connect) else {
            return Ok(());
        };
        // The session's owner: the principal its CONNECT established
        // (`connect_authorize`); None is the anonymous principal.
        let Some(owner) = self.peers.get(&generation).map(|peer| match &peer.auth {
            security::PeerAuth::Anonymous => None,
            security::PeerAuth::User(name) => Some(name.clone()),
        }) else {
            return Ok(());
        };
        self.queue(Input::OpenSessionWillAt {
            owner,
            now: self.session_now()?,
            connection: generation,
            client_id: connect.client_id,
            clean_start: connect.clean_start,
            expiry: connect.expiry,
            will: connect.will,
        })
    }

    /// Refuses a CONNECT on its credentials with `reason` (`REFUSAL`, or
    /// `BUSY` for a check that cannot start in time, or 0x83 outside the
    /// profile): the refusal CONNACK, then the close. The journal names the
    /// stage and who asked (`named`), never a password.
    pub(super) fn connect_refusal(
        &mut self,
        generation: ConnectionGeneration,
        named: &Named,
        stage: &'static str,
        reason: u8,
        max_packet: usize,
    ) -> Result<(), Failure> {
        match self.connect_refusal_queued(generation, named, stage, reason, max_packet)? {
            None => Ok(()),
            Some(code) => self.close(generation, code),
        }
    }

    /// `connect_refusal` up to its close: `None` when the refusal entered
    /// the connection's output (its closing flush owed), else the code of
    /// the close it owes.
    pub(super) fn connect_refusal_queued(
        &mut self,
        generation: ConnectionGeneration,
        named: &Named,
        stage: &'static str,
        reason: u8,
        max_packet: usize,
    ) -> Result<Option<&'static str>, Failure> {
        let (kind, code) = if reason == crate::auth::gate::BUSY {
            ("connect_busy", "server_busy")
        } else {
            ("credentials_refused", "not_authorized")
        };
        let address = self.peers.get(&generation).and_then(|peer| peer.source);
        crate::events::lifecycle::connect_refused(
            &self.events,
            kind,
            generation,
            address,
            named,
            stage,
            reason,
        )
        .map_err(event_failure)?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            let bytes = codec::session_refusal_for(version, reason)
                .map_err(|_| Failure::plain("connack_credentials_reason"))?;
            if bytes.len() <= max_packet
                && peer
                    .io
                    .try_send_outgoing(net::Write {
                        correlation: None,
                        bytes: net::FrameBytes::from(bytes),
                        payload: None,
                        expiry: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .is_ok()
            {
                self.closing_reply(generation, code)?;
                return Ok(None);
            }
        }
        Ok(Some(code))
    }
}

impl Runtime<'_> {
    /// What a packet may carry when it is received: the settings, within what
    /// a store keeps.
    pub(super) fn bounds(&self) -> Bounds {
        let settings = &self.limits.settings;
        Bounds {
            max_client_id: settings.max_client_id_bytes.into(),
            max_topic: settings.max_topic_bytes.into(),
            max_filters: self.limits.capacities().subscriptions_per_client as usize,
            ..BOUNDS
        }
    }

    /// The protocol versions that the listener of `generation` serves.
    pub(super) fn versions(&self, generation: ConnectionGeneration) -> codec::Versions {
        self.peers
            .get(&generation)
            .and_then(|peer| self.listeners.get(peer.listener.index()))
            .map(|listener| listener.versions)
            .unwrap_or_default()
    }

    /// Whether the listener of `generation` offers credentials
    /// (`ListenerAuth::offered`).
    pub(super) fn credentials_offered(&self, generation: ConnectionGeneration) -> bool {
        self.peers
            .get(&generation)
            .is_some_and(|peer| self.auth.scope(peer.listener.index()).offered)
    }
}
