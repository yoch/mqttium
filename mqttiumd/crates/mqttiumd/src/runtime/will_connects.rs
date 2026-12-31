//! The CONNECTs that wait until the Will that their session left is settled.
use super::*;

pub(super) struct PendingWillConnect {
    pub(super) connect: codec::Connect,
    pub(super) awaiting: bool,
    /// The store answered that nothing keeps the session from opening, and the
    /// core does not know the connection yet: it awaits its settings.
    pub(super) answered: bool,
    pub(super) reported_pending: bool,
    /// When it asks the store, not before, whether its client still has a
    /// Will. None once it asked, until that Will goes or has its last answer
    /// (`will_went`).
    pub(super) retry_at: Option<Instant>,
}

impl Runtime<'_> {
    /// The CONNECT of `generation` waits until the Will that its session left
    /// is settled (`pump_will_connects`). To close the incumbent of that
    /// session may have applied inputs that end this connection too: nothing
    /// waits for one that ends.
    pub(super) fn waits_for_its_will(
        &mut self,
        generation: ConnectionGeneration,
        connect: codec::Connect,
    ) {
        if self.connect_ended(generation) {
            return;
        }
        self.will_connects.insert(
            generation,
            PendingWillConnect {
                connect,
                awaiting: false,
                answered: false,
                reported_pending: false,
                retry_at: Some(self.clock_now()),
            },
        );
    }

    /// A queued open found blocked when it is taken (`takeover_blocked_by`)
    /// waits again as a pending CONNECT: its session request is kept, an
    /// incumbent still open is closed for it, and its Will barrier is sent
    /// again once nothing blocks it. A pending CONNECT is read only for its
    /// Client Identifier, Clean Start, expiry and Will; the rest is the
    /// peer's. Cold: the CONNECT order (`SessionRequests`) leaves nothing
    /// to block an open between its barrier's answer and its step.
    #[cold]
    #[inline(never)]
    pub(super) fn open_blocked_again(&mut self, open: Input) -> Result<(), Failure> {
        let (connection, client_id, clean_start, expiry, will) = match open {
            Input::OpenSessionWillAt {
                connection,
                client_id,
                clean_start,
                expiry,
                will,
                ..
            } => (connection, client_id, clean_start, expiry, will),
            Input::OpenSessionAt {
                connection,
                client_id,
                clean_start,
                expiry,
                ..
            } => (connection, client_id, clean_start, expiry, None),
            _ => return Err(Failure::plain("open_blocked_again_input")),
        };
        self.assert_within_budget(connection);
        let Some(peer) = self.peers.get(&connection) else {
            return Ok(());
        };
        let connect = codec::Connect {
            version: peer.version.unwrap_or_default(),
            will,
            client_id,
            clean_start,
            expiry,
            keep_alive: peer.keep_alive,
            max_packet_size: peer.max_packet,
            receive_maximum: peer.receive_maximum,
            topic_alias_maximum: 0,
            request_problem_information: true,
            credentials: codec::Credentials::default(),
        };
        // An open a reload under way touches waits with the CONNECTs the
        // event holds.
        let Some(connect) = self.reload_rehold(connection, connect) else {
            return Ok(());
        };
        if self.foreign_session(connection, connect.client_id.as_slice()) {
            return self.refuse_foreign_takeover(connection);
        }
        if let Some(old) = self.live_incumbent(connect.client_id.as_slice(), connection) {
            self.takeover_begun_for(connection);
            self.ensure_takeover_closing(old)?;
        }
        self.waits_for_its_will(connection, connect);
        Ok(())
    }

    /// When the barrier pump has work for the pending CONNECT of
    /// `connection` (`pump_will_connects`), if it has any: at its retry,
    /// when an incumbent of its session is still open and not yet closing
    /// (the pump closes it for it), or when nothing blocks its takeover and
    /// the writer's control lane did not refuse its barrier at `now`.
    /// Otherwise nothing: what it waits for (an earlier open's answer, the
    /// incumbent's close, a release) wakes the coordinator. So does the end of
    /// the time that an incumbent has to read what its client sent
    /// (`PeerDeadline::Takeover`): until then the pump has nothing to do.
    pub(super) fn will_connect_due(
        &self,
        connection: ConnectionGeneration,
        pending: &PendingWillConnect,
        now: Instant,
    ) -> Option<Instant> {
        if pending.awaiting {
            return None;
        }
        let retry_at = pending.retry_at?;
        let client = pending.connect.client_id.as_slice();
        if let Some(old) = self.live_incumbent(client, connection) {
            return self
                .peers
                .get(&old)
                .is_some_and(|peer| {
                    let cold = peer.cold.as_deref();
                    peer.closing().is_none() && cold.is_none_or(|c| c.takeover_look.is_none())
                })
                .then_some(retry_at);
        }
        (!(self.will_barrier_blocked && retry_at <= now)
            && self.takeover_blocked_by(client, connection).is_none())
        .then_some(retry_at)
    }

    /// When the Will of `session`, in this `state`, would be published, if the
    /// CONNECT of `connection` resumes that session in time and takes it back
    /// (MQTT-3.1.3-9). If its client asks for a new session, the one it leaves
    /// ends now: its Will is due at once, and the CONNECT waits for it.
    pub(super) fn takes_back(
        &mut self,
        connection: ConnectionGeneration,
        session: SessionId,
        state: WillState,
    ) -> Result<Option<u64>, Failure> {
        let Some(waiting) = self.will_connects.get(&connection) else {
            return Ok(None);
        };
        let WillState::Due(at) = state else {
            return Ok(None);
        };
        let now = self.session_now()?.max(self.owner.time());
        if at <= now {
            return Ok(None);
        }
        let connect = &waiting.connect;
        let resumed = (self.owner).resumed_by(&connect.client_id, connect.clean_start, now);
        if resumed == Some(session) {
            return Ok(Some(at));
        }
        let guard = (self.sessions.get(connect.client_id.as_slice()))
            .filter(|held| held.id == session)
            .map(|held| SessionGuard {
                session,
                opened_by: held.opened_by,
            });
        if let Some(guard) = guard
            && !self.owner.session_operation_in_flight(guard)
        {
            self.queue(Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::Replaced,
            })?;
        }
        Ok(None)
    }

    /// The Will of `client` may have gone, or has its last answer, a refusal
    /// too; or Wills of clients not known here may have gone, if none. The
    /// CONNECTs that wait for it ask the store again. Asked
    /// from time to time instead, as many clients as there are Wills would
    /// give it more questions than Wills.
    pub(super) fn will_went(&mut self, client: Option<&SharedBytes>) {
        let now = self.clock_now();
        for waiting in self.will_connects.values_mut() {
            if client.is_none_or(|client| *client == waiting.connect.client_id) {
                waiting.retry_at = Some(now);
            }
        }
    }

    /// Sends the Will barriers due whose takeover nothing blocks
    /// (`takeover_blocked_by`), and closes an incumbent still open that a
    /// due one takes over.
    pub(super) fn pump_will_connects(&mut self) -> Result<(), Failure> {
        if self.will_connects.is_empty() {
            self.will_barrier_blocked = false;
            return Ok(());
        }
        let now = self.clock_now();
        // In their order: a barrier to send, or an incumbent still open to
        // close first.
        let mut ready = Vec::new();
        let mut foreign = Vec::new();
        let mut barriers = 0;
        #[cfg(feature = "mutants")]
        let deviated = crate::mutant::refused_input_read_selected();
        #[cfg(not(feature = "mutants"))]
        let deviated = false;
        for (connection, pending) in &self.will_connects {
            // A closing connection's waiter went at its first terminal
            // decision (`abandon_pending_connect`).
            debug_assert!(
                deviated || !self.peer_closing(*connection),
                "a closing connection's Will waiter is still indexed"
            );
            if pending.awaiting || pending.retry_at.is_none_or(|at| at > now) {
                continue;
            }
            let client = pending.connect.client_id.as_slice();
            if self.foreign_session(*connection, client) {
                foreign.push(*connection);
            } else if let Some(old) = self.live_incumbent(client, *connection) {
                ready.push((*connection, Some(old)));
            } else if barriers < LIFECYCLE_IN_FLIGHT
                && self.takeover_blocked_by(client, *connection).is_none()
            {
                barriers += 1;
                ready.push((*connection, None));
            }
        }
        // The barriers are enqueued without a signal; the writer is
        // signalled once for them on every exit, an error included. A
        // refusal of the lane leaves the barriers due waiting for a place;
        // the closes selected after it still go: a close takes no place in
        // the lane, and the incumbent's due deadline would otherwise turn
        // the coordinator pass after pass.
        self.will_barrier_blocked = false;
        let mut sent = false;
        // Nothing is enqueued yet: a refusal here needs no signal. A
        // refusal or a close below may drain the inputs: each selection is
        // checked again before it is acted on: its waiter still there (a
        // close lets it go).
        for connection in foreign {
            if !self.will_connects.contains_key(&connection) {
                continue;
            }
            self.refuse_foreign_takeover(connection)?;
        }
        let result = 'pump: {
            for (connection, incumbent) in ready {
                if !self
                    .will_connects
                    .get(&connection)
                    .is_some_and(|pending| !pending.awaiting)
                {
                    continue;
                }
                if let Some(old) = incumbent {
                    self.takeover_begun_for(connection);
                    if let Err(failure) = self.ensure_takeover_closing(old) {
                        break 'pump Err(failure);
                    }
                    continue;
                }
                if self.will_barrier_blocked {
                    continue;
                }
                let pending = self
                    .will_connects
                    .get_mut(&connection)
                    .expect("selected pending connect");
                let request = ControlRequest::WillBarrier {
                    connection,
                    client: pending.connect.client_id.clone(),
                };
                match self.writer.try_send_control_quiet(request) {
                    Ok(()) => {
                        pending.awaiting = true;
                        pending.retry_at = None;
                        sent = true;
                        self.progress = self.progress.wrapping_add(1);
                        #[cfg(feature = "model-trace")]
                        self.trace_open_new(connection);
                    }
                    Err(TrySendError::Full(_)) => {
                        self.will_barrier_blocked = true;
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        break 'pump Err(Failure::plain("writer_control_disconnected"));
                    }
                }
            }
            Ok(())
        };
        if sent {
            self.writer.wake_control();
        }
        result
    }
}
