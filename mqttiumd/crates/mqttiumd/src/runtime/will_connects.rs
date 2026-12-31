//! The CONNECTs that wait until the Will that their session left is settled.
use super::*;
use std::collections::BTreeSet;

/// Where a CONNECT stands towards the Will that its session left.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Step {
    /// It has to ask the store whether that Will is still there.
    Asks,
    /// It waits for that answer. The Will may have gone meanwhile
    /// (`will_went`): told that it is there, the CONNECT asks again.
    Asked { went: bool },
    /// The store has that Will: the CONNECT asks again once it goes or has its
    /// last answer (`will_went`).
    Behind,
    /// Nothing keeps the session from opening, but the core does not know the
    /// connection yet: it waits for its settings.
    Settings,
}

/// What the pump has to do for a CONNECT that asks.
#[derive(Clone, Copy)]
enum WillTurn {
    /// Its session belongs to another principal: it is refused.
    Foreign,
    /// This incumbent, still open, is closed for it.
    Closes(ConnectionGeneration),
    /// The store is asked about its Will.
    Asks,
    /// Nothing now: an earlier CONNECT of its client, or a connection that
    /// ends, comes first (`takeover_blocked_by`), or as many ask before it as
    /// the store takes.
    Waits,
}

#[cfg(test)]
thread_local! {
    /// The CONNECTs that `Runtime::will_turns` looked at.
    pub(super) static WALKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct PendingWillConnect {
    pub(super) connect: codec::Connect,
    step: Step,
    /// The journal has that it waits.
    pub(super) told: bool,
}

impl PendingWillConnect {
    pub(super) fn new(connect: codec::Connect, step: Step) -> Self {
        Self {
            connect,
            step,
            told: false,
        }
    }

    pub(super) fn step(&self) -> Step {
        self.step
    }

    /// Whether it waits for an answer, of the store or of the core.
    #[cfg(test)]
    pub(super) fn is_asked(&self) -> bool {
        matches!(self.step, Step::Asked { .. } | Step::Settings)
    }
}

/// The CONNECTs that wait, in the order of their connections. Only those that
/// have a question to ask are visited: the others, as many as there are Wills
/// when a crowd comes back, wait for something that names them.
#[derive(Default)]
pub(super) struct WillConnects {
    waiting: BTreeMap<ConnectionGeneration, PendingWillConnect>,
    /// `Step::Asks`.
    asking: BTreeSet<ConnectionGeneration>,
    /// How many are at `Step::Asked` or `Step::Settings`.
    answers_due: usize,
}

impl WillConnects {
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.waiting.len()
    }

    pub(super) fn get(&self, connection: ConnectionGeneration) -> Option<&PendingWillConnect> {
        self.waiting.get(&connection)
    }

    pub(super) fn contains(&self, connection: ConnectionGeneration) -> bool {
        self.waiting.contains_key(&connection)
    }

    pub(super) fn insert(&mut self, connection: ConnectionGeneration, new: PendingWillConnect) {
        self.enters(connection, new.step);
        let former = self.waiting.insert(connection, new);
        debug_assert!(former.is_none(), "a CONNECT waits once");
    }

    pub(super) fn remove(&mut self, connection: ConnectionGeneration) -> Option<codec::Connect> {
        let gone = self.waiting.remove(&connection)?;
        self.leaves(connection, gone.step);
        Some(gone.connect)
    }

    pub(super) fn moves(&mut self, connection: ConnectionGeneration, step: Step) {
        if let Some(waiting) = self.waiting.get_mut(&connection) {
            let former = std::mem::replace(&mut waiting.step, step);
            self.leaves(connection, former);
            self.enters(connection, step);
        }
    }

    /// Whether the journal had not that `connection` waits; it has it now.
    fn tell(&mut self, connection: ConnectionGeneration) -> bool {
        (self.waiting.get_mut(&connection))
            .is_some_and(|waiting| !std::mem::replace(&mut waiting.told, true))
    }

    fn enters(&mut self, connection: ConnectionGeneration, step: Step) {
        match step {
            Step::Asks => {
                self.asking.insert(connection);
            }
            Step::Asked { .. } | Step::Settings => self.answers_due += 1,
            Step::Behind => {}
        }
    }

    fn leaves(&mut self, connection: ConnectionGeneration, step: Step) {
        match step {
            Step::Asks => {
                self.asking.remove(&connection);
            }
            Step::Asked { .. } | Step::Settings => self.answers_due -= 1,
            Step::Behind => {}
        }
    }

    /// Those that have to ask, in the order of their connections.
    pub(super) fn asking(
        &self,
    ) -> impl Iterator<Item = (ConnectionGeneration, &PendingWillConnect)> {
        (self.asking.iter()).map(|connection| (*connection, &self.waiting[connection]))
    }

    /// Whether one has to ask.
    pub(super) fn any_asks(&self) -> bool {
        !self.asking.is_empty()
    }

    /// Whether one waits for an answer, of the store or of the core.
    pub(super) fn answers_due(&self) -> bool {
        self.answers_due != 0
    }

    /// What the indexes say is what each one says, and the CONNECTs of a client
    /// are found by its requests (`Runtime::will_went`).
    #[cfg(test)]
    pub(super) fn check_consistent(&self, requests: &SessionRequests) {
        let mut answers = 0;
        for (&connection, waiting) in &self.waiting {
            let asks = waiting.step == Step::Asks;
            assert_eq!(self.asking.contains(&connection), asks);
            answers += usize::from(waiting.is_asked());
            assert!(
                (requests.connections_of(&waiting.connect.client_id)).any(|of| of == connection),
                "a CONNECT waits for a Will without a request of its session"
            );
        }
        assert_eq!(self.answers_due, answers);
        assert!(self.asking.len() <= self.waiting.len());
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &PendingWillConnect> {
        self.waiting.values()
    }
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
        (self.will_connects).insert(generation, PendingWillConnect::new(connect, Step::Asks));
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

    /// What the pump has to do for the CONNECTs that ask, in their order; those
    /// that wait for an answer or for their Will are not looked at. It asks no
    /// more at once than the store takes, but an incumbent to close, or a
    /// refusal, is found however far behind it stands.
    fn will_turns(&self) -> impl Iterator<Item = (ConnectionGeneration, WillTurn)> {
        let mut questions = 0;
        self.will_connects
            .asking()
            .map(move |(connection, pending)| {
                #[cfg(test)]
                WALKED.with(|walked| walked.set(walked.get() + 1));
                let client = pending.connect.client_id.as_slice();
                let turn = if self.foreign_session(connection, client) {
                    WillTurn::Foreign
                } else if let Some(old) = self.live_incumbent(client, connection) {
                    WillTurn::Closes(old)
                } else if questions < LIFECYCLE_IN_FLIGHT
                    && self.takeover_blocked_by(client, connection).is_none()
                {
                    questions += 1;
                    WillTurn::Asks
                } else {
                    WillTurn::Waits
                };
                (connection, turn)
            })
    }

    /// Whether the pump has something to do (`pump_will_connects`): the store
    /// to ask, unless the writer's control lane refused; or an incumbent still
    /// open to close. Otherwise what the CONNECTs wait for wakes the
    /// coordinator: an earlier open's answer, the incumbent's close, a place in
    /// the lane, or the end of the time that an incumbent has to read what its
    /// client sent (`PeerDeadline::Takeover`).
    pub(super) fn will_connects_owed(&self) -> bool {
        self.will_turns().any(|(_, turn)| match turn {
            WillTurn::Foreign => true,
            WillTurn::Closes(old) => self.peers.get(&old).is_some_and(|peer| {
                let cold = peer.cold.as_deref();
                peer.closing().is_none() && cold.is_none_or(|c| c.takeover_look.is_none())
            }),
            WillTurn::Asks => !self.will_barrier_blocked,
            WillTurn::Waits => false,
        })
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
        let Some(waiting) = self.will_connects.get(connection) else {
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
        let named: Vec<_> = match client {
            Some(client) => self.session_requests.connections_of(client).collect(),
            None => self.will_connects.waiting.keys().copied().collect(),
        };
        for connection in named {
            let next = match self.will_connects.get(connection).map(|w| w.step) {
                Some(Step::Behind) => Step::Asks,
                Some(Step::Asked { .. }) => Step::Asked { went: true },
                Some(Step::Asks | Step::Settings) | None => continue,
            };
            self.will_connects.moves(connection, next);
        }
    }

    /// The store answered the CONNECT of `connection`: that Will is still there
    /// (`held`), a connection of its client is still in its way (`blocked`), or
    /// nothing keeps its session from opening.
    pub(super) fn will_answered(
        &mut self,
        connection: ConnectionGeneration,
        held: bool,
        blocked: bool,
    ) -> Result<(), Failure> {
        let went = match self.will_connects.get(connection).map(|w| w.step) {
            Some(Step::Asked { went }) => went,
            Some(_) => return Err(Failure::plain("will_barrier_correlation")),
            // Its waiter went while the store answered.
            None => return Ok(()),
        };
        if !(held || blocked) {
            // The open goes ahead of the settings if these still wait in the
            // ordinary lane: it comes behind them instead
            // (`applied_other_then`).
            if !self.owner.knows_connection(connection) {
                self.will_connects.moves(connection, Step::Settings);
                return Ok(());
            }
            if let Some(connect) = self.will_connects.remove(connection) {
                self.begin_session_open(connection, connect)?;
            }
            return Ok(());
        }
        // Behind its Will, it asks again when that goes, at once if it went
        // while the store answered; behind a connection, when that blocks it
        // no longer.
        let next = if held && !went {
            Step::Behind
        } else {
            Step::Asks
        };
        self.will_connects.moves(connection, next);
        if self.will_connects.tell(connection) {
            self.events
                .emit_with("will_connect_deferred", || {
                    json!({
                        "connection":connection.get().to_string(),
                        "details":{"authority":"durable_will_barrier"}
                    })
                })
                .map_err(event_failure)?;
        }
        Ok(())
    }

    /// Asks the store about the Wills of the CONNECTs that nothing else blocks,
    /// closes the incumbents still open that others take over, and refuses
    /// those whose session belongs to another principal (`will_turns`).
    pub(super) fn pump_will_connects(&mut self) -> Result<(), Failure> {
        self.will_barrier_blocked = false;
        if !self.will_connects.any_asks() {
            return Ok(());
        }
        #[cfg(feature = "mutants")]
        let deviated = crate::mutant::refused_input_read_selected();
        #[cfg(not(feature = "mutants"))]
        let deviated = false;
        // A closing connection's waiter went at its first terminal decision
        // (`abandon_pending_connect`).
        debug_assert!(
            deviated || (self.will_connects.asking()).all(|(of, _)| !self.peer_closing(of)),
            "a closing connection's Will waiter is still indexed"
        );
        let turns: Vec<_> = self.will_turns().collect();
        // The questions are enqueued without a signal; the writer is
        // signalled once for them on every exit, an error included. A
        // refusal of the lane leaves those behind waiting for a place; the
        // closes after it still go: a close takes no place in the lane.
        let mut sent = false;
        let result = self.take_will_turns(turns, &mut sent);
        if sent {
            self.writer.wake_control();
        }
        result
    }

    fn take_will_turns(
        &mut self,
        turns: Vec<(ConnectionGeneration, WillTurn)>,
        sent: &mut bool,
    ) -> Result<(), Failure> {
        for (connection, turn) in turns {
            // A refusal or a close may drain the inputs, and let waiters go.
            let Some(pending) =
                (self.will_connects.get(connection)).filter(|waiting| waiting.step == Step::Asks)
            else {
                continue;
            };
            match turn {
                WillTurn::Foreign => self.refuse_foreign_takeover(connection)?,
                WillTurn::Closes(old) => {
                    self.takeover_begun_for(connection);
                    self.ensure_takeover_closing(old)?;
                }
                WillTurn::Asks if !self.will_barrier_blocked => {
                    let client = pending.connect.client_id.clone();
                    let request = ControlRequest::WillBarrier { connection, client };
                    match self.writer.try_send_control_quiet(request) {
                        Ok(()) => {
                            (self.will_connects).moves(connection, Step::Asked { went: false });
                            *sent = true;
                            self.progress = self.progress.wrapping_add(1);
                            #[cfg(feature = "model-trace")]
                            self.trace_open_new(connection);
                        }
                        Err(TrySendError::Full(_)) => self.will_barrier_blocked = true,
                        Err(TrySendError::Disconnected(_)) => {
                            return Err(Failure::plain("writer_control_disconnected"));
                        }
                    }
                }
                WillTurn::Asks | WillTurn::Waits => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
impl Runtime<'_> {
    /// `connection` waits at `step` for the Will of the session its `connect`
    /// asks for, as one whose CONNECT was read does: with its request.
    pub(super) fn waits_for_will_for_test(
        &mut self,
        connection: ConnectionGeneration,
        connect: codec::Connect,
        step: Step,
    ) {
        self.next_session_request += 1;
        self.session_requests.insert(
            self.next_session_request,
            PendingSession {
                client_id: connect.client_id.clone(),
                connection,
                operation: None,
                close_intent: None,
                takes_back_before: None,
            },
        );
        (self.will_connects).insert(connection, PendingWillConnect::new(connect, step));
    }

    /// No CONNECT waits for a Will any more, nor has a request for it.
    pub(super) fn forget_will_waiters_for_test(&mut self) {
        let waiting = std::mem::take(&mut self.will_connects);
        for connection in waiting.waiting.keys() {
            self.session_requests.remove_of(*connection);
        }
    }
}
