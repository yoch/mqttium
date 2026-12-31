//! The transports that come in: the room there is for each, and its connection.
use super::*;

/// A transport accepted when there was no room for it: it waits
/// (`Runtime::next_newcomer`), and those of its listener behind it.
pub(super) struct Newcomer {
    pub(super) listener: ListenerId,
    pub(super) stream: std::net::TcpStream,
    /// The late connection whose room it took, if any: the room is for it.
    pub(super) room_of: Option<ConnectionGeneration>,
}

/// What there is for the next transport of a listener (`Runtime::room`).
pub(super) enum Room {
    Free,
    /// That of a late connection of this listener.
    Late(ListenerId),
    /// None before a TLS handshake ends, or a silent client is late.
    Later,
    /// None: it is refused.
    None,
}

impl Runtime<'_> {
    /// The open connections `listener` accepted.
    fn connections_of(&self, listener: ListenerId) -> usize {
        let open = self.listeners.get(listener.index()).map_or(0, |on| on.open);
        #[cfg(test)]
        assert_eq!(
            open,
            self.peers
                .values()
                .filter(|peer| peer.listener == listener)
                .count(),
            "the connections kept as open on a listener are those it accepted"
        );
        open
    }

    /// Whether the next accepted transport waits in the acceptor's lane
    /// instead of being taken: the hard limits (transports open, the
    /// retiring ones included, and pending session requests) leave it room,
    /// but its close credit is not there yet. Each live peer owes two
    /// places of the closing lane, each queued closing fact holds one, and
    /// so does each peer that left while its session Open is outstanding:
    /// the Open's late commit queues its two facts then. The credit
    /// returns when a closing fact is consumed or a pending Open is
    /// settled; a transport the hard limits refuse is taken and refused at
    /// once (`accept`).
    pub(super) fn accept_waits_for_close_credit(&self) -> bool {
        if self.peers.len() + self.retiring.len() >= self.limits.connections
            || self.session_requests.len() >= self.limits.connections
        {
            return false;
        }
        let queued = self.closing_inputs.len() + self.lifecycle.closes_waiting();
        let short = |owing: usize| {
            (self.peers.len() + 1 + owing)
                .checked_mul(2)
                .and_then(|required| required.checked_add(queued))
                .is_none_or(|required| required > self.limits.closing_inputs)
        };
        #[cfg(test)]
        assert_eq!(
            self.session_requests.departed(),
            self.session_requests
                .values()
                .filter(|pending| !self.peers.contains_key(&pending.connection))
                .count(),
            "the requests kept as departed are those whose connection left"
        );
        short(self.session_requests.departed())
    }

    /// Whether the next transports `listener` accepts wait: for close credit,
    /// or behind its newcomer.
    pub(super) fn accept_waits(&self, listener: ListenerId) -> bool {
        self.newcomers
            .iter()
            .any(|other| other.listener == listener)
            || self.accept_waits_for_close_credit()
    }

    /// The newcomer to serve now: one whose own room has come back, as the end
    /// of the connection it took it from is processed, else the first there is
    /// some room for.
    pub(super) fn next_newcomer(&self) -> Option<usize> {
        if self.accept_waits_for_close_credit() {
            return None;
        }
        let own_room = |newcomer: &Newcomer| {
            newcomer.room_of.is_some_and(|taken| {
                !self.peers.contains_key(&taken) && !self.retiring.holds(taken)
            })
        };
        let some_room = |newcomer: &Newcomer| {
            newcomer.room_of.is_none() && !matches!(self.room(newcomer.listener), Room::Later)
        };
        let first = self.newcomers.iter().position(own_room);
        first.or_else(|| self.newcomers.iter().position(some_room))
    }

    /// Whether a transport that waited for room can now be served.
    pub(super) fn newcomer_is_ready(&self) -> bool {
        self.next_newcomer().is_some()
    }

    /// Serves the transports that wait for room as long as there is some: they
    /// come before those of the lanes. One that takes the room of a late
    /// connection keeps its turn until it has it.
    pub(super) fn accept_newcomers(&mut self) -> Result<(), Failure> {
        while let Some(index) = self.next_newcomer() {
            self.progress = self.progress.wrapping_add(1);
            let newcomer = &self.newcomers[index];
            if newcomer.room_of.is_none()
                && let Room::Late(of) = self.room(newcomer.listener)
            {
                let on = self.listeners.get(of.index());
                // None if that one had a place meanwhile: it looks again.
                let taken = on.and_then(|on| on.places.take_room());
                self.newcomers[index].room_of = taken.map(ConnectionGeneration::new);
                continue;
            }
            let newcomer = self.newcomers.remove(index);
            self.enter(newcomer.listener, newcomer.stream)?;
        }
        Ok(())
    }

    /// The room there is for the next transport of `listener`, which the
    /// broker or the listener bounds. The connections of a listener whose TLS
    /// handshake is not over never hold more of it than they leave, whatever
    /// its clients do: the other listeners have some. Those that are late do
    /// not count, as they leave theirs to a newcomer. That is done only when
    /// none is free: the listener's own come first, then the oldest of all.
    pub(super) fn room(&self, listener: ListenerId) -> Room {
        let Some(on) = self.listeners.get(listener.index()) else {
            return Room::None;
        };
        if self.session_requests.len() >= self.limits.connections {
            return Room::None;
        }
        #[cfg(test)]
        assert_eq!(
            on.arriving,
            self.peers
                .values()
                .filter(|peer| peer.listener == listener && peer.is_arriving())
                .count(),
            "the arrivals of a listener are its connections whose handshake is not over"
        );
        // Retiring threads count against the same hard connection budget.
        let held = self.peers.len() + self.retiring.len();
        let of_broker = self.limits.connections.saturating_sub(held);
        let of_listener = on.max_connections.map_or(usize::MAX, |max| {
            max.saturating_sub(self.connections_of(listener))
        });
        let free = of_broker.min(of_listener);
        if on.arriving < free {
            return Room::Free;
        }
        let late = on.places.late();
        let of_all: usize = self.listeners.iter().map(|on| on.places.late()).sum();
        let left = (of_broker + of_all).min(of_listener.saturating_add(late));
        let arriving = on.arriving.saturating_sub(late);
        if arriving > 0 && arriving >= left {
            Room::Later
        } else if free > 0 {
            Room::Free
        } else if late > 0 {
            Room::Late(listener)
        } else if of_listener == 0 {
            Room::None
        } else {
            let first = self
                .listeners
                .iter()
                .filter_map(|on| Some((on.places.first_late()?, on.id)));
            match first.min_by_key(|(number, _)| *number) {
                Some((_, other)) => Room::Late(other),
                None if self.listeners.iter().any(|on| on.arriving > 0) => Room::Later,
                None => Room::None,
            }
        }
    }

    /// Makes a peer of the transport `stream` of `listener`, or refuses it at a
    /// limit.
    pub(super) fn enter(
        &mut self,
        listener: ListenerId,
        stream: std::net::TcpStream,
    ) -> Result<bool, Failure> {
        // Retiring threads count against the same hard connection budget.
        let full = self.peers.len() + self.retiring.len() >= self.limits.connections;
        let listener_full = self
            .listeners
            .get(listener.index())
            .and_then(|held| held.max_connections)
            .is_some_and(|max| self.connections_of(listener) >= max);
        let close_reserved = self
            .peers
            .len()
            .checked_add(1)
            .and_then(|peers| peers.checked_mul(2))
            .and_then(|future| {
                future.checked_add(self.closing_inputs.len() + self.lifecycle.closes_waiting())
            })
            .is_some_and(|required| required <= self.limits.closing_inputs);
        let sessions_full = self.session_requests.len() >= self.limits.connections;
        let code = if full || !close_reserved || sessions_full {
            Some("connection_limit")
        } else {
            listener_full.then_some("listener_connection_limit")
        };
        if let Some(code) = code {
            let _ = stream.shutdown(std::net::Shutdown::Both);
            crate::events::lifecycle::connection_refused(&self.events, code)
                .map_err(event_failure)?;
            return Ok(false);
        }
        self.generation = self
            .generation
            .checked_next()
            .map_err(|_| Failure::plain("generation_exhausted"))?;
        let ready = (self.ready_peers.clone(), self.generation.get());
        let source = stream.peer_addr().ok();
        let secure = self.secure_listener(listener);
        let tls = secure.is_some();
        let on = self.listeners.get(listener.index());
        let websocket = on.and_then(|on| on.websocket.clone());
        let io = match (secure, websocket) {
            (Some(secure), _) => net::spawn_tls(stream, secure, self.wake.clone(), Some(ready)),
            (None, Some(websocket)) => net::spawn_websocket(
                stream,
                self.clock.clone(),
                self.wake.clone(),
                ready,
                self.system_clock,
                self.transport_limits(),
                websocket,
            ),
            (None, None) => net::spawn_with_ready(
                stream,
                self.clock.clone(),
                self.wake.clone(),
                ready,
                self.system_clock,
                self.transport_limits(),
            ),
        }
        .map_err(|_| Failure::plain("socket_spawn"))?;
        let sendbuf = io.send_buffer_bytes();
        let now_ns = self.elapsed_ns(crate::mono::now());
        self.pending_peers.insert(self.generation);
        let mut max_topic_alias = 0;
        if let Some(on) = self.listeners.get_mut(listener.index()) {
            on.open += 1;
            if tls {
                on.arriving += 1;
            }
            max_topic_alias = on.max_topic_alias;
        }
        let aliases = TopicAliases::new(max_topic_alias);
        #[cfg(feature = "mutants")]
        let aliases = crate::mutant::aliases_at_start(aliases);
        self.peers.insert(
            self.generation,
            Peer {
                io,
                created_ns: if tls { u64::MAX } else { now_ns },
                connect_taken_ns: u64::MAX,
                last_packet_ns: now_ns,
                ingress: 0,
                arrived: Arrived::default(),
                opened_by_seq: 0,
                session: None,
                receiving: None,
                cold: None,
                connect_expiry: SessionExpiry::OnDisconnect,
                max_packet: 268_435_455,
                receive_maximum: self.limits.settings.window(),
                window: self.limits.settings.window(),
                keep_alive: 0,
                version: None,
                bridge: false,
                connected: false,
                pending: false,
                will_managed: false,
                has_opened_by: false,
                shrink_listed: false,
                armed: 0,
                deadline_due: false,
                read_deferred: ReadDeferral::NONE,
                active_ns: now_ns,
                held: [0; PeerDeadline::ALL.len()],
                last_frame: FrameLink::NONE,
                live_given: false,
                listener,
                source,
                auth: security::PeerAuth::Anonymous,
                aliases,
            },
        );
        if let Some(peer) = self.peers.get_mut(&self.generation) {
            self.peer_deadlines
                .arm(self.generation, peer, self.started, self.progress_at);
        }
        let (events, opened) = (&self.events, self.generation);
        crate::events::lifecycle::connection_opened(events, opened, source, sendbuf)
            .map_err(event_failure)?;
        Ok(true)
    }
}

impl Runtime<'_> {
    pub(super) fn transport_limits(&self) -> net::TransportLimits {
        let bounds = &self.limits.settings.bounds;
        net::TransportLimits {
            partial_packet: bounds.partial_packet,
            write: bounds.write,
            room: Some(self.input_room.clone()),
        }
    }

    /// What a transport needs to become a TLS connection of `listener`; none
    /// on a plain one.
    pub(super) fn secure_listener(&self, listener: ListenerId) -> Option<net::SecureListener> {
        let on = self.listeners.get(listener.index())?;
        Some(net::SecureListener {
            config: on.tls.clone()?,
            policy: self
                .security
                .as_ref()
                .filter(|_| on.mode.is_pinned())
                .map(|security| security.policy.clone()),
            min_version: on.min_tls_version,
            places: Arc::clone(&on.places),
            websocket: on.websocket.clone(),
            handshake_timeout: self.limits.settings.bounds.tls_handshake,
            late_after: self.limits.settings.bounds.late_after(),
            limits: self.transport_limits(),
            clock: self.clock.clone(),
            #[cfg(feature = "test-hooks")]
            trace: (self.hooks.clone(), self.events.clone()),
        })
    }

    /// Takes the transport `stream` of `listener`, whether it has become a
    /// peer. When there is no room yet (`Runtime::room`) it waits for some
    /// (`accept_newcomers`); it is refused when none can come.
    pub(super) fn accept(
        &mut self,
        listener: ListenerId,
        stream: std::net::TcpStream,
    ) -> Result<bool, Failure> {
        self.sys.counts.sockets += 1;
        if matches!(self.room(listener), Room::Late(_) | Room::Later) {
            self.newcomers.push(Newcomer {
                listener,
                stream,
                room_of: None,
            });
            return Ok(false);
        }
        self.enter(listener, stream)
    }
}

impl Runtime<'_> {
    /// The handshake of `generation` ended at `at`, after `elapsed`. The time
    /// of its CONNECT starts there: that of the handshake was its own.
    pub(super) fn authenticated(
        &mut self,
        generation: ConnectionGeneration,
        at: Instant,
        elapsed: Duration,
    ) -> Result<(), Failure> {
        let at = self.elapsed_ns(at);
        if let Some(peer) = self.peers.get_mut(&generation) {
            if peer.is_arriving()
                && let Some(on) = self.listeners.get_mut(peer.listener.index())
            {
                on.arriving -= 1;
            }
            peer.created_ns = at;
            self.peer_deadlines
                .arm(generation, peer, self.started, self.progress_at);
        }
        crate::events::lifecycle::tls_authenticated(
            &self.events,
            generation,
            elapsed.as_micros() as u64,
        )
        .map_err(event_failure)
    }
}
