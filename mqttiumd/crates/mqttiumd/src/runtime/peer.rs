//! What the runtime keeps of each client connected, and the table of them.
use super::*;

/// The facts of a connection's close, latched once, at the first decision to
/// close it (`PeerCold::decide_close`): neither the length of the flush
/// before the transport retires, nor a failure of a write during it, nor the
/// fallback that ends it changes them (ADR 0076).
#[derive(Clone, Copy)]
pub(super) struct CloseFacts {
    pub(super) code: &'static str,
    /// The monotonic instant of the decision: the flush fallback runs from it.
    pub(super) decided: Instant,
    /// The session clock at the decision: a finite session expiry runs from
    /// it.
    pub(super) observed_at: u64,
    /// The client's DISCONNECT: the session expiry it set, if it set one.
    pub(super) expiry: Option<SessionExpiry>,
    /// The client's DISCONNECT: whether the Will is published.
    pub(super) will: Option<bool>,
}

impl CloseFacts {
    /// Of a decision taken now, which says nothing of the session.
    pub(super) fn now(code: &'static str, clock: &BrokerClock) -> Result<Self, Failure> {
        let now = clock.now().map_err(|error| Failure::plain(error.code()))?;
        Ok(Self {
            code,
            decided: crate::mono::now(),
            observed_at: now.logical,
            expiry: None,
            will: None,
        })
    }
}

/// The end of a connection, from the decision to close it until it is gone.
#[derive(Clone, Copy)]
pub(super) struct Ending {
    pub(super) facts: CloseFacts,
    stage: EndStage,
}

/// How far the end of a connection is. Each stage comes after the one above.
#[derive(Clone, Copy)]
enum EndStage {
    /// What was read before the decision is applied first.
    Decided,
    /// The closing flush: the retirement begins once the transport's
    /// watermark reaches this target (`Connection::arm_flush`).
    Flushes(u64),
    /// The transport was told to end, and its last receipts are read
    /// (`Runtime::close`).
    Retires,
}

/// Cold connection state allocated lazily only when a peer holds backpressure
/// buffers, multi-part subscribe requests, deferred publishes, or close state.
/// Idle and steady-state peers keep `cold == None` (zero heap bytes).
#[derive(Default)]
pub(super) struct PeerCold {
    /// The first PUBLISH or PUBREL of a delivery offered while the connection
    /// was closing: it was not sent, nor is any after it (`Sink::try_submit`).
    pub(super) unsent_from: Option<EffectSeq>,
    pub(super) opened_by_foreign: Option<OperationId>,
    /// The end of the peer's input, decided while the core applies the
    /// inputs queued before it (`Runtime::on_input_ended`): the facts the
    /// next latch takes, unless the client's DISCONNECT latches its own. Not
    /// a decision yet: the replies of those inputs are still queued.
    pub(super) input_end: Option<CloseFacts>,
    /// The end of the connection, from the first decision to close it
    /// (`decide_close`).
    pub(super) ending: Option<Ending>,
    /// The next packet of this connection, taken from its lane and not
    /// yet given to the core: a packet behind a CONNECT that is still
    /// being opened, or a business packet the lane has no place for.
    pub(super) held_packet: Option<(u8, net::FrameBytes, net::FrameObservation)>,
    /// The CONNECT's password is being checked off the coordinator
    /// (`Runtime::wait_for_credentials`): the packets behind it are held
    /// as behind a CONNECT whose session is being opened.
    pub(super) authenticating: bool,
    /// Since when a packet of this connection waits for a credit that
    /// other work holds.
    pub(super) capacity_wait: Option<Instant>,
    pub(super) requests: Option<Requests>,
    pub(super) deferred_publish: Option<DeferredPublish>,
    /// The packets read past `deferred_publish`.
    pub(super) behind: Behind,
    /// A failure of the transport a receipt reported while a publication
    /// was weighed against the receive window (`Runtime::packet_at`): the
    /// visit closes on it once the packets read with it are applied.
    pub(super) write_failure: Option<&'static str>,
    /// An end of the connection that waits for what its client sent before
    /// it.
    pub(super) end_wait: Option<EndWait>,
    /// The publications the client sent and the broker did not take, by QoS
    /// (`connection_closed`).
    pub(super) not_taken: [u32; 3],
    pub(super) blocked_output: Option<EffectId>,
    /// The ClientID assigned to an MQTT 5 CONNECT that sent none, until
    /// its CONNACK carries it (property 0x12).
    pub(super) assigned_client_id: Option<mqttiumd_contract::packet::SharedBytes>,
    /// The values of the broker's that the CONNACK announces, until it
    /// carries them (`Runtime::connect_settings`).
    pub(super) connack_values: Option<ConnackValues>,
    /// The connection entered its TLS terminal grace (`connections_at`)
    /// and the grace has not fired yet.
    pub(super) tls_grace: bool,
    /// The closure of an incumbent of its Client Identifier began for this
    /// connection's CONNECT (`Runtime::takeover_begun_for`), whatever held
    /// the attempt since (a policy reload included): it is no longer one
    /// the broker can withdraw as if nothing had been done for it.
    pub(super) takeover_begun: bool,
    /// A CONNECT takes this connection's session over once what its client sent
    /// is read, at this instant at the latest. Set once.
    pub(super) takeover_look: Option<Instant>,
    /// The connection entered its TLS terminal grace, whatever the index
    /// did since (tests: the oracle's own observation of the grace).
    #[cfg(test)]
    pub(super) grace_entered: bool,
}

/// How long an end for room (`net::ROOM_NEEDED`) waits at most while nothing
/// of its client is taken: others wait for its room.
pub(super) const ROOM_END_WAIT: Duration = Duration::from_secs(5);

/// An end of a connection that waits for what its client sent before it: the
/// end of the client's input for all of it (`Runtime::take_input_end`), any
/// other end for what the core has put aside (`Runtime::finish_close`).
pub(super) struct EndWait {
    /// Since when nothing of the client was taken: the end came, or a packet
    /// of it was last taken. `None` once the limit was reached: the end waits
    /// for nothing more.
    pub(super) since: Option<Instant>,
    /// How long it waits while nothing is taken: `Bounds::credit`, and
    /// `ROOM_END_WAIT` at most for an end that others wait for.
    pub(super) span: Duration,
    /// The end of the input, read and not yet taken.
    pub(super) input: Option<CloseFacts>,
    /// Packets of the connection waited in `Runtime::deferred_inputs` when this
    /// was last looked at: for the time only (`limit`), the line knows better.
    pub(super) in_line: bool,
    /// The bytes that the client had taken when its limit was last read
    /// (`Runtime::end_at_limit`).
    pub(super) taken: u64,
}

impl EndWait {
    /// The connection has packets in the line, or not, now that the head of
    /// it last left at `line`. While it had some, each such move was progress
    /// of its own, the last of them the one that took its packet.
    pub(super) fn stands(&mut self, in_line: bool, line: Instant) {
        if self.in_line
            && let Some(since) = &mut self.since
        {
            *since = (*since).max(line);
        }
        self.in_line = in_line;
    }

    /// The instant from which the end waits for nothing more: `span` after
    /// the last progress. For a connection that waits in the line, the head
    /// that leaves it is progress too.
    pub(super) fn limit(&self, line: Instant) -> Option<Instant> {
        let since = self.since?;
        let since = if self.in_line { since.max(line) } else { since };
        peer_deadlines::end_instant(since, self.span, true)
    }
}

/// Others need the room of `peer`, whose end waits: it waits for
/// `ROOM_END_WAIT` at most, whether the end or this need came first.
pub(super) fn shorten_for_room(
    deadlines: &mut PeerDeadlines,
    generation: ConnectionGeneration,
    peer: &mut Peer,
    started: Instant,
) {
    if peer.io.ended_for_room()
        && let Some(wait) = (peer.cold.as_deref_mut()).and_then(|cold| cold.end_wait.as_mut())
        && wait.span > ROOM_END_WAIT
    {
        wait.span = ROOM_END_WAIT;
        deadlines.comes_sooner(generation, PeerDeadline::CapacityWait, peer, started);
    }
}

/// What an MQTT 5 success CONNACK tells the client of the values the
/// broker uses in place of its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ConnackValues {
    /// The Session Expiry Interval (0x11), bounded by
    /// `persistent_client_expiration`.
    pub(super) session_expiry: Option<u32>,
    /// The Server Keep Alive (0x13), set by `max_keepalive`.
    pub(super) server_keep_alive: Option<u16>,
}

impl PeerCold {
    /// The decision to close the connection, by `facts`, and what is decided:
    /// the only place that latches one. The first decision stays. An end of
    /// the peer's input that waits (`input_end`) came before a decision of
    /// the broker and gives its facts, but to a decision that says what
    /// becomes of the session and its Will (`says_intent`): the client's
    /// DISCONNECT, read before that end, or a policy reload. `facts` is read
    /// for a decision that takes its own only: a clock that fails ends nothing
    /// that is decided.
    pub(super) fn decide_close(
        &mut self,
        says_intent: bool,
        facts: impl FnOnce() -> Result<CloseFacts, Failure>,
    ) -> Result<CloseFacts, Failure> {
        if let Some(ending) = self.ending {
            return Ok(ending.facts);
        }
        let facts = match self.input_end.take().filter(|_| !says_intent) {
            Some(end) => end,
            None => facts()?,
        };
        self.ending = Some(Ending {
            facts,
            stage: EndStage::Decided,
        });
        Ok(facts)
    }

    /// The facts of the decision to close, once taken.
    #[inline]
    pub(super) fn closing(&self) -> Option<CloseFacts> {
        self.ending.map(|ending| ending.facts)
    }

    /// The target of the closing flush, while it lasts.
    #[inline]
    pub(super) fn flush_target(&self) -> Option<u64> {
        match self.ending?.stage {
            EndStage::Flushes(target) => Some(target),
            EndStage::Decided | EndStage::Retires => None,
        }
    }

    /// The closing flush goes to `target`, a later one than before if it had
    /// begun. A connection that retires has nothing more to flush.
    pub(super) fn flush_to(&mut self, target: u64) {
        if let Some(ending) = &mut self.ending
            && !matches!(ending.stage, EndStage::Retires)
        {
            ending.stage = EndStage::Flushes(target);
        }
    }

    /// Whether the retirement has begun.
    #[inline]
    pub(super) fn retires(&self) -> bool {
        self.ending
            .is_some_and(|ending| matches!(ending.stage, EndStage::Retires))
    }

    /// The retirement of the connection, whose close is decided, begins.
    pub(super) fn retire(&mut self) {
        self.ending.as_mut().expect("a decided close").stage = EndStage::Retires;
    }

    /// When `takeover_look` ends, a gap of the broker counted
    /// (`gaps::judged_at`).
    #[inline]
    pub(super) fn takes_over_at(&self) -> Option<Instant> {
        let until = self.takeover_look?;
        let since = until.checked_sub(READ_DEFER_STEP).unwrap_or(until);
        Some(crate::gaps::judged_at(since, until))
    }

    /// Nothing of the cold part is owed: the end's reserved facts
    /// (`input_end`) included, which a collection during the end's drain
    /// (the last credit wait cleared there) would otherwise free before
    /// they are latched.
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.opened_by_foreign.is_none()
            && self.input_end.is_none()
            && self.ending.is_none()
            && self.held_packet.is_none()
            && !self.authenticating
            && self.capacity_wait.is_none()
            && self.requests.is_none()
            && self.deferred_publish.is_none()
            && self.behind.is_empty()
            && self.write_failure.is_none()
            && self.end_wait.is_none()
            && self.not_taken == [0; 3]
            && self.blocked_output.is_none()
            && self.assigned_client_id.is_none()
            && self.connack_values.is_none()
            && !self.takeover_begun
            && self.takeover_look.is_none()
    }

    #[inline]
    pub(super) fn state_active(&self) -> bool {
        self.ending.is_some()
            || self.held_packet.is_some()
            || self.deferred_publish.is_some()
            || !self.behind.is_empty()
            || self.write_failure.is_some()
            || self.end_wait.as_ref().is_some_and(|w| w.since.is_some())
            || self.requests.is_some()
            || self.blocked_output.is_some()
    }

    #[inline]
    pub(super) fn needs_poll(&self) -> bool {
        self.state_active() || self.capacity_wait.is_some()
    }

    /// A packet that came before the end of the input waits in the
    /// connection.
    pub(super) fn holds_packets(&self) -> bool {
        self.deferred_publish.is_some()
            || !self.behind.is_empty()
            || self.held_packet.is_some()
            || self.requests.is_some()
    }

    /// Nothing in the connection holds its end, which waits: only the core's
    /// line may, but for what its transport has read since. Whether the line
    /// does is asked of the line (`Runtime::rests_in_line`).
    pub(super) fn may_rest_in_line(&self) -> bool {
        self.end_wait
            .as_ref()
            .is_some_and(|wait| wait.since.is_some())
            && (self.retires()
                || self.deferred_publish.is_none()
                    && self.requests.is_none()
                    && self.write_failure.is_none()
                    && self.blocked_output.is_none())
    }

    /// The limit of its end was reached: the end waits for nothing more, a
    /// blocked output included.
    pub(super) fn end_overdue(&self) -> bool {
        self.end_wait
            .as_ref()
            .is_some_and(|wait| wait.since.is_none())
    }

    /// Counts a publication that is not taken.
    pub(super) fn note_not_taken(&mut self, first: u8) {
        if first >> 4 == 3
            && let Some(count) = self.not_taken.get_mut(usize::from((first >> 1) & 3))
        {
            *count = count.saturating_add(1);
        }
    }

    /// Whether a packet of first byte `first`, read before the end of the
    /// input, is given up in its turn: any request for new work once the
    /// limit of the wait was reached, and a publication at QoS 1 or 2 once an
    /// earlier one was given up. None is then taken out of its order.
    pub(super) fn gives_up(&self, first: u8) -> bool {
        let [_, qos1, qos2] = self.not_taken;
        self.end_wait.is_some()
            && (business_header(first) && self.end_overdue()
                || first >> 4 == 3 && first & 0x06 != 0 && (qos1 | qos2) != 0)
    }

    /// Gives up the publication that waits for a place of its window.
    pub(super) fn give_up_deferred(&mut self) {
        if let Some(deferred) = self.deferred_publish.take()
            && let InboundPacket::Publish { qos, .. } = &deferred.packet
        {
            self.note_not_taken((3 << 4) | ((*qos as u8) << 1));
        }
    }

    /// Gives up the requests for new work that wait in the connection. What
    /// else its client sent, its DISCONNECT included, is read to its end.
    pub(super) fn give_up_waiting(&mut self) {
        self.give_up_deferred();
        self.requests = None;
        for packet in std::mem::take(&mut self.behind).into_packets() {
            if business_header(packet.0) {
                self.note_not_taken(packet.0);
            } else {
                self.behind.keep(packet).expect("it had room before");
            }
        }
        if let Some((first, ..)) = self.held_packet
            && business_header(first)
        {
            self.held_packet = None;
            self.note_not_taken(first);
        }
    }
}

/// Compact per-connection state (~96 bytes in release vs 944 bytes previously).
/// Rare fields live in `cold`, and QoS 1/2 receive windows live in `receiving`.
pub(super) struct Peer {
    pub(super) io: net::Connection,
    /// The instant from which its CONNECT is waited for, in nanoseconds since
    /// `Runtime::started`: the acceptance, or the end of its TLS handshake,
    /// `u64::MAX` until then (`Runtime::authenticated`).
    pub(super) created_ns: u64,
    /// The instant the coordinator took its CONNECT, never before
    /// `created_ns`, in nanoseconds since `Runtime::started`; `u64::MAX`
    /// until then (`Peer::connect_since`).
    pub(super) connect_taken_ns: u64,
    pub(super) last_packet_ns: u64,
    pub(super) ingress: u64,
    pub(super) arrived: Arrived,
    pub(super) opened_by_seq: u64,
    pub(super) session: Option<SessionId>,
    pub(super) receiving: Option<Box<crate::receiving::Window>>,
    pub(super) cold: Option<Box<PeerCold>>,
    pub(super) connect_expiry: SessionExpiry,
    pub(super) max_packet: u32,
    pub(super) receive_maximum: u16,
    /// The exchanges that the client may have open (`Applied::window`).
    pub(super) window: u16,
    pub(super) keep_alive: u16,
    pub(super) version: Option<Version>,
    /// A Mosquitto bridge that says so (`codec::of_a_bridge`).
    pub(super) bridge: bool,
    /// Its session is open.
    pub(super) connected: bool,
    /// Its CONNECT was taken, and its CONNACK has not gone to the output.
    pub(super) pending: bool,
    pub(super) will_managed: bool,
    pub(super) has_opened_by: bool,
    /// Active since its queues were last shrunk with a queue above its
    /// idle capacity or a receive window: they are shrunk once it has been
    /// idle long enough (`PeerDeadline::IdleShrink`).
    pub(super) shrink_listed: bool,
    /// The kinds of deadline with an entry in `Runtime::peer_deadlines`.
    pub(super) armed: u8,
    /// An entry of `Runtime::peer_deadlines` fired: the next visit runs
    /// the connection's checks.
    pub(super) deadline_due: bool,
    /// A deadline charged to the peer (Keep Alive, or the CONNECT deadline
    /// before the take) past its instant, deferred to read what the peer
    /// sent (`Runtime::peer_deadline_check`). Kept here rather than in
    /// `cold`: a cold part allocated for a deferral would stay until
    /// something cleared it, and a peer with one leaves the fast paths
    /// that require none.
    pub(super) read_deferred: ReadDeferral,
    /// The last visit that found the connection active, in nanoseconds
    /// since `Runtime::started`.
    pub(super) active_ns: u64,
    /// The instant of the entry of each kind `armed`, in nanoseconds since
    /// `Runtime::started`.
    pub(super) held: [u64; PeerDeadline::ALL.len()],
    /// The last frame recorded for the connection in `Runtime::frames`.
    pub(super) last_frame: FrameLink,
    /// Whether its output was ever given a live QoS 0 message, which none of
    /// these records (`Runtime::frames_of`).
    pub(super) live_given: bool,
    /// The listener that accepted the connection.
    pub(super) listener: ListenerId,
    /// The address the connection came from (the per-source bound of
    /// pending password checks, and the records of its refusal).
    pub(super) source: Option<SocketAddr>,
    /// The principal its CONNECT established (`connect_authorize`).
    pub(super) auth: security::PeerAuth,
    /// As the packets read so far leave them: those kept behind a publication
    /// (`PeerCold::behind`) have changed none yet.
    pub(super) aliases: TopicAliases,
}

/// `at` in nanoseconds since `started`.
#[inline]
pub(super) fn ns_since(started: Instant, at: Instant) -> u64 {
    u64::try_from(at.saturating_duration_since(started).as_nanos()).unwrap_or(u64::MAX)
}

/// `span` in nanoseconds.
#[inline]
pub(super) fn span_ns(span: Duration) -> u64 {
    u64::try_from(span.as_nanos()).unwrap_or(u64::MAX)
}

/// The packets kept behind a waiting publication, and their bytes: those of
/// one packet of the largest size. Some libraries of MQTT 3.1.1 send all that
/// they are given without waiting, so the bytes are the bound that counts;
/// that of the packets is for the small ones, which take 58 bytes beside them.
pub(super) const BEHIND_PACKETS: usize = 1_024;
pub(super) const BEHIND_BYTES: usize = net::MAX_PACKET_BYTES;

/// What `Runtime::take_up_decoded_prefix` did with a connection's decoded
/// prefix.
#[derive(Clone, Copy)]
pub(super) enum PrefixOutcome {
    /// Nothing in it decides the close.
    Nothing,
    /// Its deciding packet ended the connection (its refusal and flush, or
    /// the close itself).
    Read,
    /// Its decision is latched: that packet ended nothing yet.
    Latched(PrefixDecision),
}

/// The close the second phase of the expiry of CONNECTs past their budget
/// owes one of them (`Runtime::after_connect_expiry`): latched in the
/// first, performed then, after the inputs before a prefix's decision when
/// one decided it.
#[derive(Clone, Copy)]
pub(super) struct ConnectExpiry {
    pub(super) generation: ConnectionGeneration,
    pub(super) code: &'static str,
    pub(super) after_inputs: bool,
}

/// The close codes of the sink that the broker
/// decides for its own reason, not on a packet of the connection read
/// before: a delivery or a frame of the broker over the client's maximum
/// packet size, or one it cannot encode. What the connection's transport
/// decoded before comes first (`Runtime::close_decided`).
pub(super) fn broker_own_close(code: &str) -> bool {
    matches!(code, "outgoing_packet_limit" | "outgoing_encode_failed")
}

/// What the journal says of a SUBSCRIBE with a filter that its client may not
/// use, once for each.
pub(super) fn subscribe_denied(generation: ConnectionGeneration) -> serde_json::Value {
    json!({
        "connection": generation.get().to_string(),
        "details": {"stage": "subscribe", "reason": 0x87},
    })
}

impl Peer {
    /// Whether RETAIN 1 is written for its client. MQTT 3.1.1 has it on what a
    /// new subscription is given, `present`, and a bridge on all.
    pub(super) fn is_told_retain(&self, present: bool) -> bool {
        present
            || self.version == Some(Version::V5)
            || self.bridge
            || codec::legacy_live_retain_kept()
    }

    /// The publications that its transport decoded and the broker does not
    /// take, by QoS, once its close is decided: what waited in the
    /// connection, and what its lane still has.
    pub(super) fn not_taken(&mut self) -> [u32; 3] {
        let mut lane = VecDeque::new();
        if self.io.has_pending_incoming() {
            let _ = self.io.drain_incoming(&mut lane, net::INPUT_SLOTS + 1);
        }
        if self.cold.is_none() && lane.is_empty() {
            return [0; 3];
        }
        let cold = self.cold_mut();
        cold.give_up_waiting();
        for incoming in lane {
            if let net::Incoming::Packet { first, .. } = incoming {
                cold.note_not_taken(first);
            }
        }
        cold.not_taken
    }

    /// Whether its packets wait for room in its output: neither when its
    /// transport failed nor past the limit of its end.
    pub(super) fn output_awaited(&self) -> bool {
        self.io.terminal_reason().is_none()
            && !self.cold.as_deref().is_some_and(PeerCold::end_overdue)
    }

    /// Whether only the end of its input may be left: nothing that came
    /// before it is known to wait in the connection.
    pub(super) fn may_reach_end(&self) -> bool {
        self.io.input_ended() && !self.cold.as_deref().is_some_and(PeerCold::holds_packets)
    }

    /// The packets behind its CONNECT wait: its session is being opened,
    /// or its password checked.
    pub(super) fn input_held(&self) -> bool {
        self.pending || self.cold.as_deref().is_some_and(|c| c.authenticating)
    }

    #[inline]
    pub(super) fn cold_mut(&mut self) -> &mut PeerCold {
        self.cold.get_or_insert_with(Default::default)
    }

    #[inline]
    pub(super) fn gc_cold(&mut self) {
        if self.cold.as_ref().is_some_and(|c| c.is_empty()) {
            self.cold = None;
        }
    }

    #[inline]
    pub(super) fn max_packet_bytes(&self) -> usize {
        self.max_packet as usize
    }

    /// Puts a DISCONNECT with `reason` in the output, for an MQTT 5 client only:
    /// MQTT 3.1.1 has no such packet. Whether the output took it.
    #[cold]
    #[inline(never)]
    pub(super) fn tell_disconnect(&self, reason: u8) -> bool {
        if self.version == Some(Version::V311) {
            return false;
        }
        self.tell_last(codec::disconnect_reason(reason), self.max_packet_bytes())
    }

    /// Puts in the output the last frame that the client is told, a refusal or a
    /// DISCONNECT, if it takes a packet of that size. Whether the output took it.
    #[cold]
    #[inline(never)]
    pub(super) fn tell_last(&self, bytes: impl Into<net::FrameBytes>, most: usize) -> bool {
        let bytes = bytes.into();
        #[cfg(feature = "mutants")]
        let most = if crate::mutant::refusal_unbounded() {
            usize::MAX
        } else {
            most
        };
        bytes.len() <= most
            && (self.io)
                .try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes,
                    payload: None,
                    report: net::WriteReport::Complete,
                    live: None,
                })
                .is_ok()
    }

    /// Its session is open and its CONNACK has gone to the output.
    #[inline]
    pub(super) fn served(&self) -> bool {
        self.connected && !self.pending
    }

    #[inline]
    pub(super) fn created_instant(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.created_ns)
    }

    /// Whether the coordinator has taken its CONNECT.
    #[inline]
    pub(super) fn connect_taken(&self) -> bool {
        self.connect_taken_ns != u64::MAX
    }

    /// The instant the CONNECT deadline runs from: the acceptance until
    /// the coordinator takes the CONNECT, then the take. The peer meets its
    /// part when its CONNECT is received within the deadline of the
    /// acceptance; what the broker does for a CONNECT it has taken (the
    /// password check, a hold for a policy reload, the session open) has
    /// the same duration from the take.
    #[inline]
    pub(super) fn connect_since(&self, started: Instant) -> Instant {
        let since = if self.connect_taken() {
            self.connect_taken_ns
        } else {
            self.created_ns
        };
        started + Duration::from_nanos(since)
    }

    #[inline]
    pub(super) fn last_packet_instant(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.last_packet_ns)
    }

    /// The last packet the transport received, or the last the core took
    /// for a transport that reported none: Keep Alive runs from it.
    #[inline]
    pub(super) fn last_heard_or_packet(&self, started: Instant) -> Instant {
        self.io
            .last_heard()
            .unwrap_or_else(|| self.last_packet_instant(started))
    }

    /// Whether a deadline charged to the peer (Keep Alive, or the CONNECT
    /// deadline before the take), past its instant counted from `basis`,
    /// may still wait at `now` for the transport to read what the peer
    /// sent: for `READ_DEFER_GRACE` from the first deferral past that
    /// deadline, not from the deadline. A packet heard since moves a Keep
    /// Alive `basis` and starts a new grace at the next deadline it misses.
    ///
    /// The deadline is judged again one `READ_DEFER_STEP` later, and at the
    /// end of the grace at the latest (`read_deferred_at`); past the grace,
    /// a deferral (a packet recorded meanwhile) waits one step. The instant
    /// is later than `now` and never moves earlier: the coordinator's wait
    /// ends there, not at once.
    ///
    /// The grace starts when the broker reads. While it leaves unread what the
    /// peer sent, it has no end, and `keep_alive_waits` judges the deadline. The
    /// standard counts from the last packet that the server receives
    /// (MQTT-3.1.2-22). One that the broker holds and has not read, in the
    /// socket or in the transport, is received.
    ///
    /// The first deferral's instant is read from the clock when it is
    /// recorded, not taken from `now`: the pass read `now` before the
    /// process may have stopped, and a grace counted from it could be spent
    /// before the broker runs again to read. Whether the deferral is within
    /// the grace is judged at `now`, the instant the pass read what it saw.
    pub(super) fn read_grace(&mut self, basis: Instant, now: Instant, started: Instant) -> bool {
        let (basis, now) = (ns_since(started, basis), ns_since(started, now));
        self.read_deferred
            .read_grace(basis, now, || ns_since(started, crate::mono::now()))
    }

    /// Whether Keep Alive, running from `basis` and past its instant at `now`,
    /// waits: for the transport to read (`read_grace`), or, while this one leaves
    /// unread what waits in its socket, for what the system says of that
    /// (`Connection::judge_unread`). `mark` is the `heard_mark` read before.
    pub(super) fn keep_alive_waits(
        &mut self,
        basis: Instant,
        mark: u64,
        now: Instant,
        started: Instant,
    ) -> bool {
        let unread = self.io.leaves_unread();
        let mut asked = self.read_deferred.asks();
        if self
            .read_deferred
            .stale_ask(unread, || ns_since(started, basis))
        {
            self.io.ask_no_more();
            self.read_deferred = ReadDeferral::NONE;
            asked = false;
            if (self.keep_alive_at(basis, started)).is_some_and(|at| now < at) {
                return true;
            }
        }
        if !self.io.may_have_heard_since(mark) {
            return false;
        }
        if !unread {
            return self.read_grace(basis, now, started) || self.io.heard_mark() != mark;
        }
        let span = Duration::from_millis(keep_alive_ms(self.keep_alive));
        let (after, asks) = match self.io.judge_unread(span, asked) {
            None => {
                // Read meanwhile: its clock starts again with these bytes.
                self.read_deferred = ReadDeferral::NONE;
                return self.io.heard_mark() != mark;
            }
            Some(net::JudgedAgain::After(after)) => (after, false),
            Some(net::JudgedAgain::Asked(after)) => (after, true),
        };
        let from = ns_since(started, now.max(crate::mono::now()));
        self.read_deferred =
            ReadDeferral::after_read(ns_since(started, basis), from, span_ns(after), asks);
        true
    }

    /// The instant a deadline charged to the peer, counted from `basis`
    /// and first due at `fire`, is judged: `fire`, or the instant it is
    /// judged again while a deferral of it waits for the transport to read
    /// (`read_grace`), when later.
    #[inline]
    pub(super) fn read_deferred_at(
        &self,
        basis: Instant,
        fire: Instant,
        started: Instant,
    ) -> Instant {
        let deferral = self.read_deferred;
        let recheck = started + Duration::from_nanos(deferral.recheck);
        deferral.judgment(|| ns_since(started, basis), fire, recheck)
    }

    /// Whether its TLS handshake is not over (`Runtime::authenticated`).
    #[inline]
    pub(super) fn is_arriving(&self) -> bool {
        self.created_ns == u64::MAX
    }

    /// The instant the CONNECT deadline of `span` is judged at: strict
    /// from `connect_since`, and, while the peer's part is deferred, at the
    /// deferral's next judgment. The index arms it at this instant
    /// (`peer_deadlines::deadline_of`) and the check decides on it
    /// (`Runtime::peer_deadline_check`). Once a takeover began for the
    /// taken CONNECT, which only happens inside its budget, the budget is
    /// extended once by the close-flush fallback the incumbent's close may
    /// take (`CLOSE_FLUSH_FALLBACK`): the broker's own wait is not charged
    /// to the successor. `None` when not representable.
    #[inline]
    pub(super) fn connect_at(&self, started: Instant, span: Duration) -> Option<Instant> {
        let taken = self.connect_taken();
        let span = times::connect_span(span, self.is_arriving(), taken, || {
            self.cold.as_deref().is_some_and(|cold| cold.takeover_begun)
        })?;
        if taken {
            return peer_deadlines::end_instant(self.connect_since(started), span, true);
        }
        let since = self.connect_since(started);
        let fire = peer_deadlines::fire_instant(since, span, true)?;
        let at = self.read_deferred_at(self.created_instant(started), fire, started);
        Some(crate::gaps::judged_at(since, at))
    }

    /// The instant Keep Alive, running from `basis` (the last packet heard
    /// or taken), is judged at: strict, and, while it is deferred, at the
    /// deferral's next judgment. The index arms it at this instant and the
    /// check decides on it. `None` without Keep Alive or when not
    /// representable.
    #[inline]
    pub(super) fn keep_alive_at(&self, basis: Instant, started: Instant) -> Option<Instant> {
        // A client that ended its input has nothing more to say.
        if self.keep_alive == 0
            || self
                .cold
                .as_deref()
                .is_some_and(|cold| cold.end_wait.is_some())
        {
            return None;
        }
        let fire = peer_deadlines::fire_instant(
            basis,
            Duration::from_millis(keep_alive_ms(self.keep_alive)),
            true,
        )?;
        let at = self.read_deferred_at(basis, fire, started);
        Some(crate::gaps::judged_at(basis, at))
    }

    /// Whether the queues of this connection are shrunk once it has been
    /// idle long enough: active since they were last shrunk, established
    /// and plain.
    #[inline]
    pub(super) fn shrink_eligible(&self) -> bool {
        self.shrink_listed && self.connected && !self.pending && self.cold.is_none()
    }

    /// Since when this connection is idle, on the coordinator's clock:
    /// its last active visit (every packet heard makes the next visit
    /// active) or the last packet the core took, the later.
    #[inline]
    pub(super) fn idle_since(&self, started: Instant) -> Instant {
        started + Duration::from_nanos(self.active_ns.max(self.last_packet_ns))
    }

    #[inline]
    pub(super) fn opened_by(
        &self,
        origin: (StoreIncarnation, RunEpoch, LogicalOwnerId),
    ) -> Option<OperationId> {
        if !self.has_opened_by {
            return None;
        }
        if let Some(foreign) = self.cold.as_ref().and_then(|c| c.opened_by_foreign) {
            return Some(foreign);
        }
        Some(OperationId::new(
            origin.0,
            origin.1,
            origin.2,
            OperationSeq::new(self.opened_by_seq),
        ))
    }

    #[inline]
    pub(super) fn set_opened_by(
        &mut self,
        id: OperationId,
        origin: (StoreIncarnation, RunEpoch, LogicalOwnerId),
    ) {
        self.has_opened_by = true;
        if (id.incarnation(), id.epoch(), id.owner()) == origin {
            self.opened_by_seq = id.sequence().get();
            if let Some(c) = self.cold.as_mut() {
                c.opened_by_foreign = None;
            }
        } else {
            self.cold_mut().opened_by_foreign = Some(id);
        }
    }

    /// The close is decided with `code` at `decided`, in place of the decision
    /// taken if there is one: how far the end is stays (tests that place the
    /// decision in time).
    #[cfg(test)]
    pub(super) fn decide_close_for_test(&mut self, code: &'static str, decided: Instant) {
        let facts = CloseFacts {
            code,
            decided,
            observed_at: 0,
            expiry: None,
            will: None,
        };
        let cold = self.cold_mut();
        let stage = cold.ending.map_or(EndStage::Decided, |ending| ending.stage);
        cold.ending = Some(Ending { facts, stage });
    }

    /// The code and the instant of the decision to close, once taken.
    #[inline]
    pub(super) fn closing(&self) -> Option<(&'static str, Instant)> {
        self.cold
            .as_ref()
            .and_then(|c| c.closing())
            .map(|facts| (facts.code, facts.decided))
    }

    /// A closing reply is in the output: the close is decided, whole, here. Its
    /// facts are latched (those of the end of the peer's input if that came
    /// first: `PeerCold::input_end`), unless a decision came before, and the
    /// flush that retires the connection is armed. No packet is read any more.
    /// What the coordinator holds of the connection is let go in the same step
    /// (`Runtime::settle_closing`).
    pub(super) fn set_closing(
        &mut self,
        code: &'static str,
        clock: &BrokerClock,
    ) -> Result<(), Failure> {
        let (target, _) = self.io.arm_flush();
        self.io.mark_closing();
        let cold = self.cold_mut();
        cold.decide_close(false, || CloseFacts::now(code, clock))?;
        cold.flush_to(target);
        Ok(())
    }

    #[inline]
    pub(super) fn retire_code(&self) -> Option<&'static str> {
        let cold = self.cold.as_ref().filter(|c| c.retires())?;
        cold.closing().map(|facts| facts.code)
    }

    #[inline]
    pub(super) fn blocked_output(&self) -> Option<EffectId> {
        self.cold.as_ref().and_then(|c| c.blocked_output)
    }

    #[inline]
    pub(super) fn deferred_publish(&self) -> Option<&DeferredPublish> {
        self.cold.as_ref().and_then(|c| c.deferred_publish.as_ref())
    }

    #[inline]
    #[cfg(test)]
    pub(super) fn held_packet(&self) -> Option<&(u8, net::FrameBytes, net::FrameObservation)> {
        self.cold.as_ref().and_then(|c| c.held_packet.as_ref())
    }

    #[inline]
    pub(super) fn receiving_mut(&mut self) -> &mut crate::receiving::Window {
        let window = self.window;
        self.receiving
            .get_or_insert_with(|| Box::new(crate::receiving::Window::new(window)))
    }

    #[inline]
    pub(super) fn receiving_can_complete(
        &self,
        id: u16,
        serial: Option<u64>,
        terminal: Terminal,
    ) -> bool {
        self.receiving
            .as_ref()
            .is_some_and(|w| w.can_complete_frame(id, serial, terminal))
    }

    #[inline]
    pub(super) fn receiving_complete(
        &mut self,
        id: u16,
        serial: Option<u64>,
        terminal: Terminal,
    ) -> bool {
        self.receiving
            .as_mut()
            .is_some_and(|w| w.complete_frame(id, serial, terminal))
    }

    #[inline]
    pub(super) fn receiving_contains(&self, id: u16) -> bool {
        self.receiving.as_ref().is_some_and(|w| w.contains(id))
    }

    #[cfg(test)]
    pub(super) fn receiving_serial(&self, id: u16) -> Option<u64> {
        self.receiving.as_ref().and_then(|w| w.serial(id))
    }

    /// Whether this packet goes ahead of the publication that waits for a
    /// slot. The acknowledgement of a delivery does, and a PINGREQ: no other
    /// packet of the client changes what they mean, and one that waited would
    /// hold the deliveries to a client that also publishes. So does the PUBREL
    /// of another exchange, which frees its slot, and commutes with every
    /// packet but the PUBLISH of its own identifier. Everything else keeps its
    /// place in the stream. A packet kept behind that ends the connection is
    /// decided before any can pass (`Runtime::blocking_decision`).
    pub(super) fn overtakes_deferred(&self, first: u8, body: &[u8]) -> bool {
        if first >> 4 != 6 {
            return may_overtake(first);
        }
        if body.len() < 2 {
            return false;
        }
        let Some(cold) = self.cold.as_deref() else {
            return true;
        };
        let id = u16::from_be_bytes([body[0], body[1]]);
        let waiting = cold
            .deferred_publish
            .as_ref()
            .and_then(|deferred| match &deferred.packet {
                InboundPacket::Publish { packet_id, .. } => packet_id.map(|id| id.get()),
                _ => None,
            });
        waiting != Some(id)
            // A PUBREL of identifier 0 is refused at once.
            && (id == 0 || !cold.behind.publishes(id))
    }

    /// The retained head cannot be examined again until a receive credit
    /// returns. What goes ahead can still pass a completely full prefix.
    pub(super) fn lookahead_blocked(&self) -> bool {
        self.cold.as_deref().is_some_and(|cold| {
            cold.deferred_publish.is_some()
                && cold.held_packet.as_ref().is_some_and(|(first, body, _)| {
                    !cold.behind.has_room(body.len()) && !self.overtakes_deferred(*first, body)
                })
        })
    }

    /// Keeps a packet behind the waiting publication, or hands it back
    /// when the bound is reached: it then stays the held packet and the
    /// rest stays with the transport.
    pub(super) fn keep_behind(&mut self, packet: behind::Packet) -> Result<(), behind::Packet> {
        self.cold_mut().behind.keep(packet)
    }

    #[inline]
    pub(super) fn submitted_output(&mut self, effect: EffectId) -> bool {
        if let Some(cold) = self.cold.as_mut()
            && cold.blocked_output == Some(effect)
        {
            cold.blocked_output = None;
            self.gc_cold();
            return true;
        }
        false
    }

    #[inline]
    pub(super) fn needs_poll(&self) -> bool {
        // One that waits for its TLS handshake says so when it is over.
        self.pending
            || (!self.connected && !self.is_arriving())
            || self.cold.as_ref().is_some_and(|c| c.needs_poll())
    }
}

/// Whether a packet of this type may go ahead of a publication that waits for a
/// slot (`Peer::overtakes_deferred`): an acknowledgement or a PINGREQ.
pub(super) const fn may_overtake(first: u8) -> bool {
    matches!(first >> 4, 4..=7 | 12)
}

/// A SUBSCRIBE or UNSUBSCRIBE served as several requests of the core, in
/// order, and acknowledged once (codec `Packet::Requests`). No other packet
/// of its connection is taken while it lasts.
pub(super) struct Requests {
    /// What the core has not been given yet, read from `body`.
    pub(super) left: codec::FilterRequests,
    /// The packet, as it came.
    pub(super) body: net::FrameBytes,
    /// Its bytes in the room (`arrived`).
    pub(super) length: u32,
    /// The codes of the filters served so far, in order, as this protocol
    /// version writes them.
    pub(super) codes: Vec<u8>,
    /// A unit request is with the core and its answer has not come back.
    pub(super) awaiting: bool,
    /// The journal says that this client may not use one of the filters.
    pub(super) denied: bool,
}
/// A publication that found no place in the window of its connection. It waits
/// for the answers of the earlier ones as long as they take: the store ends
/// them, and the time of a write bounds their way out.
pub(super) struct DeferredPublish {
    pub(super) packet: InboundPacket,
    pub(super) ingress_order: u64,
}

/// Dense slab storage for live `Peer` records indexed by a compact
/// `SegmentedMap<ConnectionGeneration, u32>`, so empty hash slots cost 16 B instead
/// of `size_of::<Peer>()`.
#[derive(Default)]
pub(super) struct PeerTable {
    pub(super) entries: Vec<Option<(ConnectionGeneration, Peer)>>,
    pub(super) free: Vec<u32>,
    pub(super) index: SegmentedMap<ConnectionGeneration, u32>,
    /// The row found last (`row_of`).
    pub(super) last: std::cell::Cell<usize>,
    pub(super) len: usize,
}

impl Outputs for PeerTable {
    fn progress(&self, connection: ConnectionKey) -> Option<net::OutputProgress> {
        let peer = self.get(&connection.generation)?;
        Some(peer.io.output_progress())
    }

    fn live_gone(
        &self,
        connection: ConnectionKey,
        line: Line,
    ) -> Option<mqttiumd_contract::live::OutputMark> {
        Some(self.get(&connection.generation)?.io.live_gone(line))
    }

    fn try_again(&self, connection: ConnectionKey) {
        if let Some(peer) = self.get(&connection.generation) {
            peer.io.try_output();
        }
    }

    fn end(&self, connection: ConnectionKey, queued: u64, taken: u64) {
        if let Some(peer) = self.get(&connection.generation) {
            peer.io.end_for_room(queued, taken);
        }
    }

    fn give_up_waiting(&self, connection: ConnectionGeneration) -> u64 {
        let peer = self.get(&connection);
        peer.map_or(0, |peer| peer.io.judge_exchanges(|_| false))
    }
}

impl PeerTable {
    pub(super) fn new(connections: usize) -> Self {
        Self {
            entries: Vec::new(),
            free: Vec::new(),
            index: SegmentedMap::with_limit(connections),
            last: std::cell::Cell::new(0),
            len: 0,
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The row of `key`: mostly the one found last, for what is done for a
    /// connection looks it up many times in a row. A row says whose it is.
    #[inline]
    pub(super) fn row_of(&self, key: &ConnectionGeneration) -> Option<usize> {
        let last = self.last.get();
        match self.entries.get(last) {
            Some(Some((held, _))) if held == key => Some(last),
            _ => self.look_up(key),
        }
    }

    #[inline(never)]
    pub(super) fn look_up(&self, key: &ConnectionGeneration) -> Option<usize> {
        let row = *self.index.get(key)? as usize;
        self.last.set(row);
        Some(row)
    }

    #[inline]
    pub(super) fn contains_key(&self, key: &ConnectionGeneration) -> bool {
        self.row_of(key).is_some()
    }

    #[inline]
    pub(super) fn get(&self, key: &ConnectionGeneration) -> Option<&Peer> {
        self.entries[self.row_of(key)?].as_ref().map(|(_, p)| p)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, key: &ConnectionGeneration) -> Option<&mut Peer> {
        let row = self.row_of(key)?;
        self.entries[row].as_mut().map(|(_, p)| p)
    }

    /// The row of `key` in the table, for `heard_at_row`.
    #[inline]
    pub(super) fn row(&self, key: &ConnectionGeneration) -> Option<u32> {
        self.row_of(key).map(|row| row as u32)
    }

    /// What the transport of `key` has heard (`net::Connection::heard_mark`),
    /// read at its `row` without the index: `None` when the row holds
    /// another connection or none.
    #[inline]
    pub(super) fn heard_at_row(&self, row: u32, key: ConnectionGeneration) -> Option<u64> {
        match self.entries.get(row as usize) {
            Some(Some((held, peer))) if *held == key => Some(peer.io.heard_mark()),
            _ => None,
        }
    }

    pub(super) fn insert(&mut self, key: ConnectionGeneration, peer: Peer) -> Option<Peer> {
        if let Some(&slot) = self.index.get(&key) {
            return self.entries[slot as usize]
                .replace((key, peer))
                .map(|(_, old)| old);
        }
        let slot = if let Some(free) = self.free.pop() {
            self.entries[free as usize] = Some((key, peer));
            free
        } else {
            let slot = self.entries.len() as u32;
            self.entries.push(Some((key, peer)));
            slot
        };
        self.index.insert(key, slot);
        self.len += 1;
        None
    }

    pub(super) fn remove(&mut self, key: &ConnectionGeneration) -> Option<Peer> {
        let slot = self.index.remove(key)?;
        let (_, removed) = self.entries[slot as usize].take()?;
        self.len -= 1;
        if self.len == 0 {
            self.entries.clear();
            self.free.clear();
        } else {
            self.free.push(slot);
        }
        Some(removed)
    }

    #[inline]
    pub(super) fn keys(&self) -> impl Iterator<Item = &ConnectionGeneration> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, _)| k))
    }

    #[inline]
    pub(super) fn values(&self) -> impl Iterator<Item = &Peer> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(_, p)| p))
    }

    #[inline]
    pub(super) fn iter(&self) -> impl Iterator<Item = (&ConnectionGeneration, &Peer)> + '_ {
        self.entries
            .iter()
            .filter_map(|slot| slot.as_ref().map(|(k, p)| (k, p)))
    }

    #[allow(dead_code)]
    #[inline]
    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut Peer> + '_ {
        self.entries
            .iter_mut()
            .filter_map(|slot| slot.as_mut().map(|(_, p)| p))
    }
}

/// The aliases of a connection, which is looked up if they are asked for.
pub(super) struct AliasesOf<'a>(
    pub(super) &'a mut PeerTable,
    pub(super) ConnectionGeneration,
);

impl Aliases for AliasesOf<'_> {
    fn table(&mut self) -> Option<&mut TopicAliases> {
        self.0.get_mut(&self.1).map(|peer| &mut peer.aliases)
    }
}

impl std::ops::Index<&ConnectionGeneration> for PeerTable {
    type Output = Peer;

    #[inline]
    fn index(&self, key: &ConnectionGeneration) -> &Self::Output {
        self.get(key).expect("peer generation present")
    }
}

impl std::ops::IndexMut<&ConnectionGeneration> for PeerTable {
    #[inline]
    fn index_mut(&mut self, key: &ConnectionGeneration) -> &mut Self::Output {
        self.get_mut(key).expect("peer generation present")
    }
}

/// The connections with input or work left (`Runtime::pending_peers`): a
/// dense list, with the place of each in an index. A walk visits the
/// connections listed and nothing else, where a flat table visits every
/// place it grew to while many connections were pending at once (a burst
/// of accepts), at every pass after.
#[derive(Default)]
pub(super) struct PendingPeers {
    pub(super) listed: Vec<ConnectionGeneration>,
    pub(super) places: SegmentedMap<ConnectionGeneration, u32>,
}

impl PendingPeers {
    pub(super) fn new(connections: usize) -> Self {
        Self {
            listed: Vec::new(),
            places: SegmentedMap::with_limit(connections),
        }
    }

    /// The connections listed (tests).
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.listed.len()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.listed.is_empty()
    }

    /// Lists `generation`; `false` when it already was.
    #[inline]
    pub(super) fn insert(&mut self, generation: ConnectionGeneration) -> bool {
        if self.places.contains_key(&generation) {
            return false;
        }
        self.places.insert(generation, self.listed.len() as u32);
        self.listed.push(generation);
        true
    }

    /// Takes `generation` off the list; `false` when it was not listed.
    /// The last connection listed takes its place.
    #[inline]
    pub(super) fn remove(&mut self, generation: &ConnectionGeneration) -> bool {
        let Some(place) = self.places.remove(generation) else {
            return false;
        };
        self.listed.swap_remove(place as usize);
        if let Some(moved) = self.listed.get(place as usize)
            && let Some(moved_place) = self.places.get_mut(moved)
        {
            *moved_place = place;
        }
        true
    }

    /// The connections listed, in no order.
    #[inline]
    pub(super) fn iter(&self) -> std::slice::Iter<'_, ConnectionGeneration> {
        self.listed.iter()
    }

    /// The places a walk visits: one per connection listed (tests).
    #[cfg(test)]
    pub(super) fn slots(&self) -> usize {
        self.listed.len()
    }
}

impl std::fmt::Debug for PendingPeers {
    /// The connections listed, in order of generation: two lists of the
    /// same connections read the same.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut listed = self.listed.clone();
        listed.sort_unstable();
        f.debug_set().entries(listed).finish()
    }
}

impl IntoIterator for PeerTable {
    type Item = (ConnectionGeneration, Peer);
    type IntoIter = std::iter::Flatten<std::vec::IntoIter<Option<(ConnectionGeneration, Peer)>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter().flatten()
    }
}
