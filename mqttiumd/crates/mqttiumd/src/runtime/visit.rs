//! The visit of one connection: what its transport says, the packets that it
//! gives, in their order, and how it ends.
use super::*;
use net::DrainStatus;

/// The packets that a visit reads at most, acknowledgements included.
const PACKETS: usize = 256;
/// Those taken from the transport together.
const TOGETHER: usize = 32;

/// A pass over the connections, and the place in it of the one visited.
struct Pass {
    now: Instant,
    now_ns: u64,
    /// The packets other than acknowledgements that each visit reads, so that
    /// one publisher does not take the whole lane. The acknowledgements return
    /// credit: a subscriber of many publishers gives all of its own at once.
    most: usize,
    place: usize,
    /// The first visit that found no room in the ordinary lane.
    starved: Option<usize>,
}

impl Pass {
    fn starves(&mut self) {
        self.starved.get_or_insert(self.place);
    }
}

/// What a visit finds of a connection, before anything is done for it.
struct Found {
    active: bool,
    deadline_due: bool,
    checks_deadline: bool,
    retiring: Option<&'static str>,
    tls: bool,
    wire_progress: bool,
    written: bool,
    cold: bool,
}

/// How the transport of a connection ends, as its visit learns it. On TLS, the
/// end of the output may come before a DISCONNECT that was read: it waits for
/// the end of the input.
struct TransportEnd {
    tls: bool,
    code: Option<&'static str>,
    input_ended: bool,
}

/// What a visit reads of a connection. How it takes its packets does not change
/// while it lasts.
struct Input {
    /// A connection that was plain when its visit began gives them together, and
    /// its acknowledgements are not counted. Another gives them one by one.
    transport: Option<net::IncomingBatch>,
    /// Those taken and not read yet: they come before what the transport has.
    batch: VecDeque<net::Incoming>,
    /// The last ones that the transport had were taken together.
    given_out: bool,
    read: usize,
    /// Those of them that count for `Pass::most`.
    counted: usize,
    acknowledges: bool,
    /// Those answered with a frame, and the room of the output once asked.
    answers: usize,
    output_room: Option<usize>,
}

impl Input {
    /// Takes the next packets from the transport of `peer`, once none is left in
    /// `batch`, with `room` places in the ordinary lane.
    fn take(&mut self, peer: &Peer, room: usize, most: usize) -> DrainStatus {
        let Some(transport) = self.transport.as_mut() else {
            return if peer.io.has_pending_incoming() {
                peer.io.drain_incoming(&mut self.batch, 1)
            } else {
                DrainStatus::Empty
            };
        };
        let together = if self.acknowledges {
            TOGETHER
        } else {
            TOGETHER.min(most - self.counted)
        };
        transport.finish(&mut self.batch);
        let status = transport.take(
            &mut self.batch,
            together.min(room - 1).min(PACKETS - self.read),
        );
        self.given_out = status != DrainStatus::More;
        status
    }

    /// Whether all that the transport had is read. Asked first: a visit that
    /// lacks nothing is not one that found no room, nor has more to read.
    fn is_whole(&self) -> bool {
        self.given_out && self.batch.is_empty()
    }

    /// Whether the visit has read its share.
    fn is_spent(&self, most: usize) -> bool {
        match self.batch.front() {
            None => self.counted >= most || self.read >= PACKETS,
            Some(net::Incoming::Packet { first, .. }) => {
                self.counted >= most && !acknowledgement(*first)
            }
            Some(_) => false,
        }
    }

    fn count(&mut self, packet: Option<u8>) {
        self.read += 1;
        if self.transport.is_some() && packet.is_some_and(acknowledgement) {
            self.acknowledges = true;
        } else {
            self.counted += 1;
        }
    }
}

/// A PUBACK, PUBREC, PUBREL or PUBCOMP.
const fn acknowledgement(first: u8) -> bool {
    matches!(first >> 4, 4..=7)
}

/// Whether a visit reads further.
#[derive(PartialEq, Eq)]
enum Reading {
    GoesOn,
    /// What is left waits, or nothing more is to be read.
    Stops,
    /// The transport has no more to give for now.
    IsDone,
}

/// The oldest packet that a connection keeps.
enum Kept {
    None,
    /// It cannot be read yet, nor what came after it.
    Waits,
    Behind(behind::Packet),
    Held(behind::Packet),
}

impl Peer {
    /// Whether what it sent since is not read: it closes, or its SUBSCRIBE is
    /// served in parts.
    #[inline]
    fn reads_no_more(&self) -> bool {
        self.cold.as_deref().is_some_and(|cold| {
            #[cfg(feature = "mutants")]
            if cold.closing().is_some() && !self.connected && crate::mutant::refused_input_read() {
                return cold.requests.is_some();
            }
            cold.closing().is_some() || cold.requests.is_some()
        })
    }

    /// Takes the oldest packet that it keeps, to be read before what its
    /// transport has: with no publication that waits for its window, those
    /// behind it, then the held one. With `new_work_waits`, a request for new
    /// work stays where it is.
    fn take_kept(&mut self, new_work_waits: bool) -> Kept {
        let input_held = self.input_held();
        let Some(cold) = self.cold.as_deref_mut() else {
            return Kept::None;
        };
        if input_held && cold.held_packet.is_some() {
            return Kept::Waits;
        }
        let waits = |packet: &behind::Packet| new_work_waits && business_header(packet.0);
        let passes = cold.deferred_publish.is_some();
        let kept = if !passes && let Some(oldest) = cold.behind.front() {
            if waits(oldest) {
                return Kept::Waits;
            }
            cold.behind.pop_front().map_or(Kept::None, Kept::Behind)
        } else {
            if !passes && cold.held_packet.as_ref().is_some_and(waits) {
                return Kept::Waits;
            }
            cold.held_packet.take().map_or(Kept::None, Kept::Held)
        };
        if !matches!(kept, Kept::None) {
            self.gc_cold();
        }
        kept
    }
}

impl Runtime<'_> {
    pub(super) fn connections(&mut self) -> Result<(), Failure> {
        self.connections_at(crate::mono::now())
    }

    pub(super) fn connections_at(&mut self, now: Instant) -> Result<(), Failure> {
        self.pump_will_connects()?;
        let keys = self.take_visits(now);
        let mut pass = Pass {
            now,
            now_ns: self.elapsed_ns(now),
            most: if keys.len() > 16 {
                (512 / keys.len()).clamp(16, 32)
            } else {
                32
            },
            place: 0,
            starved: None,
        };
        let visited = keys
            .iter()
            .enumerate()
            .try_for_each(|(place, &generation)| {
                pass.place = place;
                self.visit(generation, &mut pass)
            });
        self.visits.over(keys, pass.starved);
        visited?;
        if !self.retiring.reap() {
            return Err(Failure::plain("socket_thread_panicked"));
        }
        Ok(())
    }

    #[inline]
    fn visit(&mut self, generation: ConnectionGeneration, pass: &mut Pass) -> Result<(), Failure> {
        self.peer_deadlines.touch(generation);
        let Some(found) = self.found(generation) else {
            self.visited_whole(generation);
            return Ok(());
        };
        if !found.active && !found.checks_deadline {
            // Whatever cleared its work since it was listed (a credit wait
            // another visit's drain applied) may leave a deadline owed again:
            // its idle shrink.
            if let Some(peer) = self.peers.get_mut(&generation) {
                self.peer_deadlines
                    .arm(generation, peer, self.started, self.progress_at);
            }
            self.visited_whole(generation);
            return Ok(());
        }
        if let Some(code) = found.retiring {
            // Visited until it is gone, also from its deadline; an end that
            // waits in the line takes it out again (`end_waits`).
            self.pending_peers.insert(generation);
            return self.step_retiring(generation, code);
        }
        let mut input_left = false;
        if found.active {
            match self.serve(generation, &found, pass)? {
                Some(left) => input_left = left,
                None => return Ok(()),
            }
        }
        self.settle_input(generation);
        if found.checks_deadline {
            self.peer_deadline_check(generation, pass.now, found.deadline_due, found.active)?;
        }
        let Some(peer) = self.peers.get_mut(&generation) else {
            self.visited_whole(generation);
            return Ok(());
        };
        if found.active {
            peer.active_ns = pass.now_ns;
            // Something to shrink: a queue above its idle capacity, or a
            // receive window to drop.
            if peer.io.queues_grown() || peer.receiving.is_some() {
                peer.shrink_listed = true;
            }
        }
        self.peer_deadlines
            .arm(generation, peer, self.started, self.progress_at);
        let left = peer.needs_poll() || input_left || peer.io.has_pending();
        let may_rest = (peer.cold.as_deref()).is_some_and(PeerCold::may_rest_in_line);
        if left && !(may_rest && self.rests_in_line(generation)) {
            self.pending_peers.insert(generation);
        } else {
            self.visited_whole(generation);
        }
        Ok(())
    }

    /// Its visit leaves nothing for the next pass.
    #[inline]
    fn visited_whole(&mut self, generation: ConnectionGeneration) {
        if !self.pending_peers.is_empty() {
            self.pending_peers.remove(&generation);
        }
    }

    #[inline]
    fn found(&mut self, generation: ConnectionGeneration) -> Option<Found> {
        let peer = self.peers.get_mut(&generation)?;
        let deadline_due = std::mem::take(&mut peer.deadline_due);
        let io_active = peer.io.take_activity();
        let cold = peer.cold.as_deref();
        Some(Found {
            active: io_active || cold.is_some_and(PeerCold::state_active),
            deadline_due,
            checks_deadline: deadline_due
                || !peer.served()
                || cold.is_some_and(|c| {
                    c.closing().is_some() || c.capacity_wait.is_some() || c.takeover_look.is_some()
                }),
            retiring: peer.retire_code(),
            tls: peer.io.is_tls(),
            wire_progress: peer.io.has_pending_wire_progress(),
            written: peer.io.has_pending_written(),
            cold: cold.is_some(),
        })
    }

    /// What an active connection sent and what it was sent. Whether its
    /// transport has more to give; `None` when its visit is over.
    #[inline]
    fn serve(
        &mut self,
        generation: ConnectionGeneration,
        found: &Found,
        pass: &mut Pass,
    ) -> Result<Option<bool>, Failure> {
        let mut end = TransportEnd {
            tls: found.tls,
            code: None,
            input_ended: false,
        };
        let mut write_failed = None;
        if found.wire_progress {
            self.wire_progress(generation)?;
        }
        self.output_passed(generation)?;
        if found.written {
            write_failed = self.collect_written(generation)?;
        }
        let mut output_blocked = false;
        if found.cold {
            match self.cold_peer_prelude(generation)? {
                Some(blocked) => output_blocked = blocked,
                None => return Ok(None),
            }
        }
        let input_left = self.read_input(generation, output_blocked, pass, &mut end)?;
        let (written, cold) = (self.peers.get(&generation)).map_or((false, false), |peer| {
            (peer.io.has_pending_written(), peer.cold.is_some())
        });
        if written {
            write_failed = write_failed.or(self.collect_written(generation)?);
        }
        let (mut flushing, mut holds) = (false, false);
        if (written || cold)
            && let Some(peer) = self.peers.get_mut(&generation)
            && let Some(cold) = peer.cold.as_deref_mut()
        {
            write_failed = write_failed.or(cold.write_failure.take());
            if cold.closing().is_some() {
                flushing = cold.flush_target().is_some();
            } else {
                holds = cold.end_wait.is_some() || cold.holds_packets();
            }
        }
        if let Some(code) = write_failed {
            if end.tls {
                end.code.get_or_insert(code);
            } else {
                self.close_at_transport_end(generation, code)?;
            }
        }
        // The closing flush is done once the transport's watermark reaches its
        // target: the retirement begins, on TLS once the frame facts before it
        // are applied.
        if flushing
            && let Some(code) = self.peers.get(&generation).and_then(|peer| {
                let cold = peer.cold.as_deref()?;
                let done = peer.io.flush_complete(cold.flush_target()?);
                cold.closing().filter(|_| done).map(|facts| facts.code)
            })
        {
            if end.tls {
                end.code.get_or_insert(code);
            } else {
                self.close(generation, code)?;
            }
        }
        if holds {
            self.input_end_turn(generation)?;
        }
        // A TLS write terminal can precede a decoded normal DISCONNECT. Defer
        // this close until the ordered input terminal. Keep running connection
        // deadlines while earlier input is held behind Open.
        if let Some(code) = end.code
            && (end.input_ended
                || (self.peers.get(&generation)).is_some_and(|peer| peer.closing().is_some()))
            && self.tls_ends(generation, code, pass.now)?
        {
            return Ok(None);
        }
        Ok(Some(input_left))
    }

    /// The transport of a TLS connection has ended: it closes, unless a fact of
    /// its input still comes, for which it waits a little (`true`).
    #[cold]
    fn tls_ends(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
        now: Instant,
    ) -> Result<bool, Failure> {
        self.take_up_before_transport_end(generation)?;
        self.end_begins(generation);
        // The two queue observations may race even though they come from one TLS
        // task. Apply the frame facts while the exact generation still owns its
        // exchange.
        self.drain_inputs()?;
        if self.terminal_inputs_of(generation)
            && let Some(facts) = self.latch_close_facts(generation, code, None)?
            && peer_deadlines::end_instant(facts.decided, peer_deadlines::TLS_TERMINAL_GRACE, false)
                .is_some_and(|at| now < at)
        {
            let peer = self.peers.get_mut(&generation).expect("live peer");
            let cold = peer.cold_mut();
            cold.tls_grace = true;
            #[cfg(test)]
            {
                cold.grace_entered = true;
            }
            self.pending_peers.insert(generation);
            return Ok(true);
        }
        self.close(generation, code)?;
        Ok(false)
    }

    /// The transport gives nothing more: `code` says why.
    #[cold]
    fn input_over(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
        end: &mut TransportEnd,
    ) -> Result<(), Failure> {
        if end.tls {
            end.input_ended = true;
            end.code = Some(code);
            return Ok(());
        }
        self.end_begins(generation);
        self.drain_inputs()?;
        self.close_at_transport_end(generation, code)
    }

    /// Reads what the connection sent, the oldest first, until something makes
    /// the rest wait. Whether its transport may have more to give.
    fn read_input(
        &mut self,
        generation: ConnectionGeneration,
        output_blocked: bool,
        pass: &mut Pass,
        end: &mut TransportEnd,
    ) -> Result<bool, Failure> {
        let Some(peer) = self.peers.get(&generation) else {
            return Ok(false);
        };
        let gives = peer.io.has_pending_incoming();
        if !gives && peer.cold.is_none() {
            return Ok(false);
        }
        let mut input = Input {
            transport: (gives && !output_blocked && peer.served() && peer.cold.is_none())
                .then(|| peer.io.incoming_batch())
                .flatten(),
            batch: std::mem::take(&mut self.scratch_incoming),
            given_out: false,
            read: 0,
            counted: 0,
            acknowledges: false,
            answers: 0,
            output_room: None,
        };
        input.batch.clear();
        let mut reading = Reading::GoesOn;
        while reading == Reading::GoesOn {
            reading = self.read_next(generation, output_blocked, &mut input, pass, end)?;
        }
        if let Some(transport) = input.transport.as_mut() {
            transport.finish(&mut input.batch);
        }
        self.scratch_incoming = input.batch;
        Ok(reading == Reading::Stops)
    }

    #[inline]
    fn read_next(
        &mut self,
        generation: ConnectionGeneration,
        output_blocked: bool,
        input: &mut Input,
        pass: &mut Pass,
        end: &mut TransportEnd,
    ) -> Result<Reading, Failure> {
        if input.is_whole() {
            return Ok(Reading::IsDone);
        }
        if input.is_spent(pass.most) {
            return Ok(Reading::Stops);
        }
        let new_work_waits = self.business_waits(generation);
        let room = self.ordinary_room();
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(Reading::Stops);
        };
        // Behind a blocked output, the end of the input or a DISCONNECT is taken
        // if it is next; any other packet is kept, and has its limit.
        if peer.reads_no_more() || (output_blocked && !peer.may_reach_end()) {
            return Ok(Reading::Stops);
        }
        // A CONNECT can use one place now and reserve one for the open of its
        // session: until both are free, its bytes stay with their transport. The
        // first thing that a handshake gives is its end, which takes no place
        // and starts the time of a CONNECT.
        if room < 2 && !peer.is_arriving() {
            pass.starves();
            return Ok(Reading::Stops);
        }
        let plain = peer.cold.is_none() && !peer.pending && !output_blocked;
        let mut from_behind = false;
        let kept = if peer.cold.is_none() {
            None
        } else {
            match peer.take_kept(new_work_waits) {
                Kept::None => None,
                Kept::Waits => return Ok(Reading::Stops),
                Kept::Behind(packet) => {
                    from_behind = true;
                    Some(packet)
                }
                Kept::Held(packet) => Some(packet),
            }
        };
        let packet = if let Some(packet) = kept {
            self.progress = self.progress.wrapping_add(1);
            input.count(Some(packet.0));
            packet
        } else {
            if input.batch.is_empty()
                && input.take(peer, room, pass.most) == DrainStatus::Disconnected
            {
                let code = peer.io.terminal_reason().unwrap_or("reader_closed");
                self.input_over(generation, code, end)?;
                return Ok(Reading::IsDone);
            }
            let Some(incoming) = input.batch.pop_front() else {
                return Ok(Reading::IsDone);
            };
            self.progress = self.progress.wrapping_add(1);
            match incoming {
                net::Incoming::Packet {
                    first,
                    body,
                    observed,
                } => {
                    input.count(Some(first));
                    (first, body, observed)
                }
                net::Incoming::Authenticated { at, elapsed } => {
                    input.count(None);
                    self.authenticated(generation, at, elapsed)?;
                    return Ok(Reading::GoesOn);
                }
                net::Incoming::Refused { code } => {
                    self.header_refused(generation, code)?;
                    return Ok(Reading::Stops);
                }
                net::Incoming::InputEnded { code } => {
                    self.on_input_ended(generation, code)?;
                    return Ok(Reading::Stops);
                }
                net::Incoming::Closed { code } => {
                    self.input_over(generation, code, end)?;
                    return Ok(Reading::Stops);
                }
            }
        };
        let packet = if plain {
            packet
        } else {
            match self.packet_waits(generation, packet, output_blocked)? {
                Ok(packet) => packet,
                Err(reading) => return Ok(reading),
            }
        };
        // It was taken to learn what it is; it goes no further for now (record
        // 0046).
        let first = packet.0;
        if (new_work_waits && business_header(first))
            || self.answer_held(generation, first, input.answers, &mut input.output_room)
        {
            if let Some(peer) = self.peers.get_mut(&generation) {
                let cold = peer.cold_mut();
                if from_behind {
                    cold.behind.put_back(packet);
                } else {
                    cold.held_packet = Some(packet);
                }
            }
            return Ok(Reading::Stops);
        }
        input.answers += usize::from(Self::answered_with_frame(first));
        if !plain {
            self.note_end_progress(generation);
        }
        let (first, body, observed) = packet;
        self.arrived_packet(generation, first, body, observed)?;
        Ok(Reading::GoesOn)
    }

    /// What holds a packet of a connection that is not plain, if anything: it is
    /// then dealt with, and `Err` says whether the next one is read.
    ///
    /// Behind a publication that waits for a place of its window, an
    /// acknowledgement, a PINGREQ and the PUBREL of another exchange go ahead;
    /// every other packet waits, in its order.
    #[cold]
    fn packet_waits(
        &mut self,
        generation: ConnectionGeneration,
        packet: behind::Packet,
        output_blocked: bool,
    ) -> Result<Result<behind::Packet, Reading>, Failure> {
        let first = packet.0;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(Err(Reading::Stops));
        };
        if let Some(cold) = peer.cold.as_deref_mut()
            && cold.gives_up(first)
        {
            // The aliases that it gives are not read: with MQTT 5 no
            // publication is taken after one that is given up.
            debug_assert!(cold.end_overdue() || peer.version == Some(codec::Version::V311));
            cold.note_not_taken(first);
            return Ok(Err(Reading::GoesOn));
        }
        #[cfg(feature = "mutants")]
        if !output_blocked && peer.answers_before_connack(first) {
            return Ok(Err(Reading::GoesOn));
        }
        if first >> 4 != 14 && (output_blocked || peer.input_held()) {
            peer.cold_mut().held_packet = Some(packet);
            return Ok(Err(Reading::Stops));
        }
        if peer.deferred_publish().is_none() {
            return Ok(Ok(packet));
        }
        // One that may pass first meets those kept behind: one of them that ends
        // the connection is read now, whatever the identifier of a PUBREL.
        if may_overtake(first)
            && let Some((at, decision)) = self.blocking_decision(generation)
        {
            self.close_on_blocking_decision(generation, at, decision)?;
            return Ok(Err(Reading::Stops));
        }
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(Err(Reading::Stops));
        };
        if peer.overtakes_deferred(first, &packet.1) {
            return Ok(Ok(packet));
        }
        Ok(Err(match peer.keep_behind(packet) {
            Ok(()) => Reading::GoesOn,
            Err(packet) => {
                peer.cold_mut().held_packet = Some(packet);
                Reading::Stops
            }
        }))
    }
}

#[cfg(feature = "mutants")]
impl Peer {
    /// Two planted faults: a PINGREQ read while the session opens is answered at
    /// once, and a SUBSCRIBE refused by DISCONNECT 0x81, ahead of the CONNACK.
    fn answers_before_connack(&self, first: u8) -> bool {
        let answer = match first >> 4 {
            _ if !self.pending => return false,
            12 if crate::mutant::active(crate::mutant::Mutant::PingreqBeforeConnack) => {
                vec![0xd0, 0]
            }
            8 if crate::mutant::active(crate::mutant::Mutant::DisconnectBeforeConnack) => {
                vec![0xe0, 2, 0x81, 0]
            }
            _ => return false,
        };
        let _ = self.io.try_send_outgoing(net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from(answer),
            payload: None,
            report: net::WriteReport::None,
            live: None,
        });
        true
    }
}

impl Runtime<'_> {
    /// The cold state of an active connection before its input is read:
    /// a blocked output still waiting, deferred publications, requests, a
    /// held prefix and a held packet answered with a frame while its output
    /// refused one and a frame of it is still owed (`answer_waits`).
    /// `Some(backpressured)`, or `None` when it closed (cold: a plain
    /// connection has no cold state).
    #[cold]
    #[inline(never)]
    pub(super) fn cold_peer_prelude(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<Option<bool>, Failure> {
        let backpressured = {
            self.peers.get_mut(&generation).is_some_and(|peer| {
                if let Some(effect) = peer.blocked_output()
                    && self
                        .owner
                        .outbox()
                        .pending()
                        .any(|pending| pending.id() == effect)
                {
                    peer.output_awaited()
                } else {
                    if let Some(c) = peer.cold.as_mut() {
                        c.blocked_output = None;
                    }
                    peer.gc_cold();
                    false
                }
            })
        };
        if !backpressured {
            self.retry_deferred_publish(generation)?;
        }
        self.serve_requests(generation)?;
        // A held packet that cannot fit keeps its place. Repeated
        // polls of the same retained packet are not reader progress.
        let blocked_prefix = self
            .peers
            .get(&generation)
            .is_some_and(Peer::lookahead_blocked);
        // After the end of the input, its turn gives up the publication that
        // waits (`input_end_turn`).
        if blocked_prefix
            && self
                .peers
                .get(&generation)
                .filter(|peer| !peer.io.input_ended())
                .and_then(|peer| peer.receiving.as_ref())
                .is_some_and(|window| window.all_wait_for_remote_pubrel())
        {
            // What is kept behind, then the held packet, came first.
            self.close_decided(generation, "receive_lookahead_capacity")?;
            return Ok(None);
        }
        let answer_held = self
            .peers
            .get(&generation)
            .and_then(|peer| peer.cold.as_deref())
            .and_then(|cold| cold.held_packet.as_ref())
            .is_some_and(|&(first, ..)| self.answer_held(generation, first, 0, &mut None));
        Ok(Some(backpressured || blocked_prefix || answer_held))
    }
}
