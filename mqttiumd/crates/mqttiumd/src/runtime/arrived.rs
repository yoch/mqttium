//! The packets that have arrived and that the core has not admitted: their
//! bytes stay in the room of `net` until it has, or drops them, with the places
//! of those that wait behind a publication. Those of a long
//! answer to a SUBSCRIBE or an UNSUBSCRIBE stay until it has left.

use super::*;
use crate::net::Owes;

/// Those of a connection.
#[derive(Default)]
pub(super) struct Arrived {
    /// The bytes of those that the core has, each with its ingress order.
    in_core: VecDeque<(u64, u32)>,
    /// The bytes of those admitted since the room was last told.
    admitted: u32,
    /// The core has had the CONNECT, and these of its bytes are held until its
    /// session is open.
    connected: bool,
    connect: u32,
    /// The room that its long answers keep.
    unread: u32,
    /// That of the places behind a publication that waits: the shortest packets,
    /// which count nowhere, take most of theirs there.
    places: u32,
}

impl Arrived {
    /// The bytes of `length` are not held any more.
    pub(super) fn give_back(&mut self, length: u32) {
        self.admitted += length;
    }

    /// What the answer of `answer` bytes to a SUBSCRIBE or an UNSUBSCRIBE keeps
    /// of the room of its request, of `length` bytes and never shorter, until it
    /// has left. A client that reads nothing could otherwise have a long answer
    /// waiting in each place of its output.
    pub(super) fn kept(length: u32, answer: usize) -> u32 {
        // A short one is in its place, with no buffer.
        if answer > net::INLINE_FRAME_CAP {
            length.min(answer as u32)
        } else {
            0
        }
    }

    /// The request of `length` bytes is answered, and its answer keeps `kept`.
    pub(super) fn answered(&mut self, length: u32, kept: u32) {
        self.unread += kept;
        self.give_back(length);
    }

    /// A frame of `bytes` that has no identity has left: an answer that keeps
    /// room, or the last frame of the connection, which follows them all.
    pub(super) fn has_left(&mut self, bytes: usize) {
        if self.unread > 0 {
            self.unread -= bytes as u32;
        }
    }

    /// The session is open: the bytes of the CONNECT are not held any more.
    pub(super) fn open(&mut self) -> u32 {
        self.connected = true;
        std::mem::take(&mut self.connect)
    }

    /// Takes out the packet of `order`, if it counts.
    pub(super) fn take(&mut self, order: u64) -> Option<u32> {
        let at = match self.in_core.front() {
            Some((first, _)) if *first == order => 0,
            // A PUBREL passes a publication that waits.
            _ => self
                .in_core
                .binary_search_by_key(&order, |(order, _)| *order)
                .ok()?,
        };
        self.in_core.remove(at).map(|(_, length)| length)
    }

    /// Its connection is idle.
    pub(super) fn shrink(&mut self) {
        self.in_core.shrink_to(0);
    }
}

impl Runtime<'_> {
    /// `packet_at` for a packet of the transport, which counts it. The core
    /// holds its bytes until it has applied it, or served all its filters; and
    /// those of a CONNECT until the session is open.
    #[inline]
    pub(super) fn arrived_packet(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: net::FrameBytes,
        observed: net::FrameObservation,
    ) -> Result<(), Failure> {
        let peer = self.peers.get_mut(&generation);
        let (Some(length), Some(peer)) = (
            net::counted(body.len()),
            peer.filter(|peer| peer.io.counts_input()),
        ) else {
            return self.packet_at(generation, first, body, observed);
        };
        if !peer.arrived.connected {
            peer.arrived.connected = true;
            peer.arrived.connect = net::connect_own(body.len()) as u32;
            return self.packet_at(generation, first, body, observed);
        }
        let order = peer.ingress + 1;
        peer.arrived.in_core.push_back((order, length as u32));
        self.packet_at(generation, first, body, observed)?;
        let Some(peer) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        if peer.ingress < order || matches!(first >> 4, 4 | 5 | 7) {
            // The core has nothing of it, or its identifier alone.
            let given = peer.arrived.take(order);
            peer.arrived.give_back(given.unwrap_or_default());
        }
        Ok(())
    }

    /// The core has applied the packet of `order` of a connection.
    #[inline]
    pub(super) fn packet_admitted(&mut self, generation: ConnectionGeneration, order: u64) {
        if let Some(peer) = self.peers.get_mut(&generation)
            && let Some(length) = peer.arrived.take(order)
        {
            // Whoever gave bytes back before tells the room of them all.
            if peer.arrived.admitted == 0 {
                self.admitted_of.push(generation);
            }
            peer.arrived.give_back(length);
        }
    }

    /// Tells the room what the core has admitted since the last time.
    #[inline]
    pub(super) fn settle_admitted(&mut self) {
        while let Some(generation) = self.admitted_of.pop() {
            self.settle_input(generation);
        }
    }

    /// Tells the room what the core has admitted of a connection, and whether
    /// the rest waits for its client: at the end of each of its visits, which
    /// a full output brings too, and of each drain that admits a packet.
    #[inline]
    pub(super) fn settle_input(&mut self, generation: ConnectionGeneration) {
        let Some(peer) = self.peers.get_mut(&generation) else {
            return;
        };
        if !peer.io.counts_input() {
            return;
        }
        let places = (peer.cold.as_deref()).map_or(0, |cold| cold.behind.places());
        let told = std::mem::replace(&mut peer.arrived.places, places);
        let admitted = std::mem::take(&mut peer.arrived.admitted) + told;
        let given_back = admitted as i32 - places as i32;
        let owed = if peer.cold.is_some() {
            self.owed_by_its_client(generation)
        } else {
            Owes::Nothing
        };
        if let Some(peer) = self.peers.get(&generation) {
            peer.io
                .settle_answers(given_back, peer.arrived.unread, owed);
        }
    }

    /// What the packets of `generation` wait for besides the store: a PUBREL,
    /// when its places all wait for one and a publication waits for a
    /// place; or an answer that must leave, either for such a place or because
    /// its output is full and the next packet is owed an answer. Of the last, the
    /// transport alone knows whether its client has to read.
    #[cold]
    fn owed_by_its_client(&self, generation: ConnectionGeneration) -> Owes {
        let Some(peer) = self.peers.get(&generation) else {
            return Owes::Nothing;
        };
        let Some(cold) = peer.cold.as_deref() else {
            return Owes::Nothing;
        };
        let deferred = cold.deferred_publish.is_some();
        let window = peer.receiving.as_ref();
        if deferred && window.is_some_and(|window| window.all_wait_for_remote_pubrel()) {
            return Owes::Pubrel;
        }
        let next = cold.held_packet.as_ref().map(|&(first, ..)| first);
        // A long SUBSCRIBE, all served, keeps its answer until it can leave.
        let answered = (cold.requests.as_ref())
            .is_some_and(|requests| !requests.awaiting && requests.left.is_read(&requests.body));
        let full = (cold.blocked_output.is_some() || answered) && peer.output_awaited();
        let held = || next.is_some_and(|first| self.answer_held(generation, first, 0, &mut None));
        if deferred || full || held() {
            Owes::Reading
        } else {
            Owes::Nothing
        }
    }
}
