//! The packets read past a publication that waits for a place.

use super::prefix::raw_publish_id;
use super::{BEHIND_BYTES, BEHIND_PACKETS, net};
use crate::topic_aliases::TopicAliases;
use std::collections::{VecDeque, vec_deque};

pub(super) type Packet = (u8, net::FrameBytes, net::FrameObservation);

/// What a packet takes beside its bytes.
const PLACE: usize = size_of::<Packet>() + size_of::<u16>();

/// They are kept in their order, up to `BEHIND_PACKETS` of them and
/// `BEHIND_BYTES`. An acknowledgement that arrives passes them all: what it has
/// to know of them is kept beside them, so that it reads none again.
#[derive(Default)]
pub(super) struct Behind {
    packets: VecDeque<Packet>,
    /// The identifier of the publication at the same place, 0 for another
    /// packet.
    ids: VecDeque<u16>,
    bytes: usize,
    /// How many of them, from the first, were judged and end nothing
    /// (`Runtime::judge_prefix`).
    judged: usize,
    /// The aliases as the last of these leaves them.
    aliases: TopicAliases,
}

impl Behind {
    pub(super) fn is_empty(&self) -> bool {
        self.packets.is_empty()
    }

    pub(super) fn all_judged(&self) -> bool {
        self.judged == self.packets.len()
    }

    /// The memory of their places.
    pub(super) fn places(&self) -> u32 {
        (self.packets.len() * PLACE) as u32
    }

    pub(super) fn has_room(&self, bytes: usize) -> bool {
        self.packets.len() < BEHIND_PACKETS && bytes <= BEHIND_BYTES - self.bytes
    }

    /// Keeps a packet after the others, or hands it back without room.
    pub(super) fn keep(&mut self, packet: Packet) -> Result<(), Packet> {
        if !self.has_room(packet.1.len()) {
            return Err(packet);
        }
        self.bytes += packet.1.len();
        self.ids.push_back(id_of(&packet));
        self.packets.push_back(packet);
        Ok(())
    }

    pub(super) fn front(&self) -> Option<&Packet> {
        self.packets.front()
    }

    pub(super) fn pop_front(&mut self) -> Option<Packet> {
        self.remove(0)
    }

    /// Puts the packet that `pop_front` gave in its place again: `judged` then
    /// counts one less than it could. That one is judged again with the aliases
    /// that it leaves, which says the same.
    pub(super) fn put_back(&mut self, packet: Packet) {
        self.bytes += packet.1.len();
        self.ids.push_front(id_of(&packet));
        self.packets.push_front(packet);
    }

    pub(super) fn remove(&mut self, at: usize) -> Option<Packet> {
        let packet = self.packets.remove(at)?;
        self.ids.remove(at);
        self.bytes -= packet.1.len();
        if at < self.judged {
            self.judged -= 1;
        }
        Some(packet)
    }

    pub(super) fn iter(&self) -> vec_deque::Iter<'_, Packet> {
        self.packets.iter()
    }

    pub(super) fn into_packets(self) -> VecDeque<Packet> {
        self.packets
    }

    /// Whether a publication of this identifier is among them.
    pub(super) fn publishes(&self, id: u16) -> bool {
        self.ids.contains(&id)
    }

    /// How many were judged, and the aliases that these leave.
    pub(super) fn judged(&self) -> (usize, Option<&TopicAliases>) {
        (self.judged, (self.judged > 0).then_some(&self.aliases))
    }

    /// All of them were judged, none ends the connection, and they leave these
    /// `aliases`.
    pub(super) fn note_judged(&mut self, aliases: TopicAliases) {
        self.judged = self.packets.len();
        self.aliases = aliases;
    }
}

fn id_of((first, body, _): &Packet) -> u16 {
    raw_publish_id(*first, body).unwrap_or(0)
}
