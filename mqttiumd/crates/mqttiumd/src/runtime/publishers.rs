//! The publishers whose message waits for the memory of the messages of sessions
//! that end with their connection (`Owner::next_woken_publisher`, model
//! `MMemoryRoom`).
//!
//! Such a message waits with the later packets of its connection, and holds
//! nobody else: it is not in the common line (`Runtime::deferred_inputs`), and
//! takes none of its places. No time limit applies: a client that takes nothing
//! gives the memory back (`room::LineWatch`). What the publisher acknowledges
//! meanwhile does not wait (`net::window`).

use super::{Input, Runtime};
use mqttiumd_contract::ids::ConnectionGeneration;
use std::collections::{BTreeMap, VecDeque};

#[derive(Default)]
pub(super) struct WaitingPublishers {
    /// The packets that wait, by connection, the message first.
    pub(super) of: BTreeMap<ConnectionGeneration, VecDeque<Input>>,
    /// How many they are.
    pub(super) packets: usize,
}

impl WaitingPublishers {
    pub(super) fn len(&self) -> usize {
        self.packets
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Input> {
        self.of.values().flatten()
    }

    /// Those of `connection` leave.
    pub(super) fn take(&mut self, connection: ConnectionGeneration) -> Option<VecDeque<Input>> {
        let packets = self.of.remove(&connection)?;
        self.packets -= packets.len();
        Some(packets)
    }
}

impl Runtime<'_> {
    /// `message` waits until the core names `publisher`, with all that its
    /// connection has in the common line.
    pub(super) fn waits_for_receivers(&mut self, publisher: ConnectionGeneration, message: Input) {
        let packets = self.take_from_line(publisher, Some(message));
        // It has all that it waited for before.
        if let Some(peer) = self.peers.get_mut(&publisher)
            && let Some(cold) = peer.cold.as_mut()
            && cold.capacity_wait.take().is_some()
        {
            self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
            peer.gc_cold();
        }
        self.publishers.packets += packets.len();
        let before = self.publishers.of.insert(publisher, packets);
        debug_assert!(before.is_none(), "{publisher:?} waits twice");
    }

    /// The messages that may go do, ahead of what came since, and what their
    /// clients sent after them follows.
    #[inline]
    pub(super) fn publishers_go(&mut self) {
        while let Some(publisher) = self.owner.next_woken_publisher() {
            for input in self.publishers.take(publisher).into_iter().flatten().rev() {
                self.note_deferred_pop_of(publisher);
                self.inputs.push_front(input);
            }
        }
    }
}
