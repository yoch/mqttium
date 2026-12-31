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

impl Runtime<'_> {
    /// `message` waits until the core names `publisher`, with all that its
    /// connection has in the common line.
    pub(super) fn waits_for_receivers(&mut self, publisher: ConnectionGeneration, message: Input) {
        self.others_went &= !self.deferred_inputs.waits_for_memory(publisher, message);
        // It has all that it waited for before.
        if let Some(peer) = self.peers.get_mut(&publisher)
            && let Some(cold) = peer.cold.as_mut()
            && cold.capacity_wait.take().is_some()
        {
            self.capacity_waiters = self.capacity_waiters.saturating_sub(1);
            peer.gc_cold();
        }
    }

    /// The messages that may go do, ahead of what came since, and what their
    /// clients sent after them follows.
    #[inline]
    pub(super) fn publishers_go(&mut self) {
        while let Some(publisher) = self.owner.next_woken_publisher() {
            for input in self
                .deferred_inputs
                .publisher_leaves(publisher)
                .into_iter()
                .rev()
            {
                self.inputs.push_front(input);
            }
            self.packet_left_line(publisher);
        }
    }
}
