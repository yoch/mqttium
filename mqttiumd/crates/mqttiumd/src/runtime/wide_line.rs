//! The messages to more receivers than an ordinary command lists that wait for
//! the one in flight (model `MWideTurns`).
//!
//! Each is one long commit, and one is in flight at a time. The next ones wait
//! here with the later packets of their connections, and hold nobody else:
//! neither the session commands nor the packets of other connections in the
//! common line (`Runtime::deferred_inputs`). Once the one in flight is
//! answered, the CONNECTs that waited then go first; then the packets of the
//! connection that waited the longest go behind the common line. So the
//! others wait for one such commit at most, however many of these messages
//! come, and these for a number of CONNECTs known when the place is free.
//!
//! Three waits are longer. A Will to that many receivers has a place of its
//! own, so its commit may come on top. A SUBSCRIBE of many filters is given to
//! the core in several requests, and each may find one commit in front of it.
//! A CONNECT that waits for the end of the former connection of its client is
//! not waited for: that end may itself wait for messages that wait here.

use super::{Input, Runtime, deferral_connection};
use mqttiumd_contract::ids::ConnectionGeneration;
use mqttiumd_core::owner::WidePlace;
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct WideLine {
    /// The packets that wait, by connection, the first of each a message that
    /// found no place or one that came after such a message. A connection that
    /// was served goes behind the others.
    aside: VecDeque<(ConnectionGeneration, VecDeque<Input>)>,
    /// How many they are.
    packets: usize,
    /// The connection whose packets came back to the common line last, until
    /// one of them was tried: the place is kept for it.
    turn: Option<ConnectionGeneration>,
    /// One was in flight at the last look (`Runtime::look_at_wide_line`).
    in_flight: bool,
    /// The CONNECTs that still go before the next of these messages.
    opens: usize,
    /// The connection of the packet taken last from the common line, and whether
    /// the place was free then.
    taken: (Option<ConnectionGeneration>, bool),
}

impl WideLine {
    pub(super) fn len(&self) -> usize {
        self.packets
    }

    pub(super) fn is_empty(&self) -> bool {
        self.packets == 0
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Input> {
        self.aside.iter().flat_map(|(_, packets)| packets)
    }

    /// Whether nothing waits, nor is in flight.
    fn is_quiet(&self) -> bool {
        self.packets == 0 && self.opens == 0 && self.turn.is_none() && !self.in_flight
    }

    fn of(&mut self, connection: ConnectionGeneration) -> Option<&mut VecDeque<Input>> {
        let mut aside = self.aside.iter_mut();
        aside.find_map(|(one, packets)| (*one == connection).then_some(packets))
    }

    fn place(&self) -> WidePlace {
        match self.turn {
            Some(connection) => WidePlace::Only(connection),
            None if self.is_quiet() => WidePlace::Anyone,
            None => WidePlace::Nobody,
        }
    }
}

impl Runtime<'_> {
    /// The packets of connections that wait, wherever they do.
    #[inline]
    pub(super) fn deferred_packets(&self) -> usize {
        self.deferred_inputs.len() + self.wide.len()
    }

    /// Puts `refused`, a message that found no place, aside with all that its
    /// connection has in the common line. Without it, that rest alone: the
    /// message before it is the one in flight, and each try of another that is
    /// as wide selects its receivers for nothing.
    pub(super) fn step_aside(&mut self, connection: ConnectionGeneration, refused: Option<Input>) {
        let in_line = self.deferred_by_conn.contains_key(&connection);
        let mut packets = VecDeque::new();
        if let Some(refused) = refused {
            self.note_deferred_push(&refused);
            packets.push_back(refused);
        }
        let of = |input: &Input| deferral_connection(input) == Some(connection);
        if in_line {
            if self.deferred_inputs.front().is_some_and(of) {
                self.others_went = false;
                self.deferred_receipt = None;
            }
            for input in std::mem::take(&mut self.deferred_inputs) {
                if of(&input) {
                    packets.push_back(input);
                } else {
                    self.deferred_inputs.push_back(input);
                }
            }
            self.deferred_retries = self.deferred_retries.min(self.deferred_inputs.len());
        }
        self.deferred_route_packets -= routes(&packets);
        self.wide.packets += packets.len();
        if let Some(before) = self.wide.of(connection) {
            before.append(&mut packets);
        } else if !packets.is_empty() {
            self.wide.aside.push_back((connection, packets));
        }
        self.owner.set_wide_place(self.wide.place());
    }

    /// Puts `input`, a packet that waits, behind those of its connection that
    /// wait aside. Gives it back if there are none.
    pub(super) fn wait_aside(&mut self, input: Input) -> Option<Input> {
        let Some(before) = deferral_connection(&input).and_then(|one| self.wide.of(one)) else {
            return Some(input);
        };
        self.deferred_route_packets -= usize::from(Self::is_route_packet(&input));
        before.push_back(input);
        self.wide.packets += 1;
        None
    }

    /// Puts what `connection` has aside back behind the common line.
    pub(super) fn back_to_line(&mut self, connection: ConnectionGeneration) {
        let mut aside = self.wide.aside.iter();
        let Some(at) = aside.position(|(one, _)| *one == connection) else {
            return;
        };
        let (_, packets) = self.wide.aside.remove(at).expect("found");
        self.wide.packets -= packets.len();
        self.deferred_route_packets += routes(&packets);
        self.deferred_inputs.extend(packets);
    }

    /// A packet of `connection` is taken from the common line for its step. If
    /// it is wide and others wait behind it there, it goes behind them, by the
    /// way of the packets that wait aside: they may have waited for a wide
    /// command already.
    pub(super) fn line_packet_taken(&mut self, connection: Option<ConnectionGeneration>) {
        self.wide.taken = (connection, !self.owner.wide_commands_full());
        let of_others = |input: &Input| deferral_connection(input) != connection;
        if self.wide.turn.is_none() && self.deferred_inputs.iter().any(of_others) {
            self.owner.set_wide_place(WidePlace::Nobody);
        }
    }

    /// The packet taken was applied. If it is the wide command in flight now,
    /// what its connection sent after it waits aside.
    pub(super) fn line_packet_went(&mut self) {
        let taken = self.wide.taken;
        if let (Some(connection), true) = taken
            && self.owner.wide_commands_full()
        {
            self.step_aside(connection, None);
        }
        self.line_packet_tried(taken.0);
    }

    /// The place is offered to the others again: a packet of `connection` was
    /// tried, whatever became of it, or its connection is gone.
    pub(super) fn line_packet_tried(&mut self, connection: Option<ConnectionGeneration>) {
        if self.wide.turn == connection {
            self.wide.turn = None;
        }
        self.owner.set_wide_place(self.wide.place());
    }

    /// `opens` CONNECTs go to the store.
    pub(super) fn opens_went(&mut self, opens: usize) {
        self.wide.opens = self.wide.opens.saturating_sub(opens);
        if !self.wide.is_empty() {
            // What waits aside is nearer to its turn.
            self.progress_at.line = crate::mono::now();
        }
    }

    /// Whose turn it is, looked at before the inputs of each round. The answer
    /// to a wide command is applied in a round after the one that admitted it:
    /// none passes unseen.
    #[inline]
    pub(super) fn look_at_wide_line(&mut self) {
        if self.owner.wide_commands_full() || !self.wide.is_quiet() {
            self.wide_line_turn();
        }
    }

    #[cold]
    #[inline(never)]
    fn wide_line_turn(&mut self) {
        if self.owner.wide_commands_full() {
            self.wide.in_flight = true;
        } else {
            if std::mem::take(&mut self.wide.in_flight) {
                self.wide.opens = self.lifecycle.opens_waiting() + self.will_connects.len();
            }
            if self.wide.opens > 0 && !self.a_connect_can_go() {
                self.wide.opens = 0;
            }
            if self.wide.opens == 0
                && self.wide.turn.is_none()
                && let Some((next, _)) = self.wide.aside.front()
            {
                let next = *next;
                self.wide.turn = Some(next);
                self.back_to_line(next);
                self.retry_deferred();
            }
        }
        #[cfg(test)]
        self.check_wide_line();
        self.owner.set_wide_place(self.wide.place());
    }

    /// Whether a CONNECT waits for its turn only, its first step, the read of
    /// the Will of its client, included. One that waits for the end of the
    /// former connection of its client, or for that Will to go, does not.
    fn a_connect_can_go(&self) -> bool {
        let mut reading = self.will_connects.iter();
        self.lifecycle.an_open_can_go()
            || reading.any(|(connection, waiting)| {
                let client = waiting.connect.client_id.as_slice();
                waiting.awaiting
                    || (!waiting.reported_pending
                        && self.takeover_blocked_by(client, *connection).is_none())
            })
    }

    #[cfg(test)]
    fn check_wide_line(&self) {
        let of = |connection, input: &Input| deferral_connection(input) == Some(connection);
        assert_eq!(self.wide.packets, self.wide.iter().count());
        for (connection, packets) in &self.wide.aside {
            assert!(packets.iter().all(|input| of(*connection, input)));
            assert!(!packets.is_empty(), "nothing of {connection:?} waits aside");
            assert!(
                self.peers.contains_key(connection),
                "{connection:?} is gone and has packets aside"
            );
        }
        if let Some(turn) = self.wide.turn {
            assert!(
                self.deferred_inputs.iter().any(|input| of(turn, input)),
                "the place is kept for {turn:?}, which has nothing in the line"
            );
        }
    }
}

fn routes(packets: &VecDeque<Input>) -> usize {
    let routes = packets
        .iter()
        .filter(|input| Runtime::is_route_packet(input));
    routes.count()
}
