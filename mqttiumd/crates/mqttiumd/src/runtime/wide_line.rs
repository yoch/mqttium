//! The messages to more receivers than an ordinary command lists that wait for
//! the one in flight (model `MWideTurns`).
//!
//! Each is one long commit, and one is in flight at a time. The next ones wait
//! here with the later packets of their connections, and hold nobody else:
//! neither the session commands nor the packets of other connections in the
//! common line (`Runtime::deferred_inputs`). Once the one in flight is
//! answered, the CONNECTs that waited then go first; then the packets of the
//! connection that waited the longest go behind the common line. One that has
//! just come goes at once only when nobody waits, here or in that line. So the
//! others wait for one such commit at most, however many of these messages
//! come, and these for a number of CONNECTs known when the place is free.
//!
//! The store in memory commits on the thread of the core, which reads nothing
//! meanwhile, and a pass reads a bounded part of what came. So after each of
//! these messages the others have the core first: until
//! a pass finds nothing to do for them, and for as long as that message held it
//! at most. The two other stores have the same rule and do not need it: the
//! core served the others during the commit. There the next message waits for
//! the turns of the receivers of the last one, by calculation 77 ms for 100,000
//! of them, beside a commit of 450 ms.
//!
//! In that line one of them waits as any packet does for what holds every
//! stored message (a subscription change or the end of a session with
//! subscriptions with the store, no room for its answer). It keeps its turn
//! then: were it lost, changes that come without a pause would send it aside
//! again each time.
//!
//! The Wills to that many receivers count among these messages, all together
//! as those of one client: they wait in the store, and at their turn the core
//! reads the one that has waited the longest (`Owner::set_wide_place`).
//!
//! Two waits are longer. A SUBSCRIBE of many filters is given to the core in
//! several requests, and each may find one commit in front of it. A CONNECT that
//! waits for the end of the former connection of its client is not waited for:
//! that end may itself wait for messages that wait here.

use super::{Input, Runtime, deferral_connection};
use mqttiumd_contract::ids::ConnectionGeneration;
use mqttiumd_core::owner::{WidePlace, WideSender};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct WideLine {
    /// The packets that wait, by connection, the first of each a message that
    /// found no place or one that came after such a message; none for the Wills,
    /// which wait elsewhere. Whoever was served goes behind the others.
    aside: VecDeque<(WideSender, VecDeque<Input>)>,
    /// How many they are.
    packets: usize,
    /// The connection whose packets came back to the common line last: the
    /// place is kept for it until one of them went or found no place. Or the
    /// Wills, until the core says that their turn is over (`Runtime::wide_turn`).
    turn: Option<WideSender>,
    /// How many of these messages had gone (`Owner::wide_commands`) when the
    /// CONNECTs that waited for the last one were counted.
    counted: u64,
    /// The others have the core since then: until when, if they keep it busy.
    others_until: Option<Instant>,
    /// The clock of the last pass that looked here, and what had been done
    /// then (`Runtime::progress`).
    looked: (Option<Instant>, u64),
    /// The CONNECTs that still go before the next of these messages.
    opens: usize,
    /// The connection of the packet taken last from the common line, and how
    /// many of these messages had gone then.
    taken: (Option<ConnectionGeneration>, u64),
}

impl WideLine {
    pub(super) fn len(&self) -> usize {
        self.packets
    }

    pub(super) fn is_empty(&self) -> bool {
        self.aside.is_empty()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Input> {
        self.aside.iter().flat_map(|(_, packets)| packets)
    }

    fn of(&mut self, connection: ConnectionGeneration) -> Option<&mut VecDeque<Input>> {
        let mut aside = self.aside.iter_mut();
        let sender = WideSender::Client(connection);
        aside.find_map(|(one, packets)| (*one == sender).then_some(packets))
    }
}

impl Runtime<'_> {
    /// The packets of connections that wait, wherever they do.
    #[inline]
    pub(super) fn deferred_packets(&self) -> usize {
        self.places_of_deferred() + self.publishers.len()
    }

    /// Those that take a place of the ordinary lane. One that waits for memory
    /// takes none: it would stop clients that wait for nothing.
    #[inline]
    pub(super) fn places_of_deferred(&self) -> usize {
        self.deferred_inputs.len() + self.wide.len()
    }

    /// Puts `refused`, a message that found no place, aside with all that its
    /// connection has in the common line. Without it, that rest alone: the
    /// message before it is the one in flight, and each try of another that is
    /// as wide selects its receivers for nothing.
    pub(super) fn step_aside(&mut self, connection: ConnectionGeneration, refused: Option<Input>) {
        let mut packets = self.take_from_line(connection, refused);
        self.wide.packets += packets.len();
        if let Some(before) = self.wide.of(connection) {
            before.append(&mut packets);
        } else if !packets.is_empty() {
            let sender = WideSender::Client(connection);
            self.wide.aside.push_back((sender, packets));
        }
        self.offer_wide_place(None);
    }

    /// Takes all that `connection` has in the common line out of it, to wait
    /// elsewhere behind `refused`.
    pub(super) fn take_from_line(
        &mut self,
        connection: ConnectionGeneration,
        refused: Option<Input>,
    ) -> VecDeque<Input> {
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
                self.deferred_refusal = None;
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
        packets
    }

    /// Puts `input`, a packet that waits, behind those of its connection that
    /// wait elsewhere than in the common line. Gives it back if there are none.
    pub(super) fn wait_aside(&mut self, input: Input) -> Option<Input> {
        let Some(connection) = deferral_connection(&input) else {
            return Some(input);
        };
        let route = usize::from(Self::is_route_packet(&input));
        if let Some(before) = self.publishers.of.get_mut(&connection) {
            before.push_back(input);
            self.publishers.packets += 1;
        } else if let Some(before) = self.wide.of(connection) {
            before.push_back(input);
            self.wide.packets += 1;
        } else {
            return Some(input);
        }
        self.deferred_route_packets -= route;
        None
    }

    /// Puts what `connection` has elsewhere back behind the common line.
    pub(super) fn back_to_line(&mut self, connection: ConnectionGeneration) {
        if let Some(packets) = self.publishers.take(connection) {
            self.deferred_route_packets += routes(&packets);
            self.deferred_inputs.extend(packets);
            return;
        }
        let mut aside = self.wide.aside.iter();
        let Some(at) = aside.position(|(one, _)| *one == WideSender::Client(connection)) else {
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
        self.wide.taken = (connection, self.owner.wide_commands());
        self.offer_wide_place(connection);
    }

    /// The packet taken was applied. If a wide command went with it, what its
    /// connection sent after it waits aside.
    pub(super) fn line_packet_went(&mut self) {
        let (connection, commands) = self.wide.taken;
        if let Some(connection) = connection {
            if self.owner.wide_commands() != commands {
                self.step_aside(connection, None);
            }
            self.wide_turn_ends(connection);
        } else {
            self.offer_wide_place(None);
        }
    }

    /// The place is not kept for `connection` any more: a packet of it went or
    /// found no place, or the connection is gone.
    pub(super) fn wide_turn_ends(&mut self, connection: ConnectionGeneration) {
        let ends = WideSender::Client(connection);
        self.wide.turn = self.wide.turn.filter(|turn| *turn != ends);
        self.offer_wide_place(None);
    }

    /// Whose turn it is.
    fn wide_turn(&self) -> Option<WideSender> {
        (self.wide.turn).filter(|turn| *turn != WideSender::Wills || self.owner.is_turn_of_wills())
    }

    /// Says to the owner whose message may go next: that of the connection
    /// whose turn it is; without one, any if nobody waits. In the common line
    /// the packets of `taken`, whose first one is about to be tried, do not
    /// count.
    pub(super) fn offer_wide_place(&mut self, taken: Option<ConnectionGeneration>) {
        let waits = |input: &Input| taken.is_none() || deferral_connection(input) != taken;
        let place = match self.wide_turn() {
            Some(sender) => WidePlace::Only(sender),
            None if self.wide_line_is_quiet() && !self.deferred_inputs.iter().any(waits) => {
                WidePlace::Anyone
            }
            None => WidePlace::Nobody,
        };
        self.owner.set_wide_place(place);
    }

    /// Whether nothing waits, nor is in flight, and what waited for the last one
    /// has gone.
    #[inline]
    fn wide_line_is_quiet(&self) -> bool {
        self.wide.is_empty()
            && !self.owner.wide_will_waits()
            && self.wide.opens == 0
            && self.wide.turn.is_none()
            && self.wide.others_until.is_none()
            && self.wide.counted == self.owner.wide_commands()
    }

    /// `opens` CONNECTs go to the store.
    pub(super) fn opens_went(&mut self, opens: usize) {
        self.wide.opens = self.wide.opens.saturating_sub(opens);
        if !self.wide.is_empty() {
            // What waits aside is nearer to its turn.
            self.progress_at.line = crate::mono::now();
        }
    }

    /// Whose turn it is, looked at once in each pass, before its first step: a
    /// pass takes several, and asks the network once what came.
    #[inline]
    pub(super) fn look_at_wide_line(&mut self) {
        if self.pass_now.is_some() && self.pass_now == self.wide.looked.0 {
            return;
        }
        let now = self.clock_now();
        if !self.wide_line_is_quiet() {
            self.wide_line_turn(now);
        }
        self.wide.looked = (Some(now), self.progress);
    }

    #[cold]
    #[inline(never)]
    fn wide_line_turn(&mut self, now: Instant) {
        self.wide.turn = self.wide_turn();
        if self.owner.wide_will_waits()
            && !(self.wide.aside.iter()).any(|(one, _)| *one == WideSender::Wills)
        {
            let none = VecDeque::new();
            self.wide.aside.push_back((WideSender::Wills, none));
        }
        if self.owner.wide_commands_full() {
            // The next one waits for its answer.
        } else if self.wide.counted != self.owner.wide_commands() {
            let last = self.wide.looked.0;
            let held = last.map_or(Duration::ZERO, |last| now.saturating_duration_since(last));
            self.wide.others_until = Some(now + held);
            self.wide.counted = self.owner.wide_commands();
            self.wide.opens = self.lifecycle.opens_waiting() + self.will_connects.len();
        } else if !self.the_others_go_on(now) {
            self.wide.others_until = None;
            if self.wide.opens > 0 && !self.a_connect_can_go() {
                self.wide.opens = 0;
            }
            if self.wide.opens == 0
                && self.wide.turn.is_none()
                && let Some((next, _)) = self.wide.aside.front()
            {
                let next = *next;
                self.wide.turn = Some(next);
                match next {
                    WideSender::Client(connection) => {
                        self.back_to_line(connection);
                        self.retry_deferred();
                    }
                    WideSender::Wills => {
                        self.wide.aside.pop_front();
                        self.owner.set_wide_place(WidePlace::Only(next));
                    }
                }
            }
        }
        #[cfg(test)]
        self.check_wide_line();
        self.offer_wide_place(None);
    }

    /// Whether the others still have the core: the last pass did something, or
    /// the sockets have more.
    fn the_others_go_on(&self, now: Instant) -> bool {
        self.wide.others_until.is_some_and(|until| {
            let busy = self.progress != self.wide.looked.1 || crate::net::inline_has_work();
            busy && now < until
        })
    }

    /// Whether the next pass has something to do here that nothing announces:
    /// it follows at once.
    #[inline]
    pub(super) fn wide_line_moves(&self) -> bool {
        !self.wide_line_is_quiet() && self.a_turn_comes()
    }

    #[cold]
    #[inline(never)]
    fn a_turn_comes(&self) -> bool {
        !self.owner.wide_commands_full()
            && (self.wide.others_until.is_some()
                || self.wide.counted != self.owner.wide_commands()
                || (self.wide_turn().is_none()
                    && (self.wide.opens == 0 || !self.a_connect_can_go())))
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
        assert_eq!(self.publishers.len(), self.publishers.iter().count());
        for (sender, packets) in &self.wide.aside {
            let WideSender::Client(connection) = sender else {
                assert!(packets.is_empty(), "the Wills have packets aside");
                continue;
            };
            assert!(packets.iter().all(|input| of(*connection, input)));
            assert!(!packets.is_empty(), "nothing of {connection:?} waits aside");
            assert!(
                self.peers.contains_key(connection),
                "{connection:?} is gone and has packets aside"
            );
        }
        if let Some(WideSender::Client(turn)) = self.wide.turn {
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
