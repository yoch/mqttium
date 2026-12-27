//! The window of a connection: the packet identifiers of the messages that its
//! client was sent at QoS 1 or 2 and has not acknowledged, and the messages
//! that wait for one.
//!
//! It serves a session that ends with its connection, whose messages have no
//! row in a store: what its client acknowledges concerns this table alone. It
//! has no clock and no socket.

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::ids::OutboundPacketId;
use crate::packet::Qos2Ack;

/// The largest window. A client may announce a larger Receive Maximum: the
/// broker does not use it.
pub const MOST_SENT: u16 = 256;

const WORD: u16 = u64::BITS as u16;
const WORDS: usize = (MOST_SENT / WORD) as usize;

/// A set of the identifiers `1..=MOST_SENT`.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Identifiers(pub [u64; WORDS]);

impl Identifiers {
    /// Where `id` stands, if it is one of them.
    const fn place(id: OutboundPacketId) -> Option<(usize, u64)> {
        let index = id.get() - 1;
        if index < MOST_SENT {
            Some(((index / WORD) as usize, 1 << (index % WORD)))
        } else {
            None
        }
    }

    #[must_use]
    pub const fn has(&self, id: OutboundPacketId) -> bool {
        match Self::place(id) {
            Some((word, bit)) => self.0[word] & bit != 0,
            None => false,
        }
    }

    const fn set(&mut self, id: OutboundPacketId, on: bool) {
        if let Some((word, bit)) = Self::place(id) {
            if on {
                self.0[word] |= bit;
            } else {
                self.0[word] &= !bit;
            }
        }
    }

    /// The lowest identifier that is not one of them.
    fn first_free(&self) -> Option<OutboundPacketId> {
        let (word, taken) = (self.0.iter().enumerate()).find(|(_, taken)| **taken != u64::MAX)?;
        let index = u16::try_from(word).ok()? * WORD + taken.trailing_ones() as u16;
        OutboundPacketId::new(index + 1)
    }
}

/// What a client says of a message that it was sent.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Acknowledgement {
    Puback,
    Pubrec,
    Pubcomp,
}

impl Acknowledgement {
    /// Whether MQTT 5 knows this reason code for this packet.
    #[must_use]
    pub const fn accepts(self, reason: u8) -> bool {
        match self {
            Self::Puback | Self::Pubrec => Qos2Ack::Pubrec.accepts(reason),
            Self::Pubcomp => Qos2Ack::Pubcomp.accepts(reason),
        }
    }
}

/// What an acknowledgement does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Acknowledged {
    /// It says nothing of a message that the client was sent.
    Ignored,
    /// The exchange is over, and its identifier is free.
    Over,
    /// The client is owed the PUBREL of this identifier.
    Release,
    /// The packet is not one of the protocol: the connection ends.
    Refused,
}

/// The identifiers of a window, and how far the exchange of each one went.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Exchanges {
    /// How many the client takes at a time, `1..=MOST_SENT`.
    pub size: u16,
    /// Those that hold a message.
    pub sent: Identifiers,
    /// Those of a message at QoS 2.
    pub exact: Identifiers,
    /// Those whose client said PUBREC: a PUBREL was sent.
    pub released: Identifiers,
}

impl Exchanges {
    /// A window of `size` messages, held within `1..=MOST_SENT`.
    #[must_use]
    pub fn new(size: u16) -> Self {
        Self {
            size: size.clamp(1, MOST_SENT),
            sent: Identifiers::default(),
            exact: Identifiers::default(),
            released: Identifiers::default(),
        }
    }

    /// The lowest identifier that is free, for one message more. `None` when
    /// the client holds all that it takes.
    pub fn take(&mut self, exactly_once: bool) -> Option<OutboundPacketId> {
        let id = self.sent.first_free().filter(|id| id.get() <= self.size)?;
        self.sent.set(id, true);
        self.exact.set(id, exactly_once);
        self.released.set(id, false);
        Some(id)
    }

    /// What this acknowledgement of `id` does, and does it. A second PUBREC
    /// asks for the PUBREL again.
    pub fn acknowledge(
        &mut self,
        said: Acknowledgement,
        id: OutboundPacketId,
        reason: u8,
    ) -> Acknowledged {
        if !said.accepts(reason) {
            return Acknowledged::Refused;
        }
        let (exact, released) = (self.exact.has(id), self.released.has(id));
        let expected = match said {
            Acknowledgement::Puback => !exact,
            Acknowledgement::Pubrec => exact && !(released && reason >= 0x80),
            Acknowledgement::Pubcomp => released,
        };
        if !self.sent.has(id) || !expected {
            Acknowledged::Ignored
        } else if said == Acknowledgement::Pubrec && reason < 0x80 {
            self.released.set(id, true);
            Acknowledged::Release
        } else {
            self.give_back(id);
            Acknowledged::Over
        }
    }

    /// The message of `id` did not leave: nothing is expected of the client.
    pub fn give_back(&mut self, id: OutboundPacketId) {
        self.sent.set(id, false);
        self.exact.set(id, false);
        self.released.set(id, false);
    }

    /// How many the client holds.
    #[must_use]
    pub fn held(&self) -> u32 {
        self.sent.0.iter().map(|word| word.count_ones()).sum()
    }
}

/// The exchanges of a connection, and the messages that wait for an identifier,
/// in their order.
#[derive(Debug)]
pub struct Window<M> {
    exchanges: Exchanges,
    line: VecDeque<Waiting<M>>,
}

#[derive(Debug)]
struct Waiting<M> {
    exactly_once: bool,
    message: M,
}

impl<M> Window<M> {
    #[must_use]
    pub fn new(size: u16) -> Self {
        Self {
            exchanges: Exchanges::new(size),
            line: VecDeque::new(),
        }
    }

    /// One message more: with its identifier if it goes now. Otherwise it
    /// waits, as it does behind one that waits.
    pub fn enter(&mut self, exactly_once: bool, message: M) -> Option<(OutboundPacketId, M)> {
        if self.line.is_empty()
            && let Some(id) = self.exchanges.take(exactly_once)
        {
            return Some((id, message));
        }
        self.line.push_back(Waiting {
            exactly_once,
            message,
        });
        None
    }

    /// The first message that waits, if there is an identifier for it.
    pub fn next_ready(&mut self) -> Option<(OutboundPacketId, M)> {
        let id = self.exchanges.take(self.line.front()?.exactly_once)?;
        self.line.pop_front().map(|first| (id, first.message))
    }

    pub fn acknowledge(
        &mut self,
        said: Acknowledgement,
        id: OutboundPacketId,
        reason: u8,
    ) -> Acknowledged {
        self.exchanges.acknowledge(said, id, reason)
    }

    /// The message of `id` did not leave (`Exchanges::give_back`).
    pub fn give_back(&mut self, id: OutboundPacketId) {
        self.exchanges.give_back(id);
    }

    /// Takes out the messages that wait and that `keep` refuses. The others
    /// keep their order.
    pub fn drop_waiting(&mut self, keep: impl Fn(&M) -> bool) -> Vec<M> {
        let mut dropped = Vec::new();
        for _ in 0..self.line.len() {
            let Some(waiting) = self.line.pop_front() else {
                break;
            };
            if keep(&waiting.message) {
                self.line.push_back(waiting);
            } else {
                dropped.push(waiting.message);
            }
        }
        dropped
    }

    /// The places of the line, taken or not.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.line.capacity()
    }

    /// Gives back the memory of a line where nobody waits.
    pub fn shrink(&mut self) {
        if self.line.is_empty() {
            self.line = VecDeque::new();
        }
    }

    /// How many messages wait.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.line.len()
    }

    /// How many messages the client was sent and has not acknowledged.
    #[must_use]
    pub fn held(&self) -> u32 {
        self.exchanges.held()
    }

    /// Whether the client holds all that it takes. It does whenever a message
    /// waits, if whoever frees an identifier calls `next_ready` until it has nothing.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.held() == u32::from(self.exchanges.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Acknowledged::{Ignored, Over, Refused, Release};
    use Acknowledgement::{Puback, Pubcomp, Pubrec};

    fn id(raw: u16) -> OutboundPacketId {
        OutboundPacketId::new(raw).unwrap()
    }

    /// Every packet at every step of an exchange.
    #[test]
    fn each_acknowledgement_at_each_step() {
        let nothing = Exchanges::new(4);
        let (mut one, mut two, mut released) = (nothing, nothing, nothing);
        assert_eq!(one.take(false), Some(id(1)));
        assert_eq!(two.take(true), Some(id(1)));
        assert_eq!(released.take(true), Some(id(1)));
        assert_eq!(released.acknowledge(Pubrec, id(1), 0), Release);
        for (at, said, reason, answer) in [
            (nothing, Puback, 0, Ignored),
            (nothing, Pubrec, 0, Ignored),
            (nothing, Pubrec, 0x80, Ignored),
            (nothing, Pubcomp, 0, Ignored),
            (one, Puback, 0, Over),
            (one, Puback, 0x10, Over),
            (one, Puback, 0x97, Over),
            (one, Pubrec, 0, Ignored),
            (one, Pubrec, 0x80, Ignored),
            (one, Pubcomp, 0, Ignored),
            (two, Puback, 0, Ignored),
            (two, Pubrec, 0x10, Release),
            (two, Pubrec, 0x80, Over),
            (two, Pubcomp, 0, Ignored),
            (released, Puback, 0, Ignored),
            (released, Pubrec, 0, Release),
            (released, Pubrec, 0x80, Ignored),
            (released, Pubcomp, 0, Over),
            (released, Pubcomp, 0x92, Over),
        ] {
            let mut after = at;
            let case = (said, reason);
            assert_eq!(after.acknowledge(said, id(1), reason), answer, "{case:?}");
            match answer {
                Over => assert_eq!(after, nothing, "{case:?}"),
                Release => assert_eq!(after, released, "{case:?}"),
                Ignored | Refused => assert_eq!(after, at, "{case:?}"),
            }
            // An identifier that holds nothing.
            for other in [2, 5, MOST_SENT + 1, u16::MAX] {
                let mut after = at;
                assert_eq!(after.acknowledge(said, id(other), reason), Ignored);
                assert_eq!(after, at);
            }
            for (said, reason) in [(Puback, 1), (Pubrec, 0x92), (Pubcomp, 0x80)] {
                let mut after = at;
                assert_eq!(after.acknowledge(said, id(1), reason), Refused);
                assert_eq!(after, at);
            }
        }
    }

    #[test]
    fn a_window_gives_each_identifier_once() {
        for (asked, size) in [
            (0, 1),
            (1, 1),
            (5, 5),
            (64, 64),
            (65, 65),
            (256, 256),
            (999, 256),
        ] {
            let mut window = Exchanges::new(asked);
            let given: Vec<_> = core::iter::from_fn(|| window.take(true)).collect();
            assert!(given.iter().map(|id| id.get()).eq(1..=size), "{asked}");
            assert_eq!(window.held(), u32::from(size));
            let last = given[usize::from(size) / 2];
            window.give_back(last);
            assert_eq!(window.take(false), Some(last));
            assert_eq!(window.take(false), None);
        }
    }

    /// The messages leave in their order, whatever their QoS, and one that waits
    /// is passed by none.
    #[test]
    fn the_line_keeps_its_order() {
        let mut window = Window::new(2);
        assert_eq!(window.enter(false, 'a'), Some((id(1), 'a')));
        assert_eq!(window.enter(true, 'b'), Some((id(2), 'b')));
        for (exactly_once, message) in [(true, 'c'), (false, 'd'), (false, 'e'), (true, 'f')] {
            assert_eq!(window.enter(exactly_once, message), None);
        }
        assert_eq!(window.next_ready(), None);
        assert_eq!(window.acknowledge(Pubrec, id(2), 0), Release);
        assert_eq!(window.next_ready(), None, "a PUBREC frees nothing");
        assert_eq!(window.acknowledge(Puback, id(1), 0), Over);
        assert_eq!(window.enter(false, 'g'), None, "behind those that wait");
        assert_eq!(window.next_ready(), Some((id(1), 'c')));
        assert_eq!(window.drop_waiting(|message| *message != 'e'), ['e']);
        assert_eq!((window.waiting(), window.held()), (3, 2));
        assert_eq!(window.acknowledge(Pubcomp, id(2), 0), Over);
        assert_eq!(window.next_ready(), Some((id(2), 'd')));
        // It did not leave.
        window.give_back(id(2));
        assert_eq!(window.next_ready(), Some((id(2), 'f')));
        assert_eq!(window.drop_waiting(|_| false), ['g']);
        assert_eq!(window.next_ready(), None);
        assert_eq!(window.acknowledge(Puback, id(2), 0), Ignored, "at QoS 2");
        assert_eq!(window.acknowledge(Pubrec, id(2), 0x80), Over);
        assert_eq!(window.enter(false, 'h'), Some((id(2), 'h')));
    }
}
