//! Messages for the receivers connected then, which have no row in a store: the
//! memory that they take, and how far the output of a connection has got with
//! them.
//!
//! Nobody reports a message that has left. Whoever ends the last frame of a
//! message frees it, and says what comes back ([`LiveFrame::end`]). Whoever
//! writes to a connection says how far its output has got ([`OutputMark`]).

use crate::ids::{ConnectionKey, DeliveryId, OperationId};
use crate::message_expiry::MessageExpiry;
use crate::packet::{Qos, SharedBytes};
use crate::properties::{CopyProperties, PublishProperties};
use crate::pubsub::{LiveOrigin, Qos0Origin, VolatilePublicationId};
use crate::subscription_id::GroupCopy;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicU32, Ordering::Relaxed};

/// What each receiver of a live message counts beside the topic and the
/// properties its packet carries: the start of that packet, and its records
/// in the queue of its owner and in that of its connection.
pub const RECEIVER_BYTES: u64 = 320;

/// What the packet of a message carries beside its payload.
#[must_use]
pub fn heading_bytes(topic: &SharedBytes, properties: Option<&PublishProperties>) -> u64 {
    (topic.len() + properties.map_or(0, PublishProperties::wire_len)) as u64
}

/// A message for its connected receivers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LiveMessage {
    /// The revision of the access policy they were chosen under
    /// (`Owner::access_revision`): once it is replaced, each is judged again
    /// as the message leaves.
    pub access_revision: u64,
    pub origin: LiveOrigin,
    pub topic: SharedBytes,
    pub payload: SharedBytes,
    pub expiry: Option<MessageExpiry>,
    pub properties: CopyProperties,
}

impl LiveMessage {
    /// What each of its receivers counts.
    #[must_use]
    pub fn part(&self) -> u64 {
        RECEIVER_BYTES + (self.topic.len() + self.properties.most()) as u64
    }

    /// Which of its `count` receivers is served first when there is no room
    /// for all. It changes from one message to the next, so that a queue that
    /// stays full does not always leave out the same ones.
    #[must_use]
    pub fn first(&self, count: usize) -> usize {
        let of = |operation: OperationId| operation.sequence().get();
        let turn = match self.origin {
            LiveOrigin::Volatile { publication } => publication.ingress_order,
            LiveOrigin::Will { will: operation }
            | LiveOrigin::Copy {
                consumed: operation,
            } => of(operation),
            LiveOrigin::Broker { .. } => 0,
        };
        usize::try_from(turn % count as u64).unwrap_or(0)
    }

    /// What it counts with `receivers`: its payload once.
    #[must_use]
    pub fn bytes(&self, receivers: usize) -> u64 {
        (receivers as u64)
            .saturating_mul(self.part())
            .saturating_add(self.payload.len() as u64)
    }
}

/// The two lines of live messages of a client. Each has its own memory, and says
/// apart how far the output of the connection has got with it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Line {
    /// Those sent at QoS 0.
    AtMostOnce,
    /// Those sent at QoS 1 and 2 in a session that ends with its connection,
    /// which runs their exchanges. They wait for the client: a message at QoS 0
    /// passes them.
    Exchanges,
}

/// A live message that its receivers share. Its payload is in memory once,
/// whatever their number, and is counted once, until the last of them is done
/// with it. Each counts its part beside it.
#[derive(Debug)]
pub struct LiveContent {
    message: LiveMessage,
    /// What each receiver counts (`LiveMessage::part`).
    part: u64,
    /// Which line its receivers have it in.
    line: Line,
    /// A store has it too, and counts it.
    stored: bool,
    /// The frames that carry it.
    writing: AtomicU32,
}

impl From<LiveMessage> for LiveContent {
    fn from(message: LiveMessage) -> Self {
        Self::new(message, Line::AtMostOnce, false)
    }
}

impl PartialEq for LiveContent {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message
    }
}
impl Eq for LiveContent {}

impl LiveContent {
    fn new(message: LiveMessage, line: Line, stored: bool) -> Self {
        Self {
            part: message.part(),
            message,
            line,
            stored,
            writing: AtomicU32::new(0),
        }
    }

    /// For receivers whose connections run their exchanges. `stored`: a store
    /// has the message too.
    #[must_use]
    pub fn of_exchanges(message: LiveMessage, stored: bool) -> Self {
        Self::new(message, Line::Exchanges, stored)
    }

    #[must_use]
    pub fn message(&self) -> &LiveMessage {
        &self.message
    }

    /// What a receiver counts, with the payload if it is the only one.
    #[must_use]
    pub fn place(&self, alone: bool) -> u64 {
        self.part
            + if alone {
                self.message.payload.len() as u64
            } else {
                0
            }
    }

    /// What a frame of it adds to the output of its connection.
    #[must_use]
    pub fn carried(&self) -> u64 {
        self.place(true) - RECEIVER_BYTES
    }

    /// A frame of it is given to a connection ([`LiveFrame::Shared`]). Returns
    /// what it adds to what is being written: the payload with the first one.
    #[must_use]
    pub fn given(&self) -> u64 {
        self.place(self.writing.fetch_add(1, Relaxed) == 0)
    }

    /// One of its receivers is done with it. Returns what comes back: the
    /// payload with the last one.
    #[must_use]
    pub fn leave(self: Arc<Self>) -> u64 {
        let part = self.part;
        Arc::into_inner(self).map_or(part, |last| last.place(true))
    }

    /// What the message counts for all its receivers together, `bytes` for it.
    #[must_use]
    pub fn once(&self, bytes: u64) -> Held {
        let counts = u64::from(!self.stored);
        Held {
            bytes,
            messages: counts,
            payload: counts * self.message.payload.len() as u64,
        }
    }

    /// `leave`, for a message of `Line::Exchanges`.
    #[must_use]
    pub fn leave_exchanges(self: Arc<Self>) -> Held {
        let bytes = self.part;
        let one = Held {
            bytes,
            ..Held::default()
        };
        Arc::into_inner(self).map_or(one, |last| last.once(last.place(true)))
    }
}

/// What messages of `Line::Exchanges` take of the memory, or give back.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Held {
    pub bytes: u64,
    /// The messages that no store has, each once whatever its receivers.
    pub messages: u64,
    /// The bytes of their payloads.
    pub payload: u64,
}

impl Held {
    /// What was added since it was `before`.
    #[must_use]
    pub const fn since(self, before: Self) -> Self {
        Self {
            bytes: self.bytes.wrapping_sub(before.bytes),
            messages: self.messages.wrapping_sub(before.messages),
            payload: self.payload.wrapping_sub(before.payload),
        }
    }
}

impl core::ops::AddAssign for Held {
    fn add_assign(&mut self, more: Self) {
        self.bytes = self.bytes.wrapping_add(more.bytes);
        self.messages = self.messages.wrapping_add(more.messages);
        self.payload = self.payload.wrapping_add(more.payload);
    }
}

/// The frame of a live message, for one of its receivers: what it holds of the
/// memory of these messages, until its `end`.
///
/// A copy of an effect has a copy of it. Only one of them ends.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum LiveFrame {
    /// The publication went to its one receiver at once: `bytes` is all that it
    /// counts.
    Whole {
        publication: VolatilePublicationId,
        bytes: u64,
    },
    /// The message waited for its turn: the part of one receiver, once it is
    /// [`LiveContent::given`].
    Shared(Arc<LiveContent>),
}

/// What comes back when frames end.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Freed {
    /// To the memory of the live messages.
    pub memory: u64,
    /// To what may be written at once: a payload that waits for another
    /// receiver is still in memory.
    pub writing: u64,
    /// To the memory of the exchanges (`Line::Exchanges`).
    pub exchanges: Held,
}

impl core::ops::AddAssign for Freed {
    fn add_assign(&mut self, more: Self) {
        self.memory = self.memory.wrapping_add(more.memory);
        self.writing = self.writing.wrapping_add(more.writing);
        self.exchanges += more.exchanges;
    }
}

impl LiveFrame {
    #[must_use]
    pub fn origin(&self) -> LiveOrigin {
        match self {
            Self::Whole { publication, .. } => LiveOrigin::Volatile {
                publication: *publication,
            },
            Self::Shared(content) => content.message.origin,
        }
    }

    #[must_use]
    pub fn line(&self) -> Line {
        match self {
            Self::Whole { .. } => Line::AtMostOnce,
            Self::Shared(content) => content.line,
        }
    }

    /// What it adds to the output of its connection.
    #[must_use]
    pub fn carried(&self) -> u64 {
        match self {
            Self::Whole { bytes, .. } => *bytes - RECEIVER_BYTES,
            Self::Shared(content) => content.carried(),
        }
    }

    /// It ends, written or not. By whoever ends it, in the act that
    /// frees the message: nothing is counted that is no longer in memory.
    #[must_use]
    pub fn end(self) -> Freed {
        match self {
            Self::Whole { bytes, .. } => Freed {
                memory: bytes,
                writing: bytes,
                exchanges: Held::default(),
            },
            Self::Shared(content) if content.line == Line::Exchanges => Freed {
                exchanges: content.leave_exchanges(),
                ..Freed::default()
            },
            Self::Shared(content) => Freed {
                writing: content.place(content.writing.fetch_sub(1, Relaxed) == 1),
                memory: content.leave(),
                exchanges: Held::default(),
            },
        }
    }
}

/// A message for one receiver at QoS 1 or 2 whose connection runs its exchanges
/// (`Line::Exchanges`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LivePlace {
    pub content: Arc<LiveContent>,
    pub connection: ConnectionKey,
    pub qos: Qos,
    pub retain: bool,
    /// None: the copy is for its own subscriptions.
    pub group: Option<GroupCopy>,
    /// The owner asks to be told once the output has got so far
    /// (`Input::ExchangesGone`), at once if it has already. A newer point takes
    /// the place of the one before.
    pub tell: Option<OutputMark>,
}

/// Of which message a frame at QoS 0 is.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Qos0Frame {
    /// Nobody reports its end to the owner (`Effect::AwaitOutput`).
    Live(LiveFrame),
    /// A stored one. It has a window of its own, and the report of each of its
    /// frames.
    Stored {
        delivery: DeliveryId,
        operation: OperationId,
    },
}

impl Qos0Frame {
    #[must_use]
    pub fn origin(&self) -> Qos0Origin {
        match self {
            Self::Live(live) => Qos0Origin::Live(live.origin()),
            Self::Stored {
                delivery,
                operation,
            } => Qos0Origin::Consumed {
                delivery: *delivery,
                operation: *operation,
            },
        }
    }

    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(self, Self::Live(_))
    }
}

/// How far the live messages have got on a connection: how many, and their
/// bytes ([`LiveFrame::carried`]), since it began.
///
/// The two are read and written together, in one word: with a new number and
/// former bytes, the core could find no room and sleep beside some. Each starts
/// again from zero past its end, by itself. Only the distance between two marks
/// has a meaning. It is short: a connection has no more than `QOS0_WINDOW`
/// messages in its output.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct OutputMark(u64);

impl OutputMark {
    const MESSAGES: u32 = 48;
    /// One bit is left between the two, for a flag of whoever keeps a mark.
    const BYTES: u64 = (1 << 47) - 1;
    /// The bit that is clear in every mark.
    pub const FLAG: u64 = 1 << 47;

    #[must_use]
    pub const fn new(messages: u16, bytes: u64) -> Self {
        Self((messages as u64) << Self::MESSAGES | (bytes & Self::BYTES))
    }

    #[must_use]
    pub const fn to_bits(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn from_bits(bits: u64) -> Self {
        Self(bits & !Self::FLAG)
    }

    #[must_use]
    pub const fn messages(self) -> u16 {
        (self.0 >> Self::MESSAGES) as u16
    }

    const fn bytes(self) -> u64 {
        self.0 & Self::BYTES
    }

    /// `messages` further, and `bytes`.
    #[must_use]
    pub const fn plus(self, messages: u16, bytes: u64) -> Self {
        Self::new(
            self.messages().wrapping_add(messages),
            self.bytes().wrapping_add(bytes),
        )
    }

    /// `messages` less, and `bytes`.
    #[must_use]
    pub const fn minus(self, messages: u16, bytes: u64) -> Self {
        Self::new(
            self.messages().wrapping_sub(messages),
            self.bytes().wrapping_sub(bytes),
        )
    }

    /// The messages and the bytes since `before`, which it has reached.
    #[must_use]
    pub const fn since(self, before: Self) -> (u16, u64) {
        let left = self.minus(before.messages(), before.bytes());
        (left.messages(), left.bytes())
    }

    /// Whether it is `point` or further, in messages and in bytes.
    #[must_use]
    pub const fn reaches(self, point: Self) -> bool {
        let (messages, bytes) = self.since(point);
        messages <= u16::MAX / 2 && bytes <= Self::BYTES / 2
    }

    /// Where half of what lies between it and `given` has left, rounded up in
    /// messages and in bytes: never beyond `given`.
    #[must_use]
    pub const fn half_way(self, given: Self) -> Self {
        let (messages, bytes) = given.since(self);
        self.plus(messages.div_ceil(2), bytes.div_ceil(2))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{ConnectionGeneration, SessionId};
    use crate::pubsub::VolatilePublicationId;

    /// Each part of a mark starts again by itself: when the bytes pass their
    /// end, the messages do not move, and the flag stays clear.
    #[test]
    fn a_part_that_starts_again_leaves_the_other() {
        let end = OutputMark::new(7, OutputMark::BYTES);
        let next = end.plus(1, 1);
        assert_eq!(next, OutputMark::new(8, 0));
        assert_eq!(next.since(end), (1, 1));
        assert_eq!(next.minus(1, 1), end);
        assert!(next.reaches(end) && !end.reaches(next));
        let last = OutputMark::new(u16::MAX, 5);
        assert_eq!(last.plus(1, 1), OutputMark::new(0, 6));
        assert_eq!(last.plus(1, 1).since(last), (1, 1));
        for mark in [end, next, last, last.plus(1, 1)] {
            assert_eq!(mark.to_bits() & OutputMark::FLAG, 0);
            let kept = OutputMark::from_bits(mark.to_bits() | OutputMark::FLAG);
            assert_eq!(kept, mark);
        }
    }

    /// The point where half has left is reached at the latest with the last
    /// message, whatever their lengths, and not before one has left.
    #[test]
    fn half_way_is_never_beyond_what_was_given() {
        let start = OutputMark::new(u16::MAX, OutputMark::BYTES - 10);
        for (messages, bytes) in [(1, 64), (4, 256 * 1024 + 3), (224, 224), (3, 0)] {
            let given = start.plus(messages, bytes);
            let point = start.half_way(given);
            assert!(given.reaches(point), "{messages} messages of {bytes}");
            assert!(!start.reaches(point), "{messages} messages of {bytes}");
        }
        assert_eq!(start.half_way(start), start);
    }

    fn content(payload: usize) -> Arc<LiveContent> {
        Arc::new(message(payload).into())
    }

    fn message(payload: usize) -> LiveMessage {
        let source = ConnectionKey {
            session: SessionId::new(1),
            generation: ConnectionGeneration::new(1),
        };
        LiveMessage {
            access_revision: 0,
            origin: LiveOrigin::Volatile {
                publication: VolatilePublicationId {
                    source,
                    ingress_order: 1,
                },
            },
            topic: SharedBytes::copy_from(b"t", 1).unwrap(),
            payload: SharedBytes::copy_from(&alloc::vec![0; payload], payload).unwrap(),
            expiry: None,
            properties: CopyProperties::default(),
        }
    }

    /// The payload of a message for two comes back with the second, whichever
    /// that is. The parts of each come back with it.
    #[test]
    fn a_content_for_two_is_freed_by_the_second() {
        let part = RECEIVER_BYTES + 1;
        let both = content(1_000);
        assert_eq!(both.given(), part + 1_000);
        assert_eq!(both.given(), part, "the payload is counted once");
        let first = LiveFrame::Shared(both.clone());
        let second = LiveFrame::Shared(both);
        assert_eq!((first.carried(), second.carried()), (1_001, 1_001));
        // Whichever ends first.
        let part_only = Freed {
            memory: part,
            writing: part,
            exchanges: Held::default(),
        };
        assert_eq!(second.end(), part_only);
        let whole = Freed {
            memory: part + 1_000,
            writing: part + 1_000,
            exchanges: Held::default(),
        };
        assert_eq!(first.end(), whole);
    }

    /// A payload that waits for another receiver is no longer being written,
    /// and is still in memory.
    #[test]
    fn a_content_that_still_waits_stays_in_memory() {
        let part = RECEIVER_BYTES + 1;
        let waits = content(1_000);
        assert_eq!(waits.given(), part + 1_000);
        let frame = LiveFrame::Shared(waits.clone());
        let freed = Freed {
            memory: part,
            writing: part + 1_000,
            exchanges: Held::default(),
        };
        assert_eq!(frame.end(), freed);
        assert_eq!(waits.given(), part + 1_000);
        assert_eq!(waits.leave(), part + 1_000);
    }

    /// What the messages of exchanges take comes back to their own memory. Each
    /// is counted once, with the last of its receivers, and not where a store
    /// counts it.
    #[test]
    fn the_content_of_an_exchange_has_an_account_of_its_own() {
        let part = RECEIVER_BYTES + 1;
        for (stored, count) in [(false, 1), (true, 0)] {
            let both = Arc::new(LiveContent::of_exchanges(message(1_000), stored));
            let first = LiveFrame::Shared(both.clone());
            let second = LiveFrame::Shared(both);
            assert_eq!(first.line(), Line::Exchanges);
            let freed = |bytes, messages| Freed {
                exchanges: Held {
                    bytes,
                    messages,
                    payload: 1_000 * messages,
                },
                ..Freed::default()
            };
            assert_eq!(second.end(), freed(part, 0));
            assert_eq!(first.end(), freed(part + 1_000, count));
        }
    }
}
