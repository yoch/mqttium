//! Hierarchical subscriptions and outgoing QoS 1/2 under the same owner authority.
pub(super) use super::connections::Connection;
use super::connections::{Connections, Read};
pub(super) use super::deliveries::Delivery;
use super::deliveries::{
    CLIENT_BYTES, CLIENT_MOST, ClaimAnswers, Deliveries, Holder, Phase, REPORT_BYTES, Room, Sent,
    SessionDeliveries,
};
use super::*;
use crate::contract::command::{
    ClaimDelivery, ConsumeDelivery, ExpireDelivery, FinishDelivery, UpdateSubscriptions,
};
use crate::contract::ids::{ContinuationId, OutboundPacketId};
pub use crate::contract::live::{Freed, LiveMessage, RECEIVER_BYTES};
use crate::contract::live::{LiveContent, LiveFrame, OutputMark, Qos0Frame, heading_bytes};
use crate::contract::outcome::OpenedReplays;
use crate::contract::packet::Qos2Ack;
use crate::contract::pubsub::{
    DeliveryClaim, DeliveryDiscardReason, FilterResults, GrantedSubscriptionChange, LiveOrigin,
    MAX_FILTERS, PubackTarget, Qos0DropReason, Qos0Origin, VolatilePublicationId, WORK_PAGE_LIMIT,
    WorkCursor, WorkItem,
};
use crate::contract::subscription_id::GroupCopy;
use crate::contract::wide::WideRetainedQos0;
use crate::contract::window::Acknowledgement;
use alloc::collections::{BTreeSet, BinaryHeap, VecDeque};

mod retained;
use retained::RetainedList;

// Isolated transition mutants. Production builds retain these false values.
const MUTANT_EARLY_PI_RELEASE: bool = false;
const MUTANT_IGNORE_OCCUPIED_PI: bool = false;
const MUTANT_STALE_OUTGOING_FRAME_RESULT: bool = false;

#[derive(Debug)]
pub(super) struct Control {
    pub(super) session: SessionId,
    pub(super) session_revision: Revision,
    pub(super) connection: ConnectionKey,
    pub(super) packet_id: InboundPacketId,
    pub(super) packet: InboundPacket,
    pub(super) results: FilterResults,
    pub(super) changes: BoundedVec<GrantedSubscriptionChange>,
    /// The filters that its session does not hold yet.
    pub(super) adds: usize,
    /// The number of all the subscriptions that it names: the one the owner
    /// held when it sent it.
    pub(super) sent: Revision,
    pub(super) in_flight: InFlight,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct RetainedFlight {
    publication: PublicationId,
    origin: VolatilePublicationId,
    in_flight: InFlight,
    /// The operation of its first issue: its place in the order.
    place: OperationId,
    retired: bool,
    /// A newer value of its topic is stored: fenced, it is not issued again.
    outdated: bool,
    /// How many of its receivers were told then that no copy comes.
    spared: usize,
    /// The clients whose SUBSCRIBE, stored meanwhile, asked for the value
    /// of its topic, in order. The store gave them the previous one: a second
    /// issue goes to them too, unless they had a later message meanwhile and
    /// would end on this one.
    noted: alloc::vec::Vec<Note>,
    /// The sessions its recipe stores a delivery for, at the revision it
    /// matched: on its commit, those that still exist at that revision
    /// owe a scan, and the step names them, also when the commit is known
    /// from a resolution, which names no target.
    pub(super) targets: alloc::boxed::Box<[super::routing::Selected]>,
    /// The retained PUBLISH it stores: a fenced command is issued again
    /// from it (record 0071). Its topic and payload are shared, not copied.
    packet: InboundPacket,
    /// The message has a record of its loss: the store's refusal adds one for
    /// the receivers that it owed it to only.
    loss_recorded: bool,
}

/// A client of `RetainedFlight::noted`. It leaves once it had a later message
/// of the same publisher ([MQTT-4.6.0-6] of MQTT 3.1.1, [MQTT-4.6.0-5] of MQTT
/// 5.0).
#[derive(Clone, PartialEq, Eq, Debug)]
struct Note {
    session: SessionId,
    /// The place of the first later retained message, of another publisher,
    /// that it had at once. It gets those after it too, at once or as a copy:
    /// if one of them is stored in the end, it is the value.
    had: Option<OperationId>,
    /// The commands of the later messages of the same publisher that it gets
    /// once they are stored, at QoS 1 or 2 or a Will, and that have no answer.
    awaited: alloc::vec::Vec<OperationId>,
}

impl RetainedFlight {
    /// Records that `receivers` of the message, those that the store owed it
    /// to or others, do not get it; for none, unless it has a record already.
    fn dropped(
        &self,
        receivers: usize,
        reason: Qos0DropReason,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        if self.loss_recorded && receivers == 0 {
            return Ok(());
        }
        draft.emit(|| Effect::Qos0Dropped {
            origin: Qos0Origin::Live(LiveOrigin::Volatile {
                publication: self.origin,
            }),
            target: None,
            receivers: number(receivers),
            reason,
        })?;
        Ok(())
    }

    /// Those that the store owes it to.
    fn owed(&self) -> usize {
        self.targets.len() + self.spared
    }
}

/// `receivers` as an effect tells them.
pub(super) fn number(receivers: usize) -> u32 {
    u32::try_from(receivers).unwrap_or(u32::MAX)
}

/// What the packet of a message carries: what a QoS 1 or 2 message counts
/// while it is loaded for one receiver.
pub(super) fn carried_bytes(
    topic: &SharedBytes,
    payload: &SharedBytes,
    properties: Option<&PublishProperties>,
) -> u64 {
    payload.len() as u64 + heading_bytes(topic, properties)
}

/// Whether a message that counts `bytes` has room beside `taken` in a part of
/// `limit`. Beside half of it, it always has: no release might ever make room
/// for one longer than what is left.
fn has_room(limit: u64, taken: u64, bytes: u64) -> bool {
    bytes == 0 || taken <= limit / 2 || taken.saturating_add(bytes) <= limit
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Volatile {
    pub(super) shared: alloc::sync::Arc<LiveContent>,
    pub(super) target: SessionId,
    pub(super) connection: Option<ConnectionKey>,
    /// The RETAIN bit of its frame.
    pub(super) retain: bool,
    /// As in `LiveQos0Target`.
    pub(super) group: Option<GroupCopy>,
}

/// What a message published at QoS 0 gives its connected receivers.
#[derive(Debug)]
pub(super) enum Live {
    /// Their places in the queue of this owner, those to serve first in front
    /// if it is `short` of room for all, and the continuation that serves
    /// them, a new one if none runs.
    Queued {
        items: alloc::vec::Vec<Volatile>,
        continuation: Option<ContinuationId>,
        short: bool,
    },
    /// It waits behind an earlier message of its publisher on its topic.
    Behind(alloc::boxed::Box<super::qos0_queue::Behind>),
}

impl Live {
    /// Whether it goes to `session`: its clients are in order, unless some are
    /// to be served first.
    fn reaches(&self, session: SessionId) -> bool {
        match self {
            Self::Queued { items, short, .. } if *short => {
                items.iter().any(|to| to.target == session)
            }
            Self::Queued { items, .. } => {
                (items.binary_search_by_key(&session, |to| to.target)).is_ok()
            }
            Self::Behind(waits) => waits.batch().reaches(session),
        }
    }
}

impl Volatile {
    fn message(&self) -> &LiveMessage {
        self.shared.message()
    }

    fn expiry(&self) -> Option<MessageExpiry> {
        self.message().expiry
    }
}

/// Volatile QoS 0 frames the owner lets one connection have emitted and
/// not yet written, failed or refused (record 0063). The output queue of a
/// connection is bounded and drops a QoS 0 frame it cannot hold: the owner
/// emits a window and the next frames as these leave (`Lane`). The
/// product's queue has 256 places; the window leaves thirty-two of them to
/// acknowledgements and to QoS 1 and 2 publications. It is several times
/// what one publisher adds in a turn of the runtime, so a connection that
/// fell behind catches up.
pub const QOS0_WINDOW: usize = 224;

/// The bytes of these frames that end the window before their number does:
/// messages of 1 KiB fill both. Below it one more message leaves, whatever its
/// length. What is being written cannot give way to another message, so the
/// limit of a connection grows only with what it takes. The owner looks at it
/// once in a turn of the runtime, so a connection gets in one what it may have
/// in flight. One that was given as much as its limit, and has written it all
/// while others waited for it, may have twice as much the next time, as far as
/// `VolatileQueue::free` goes. It is back here once nothing is left for it.
///
/// Written means that the system has taken it, not that the client has read it.
/// So the limit of a client that reads nothing grows too, to these bytes and as
/// many as the system keeps for it at most.
pub(super) const QOS0_BYTES: u64 = 256 * 1024;

/// Product cap on the outgoing QoS 1/2 PUBLISH window negotiated with each peer.
pub const MAX_OUTGOING_WINDOW: u16 = 256;

/// Volatile QoS 0 messages kept waiting for the window of one connection.
/// Past it the oldest is dropped with `OutputSaturated`.
pub(super) const QOS0_PARKED: usize = 1_024;

/// From that number on, a lane asks its output for the first place and not for
/// half of the window: what it does not know of does not cost it a message.
const QOS0_PRESSED: usize = QOS0_PARKED - QOS0_WINDOW / 2;

/// Consumed QoS 0 deliveries one connection may have being written. Each
/// is consumed in the store before its frame is emitted, so its frame must
/// find a place in the output queue.
pub const QOS0_CONSUMED_WINDOW: usize = 16;

/// The live messages of a connection: all that it was given since it began, and
/// how far its output had got when it was last asked.
///
/// Nobody reports a message that has left, and the output is asked only when
/// one has to wait (`Effect::AwaitOutput`). So what is said here to be written
/// is that, or more.
#[derive(Clone, Copy, Debug)]
struct LiveSent {
    session: SessionId,
    given: OutputMark,
    gone: OutputMark,
}

impl LiveSent {
    /// Whether its window takes one more frame, with at most `bytes` in flight.
    fn has_window(self, bytes: u64) -> bool {
        let (frames, writing) = self.given.since(self.gone);
        usize::from(frames) < QOS0_WINDOW && writing < bytes
    }

    /// The point of its output from which it does, at most `bytes` in flight.
    fn first_place(self, bytes: u64) -> OutputMark {
        const LAST: u16 = QOS0_WINDOW as u16 - 1;
        let (frames, writing) = self.given.since(self.gone);
        let over = writing.saturating_sub(bytes.saturating_sub(1));
        (self.gone).plus(frames.saturating_sub(LAST), over)
    }
}

/// The volatile deliveries that wait for the window of a connection, oldest
/// first. There is a lane only while some do, or while it waits for something.
#[derive(Debug, Default)]
struct Lane {
    /// How many bytes it may have in flight, if that is more than `QOS0_BYTES`.
    grown: u64,
    parked: VecDeque<Volatile>,
    /// The bytes that wait.
    waiting: u64,
    /// Whether the lane is in `VolatileQueue::ready`.
    ready: bool,
    /// The point that it has asked its output for, until the answer comes.
    asked: Option<OutputMark>,
    /// Whether it is closed: nothing leaves it (`Qos0Hold`).
    held: bool,
}

impl Lane {
    /// Whether the oldest that waits is to be looked at, with what it waits for
    /// out of the way: the lane is not among those to serve already.
    fn rests(&self) -> bool {
        !self.parked.is_empty() && !self.ready
    }

    /// If nothing waits any more, and nobody asks for the output to be empty
    /// (`VolatileQueue::rests_at`), it is a client at rest again now.
    fn shrinks(&mut self) {
        if self.parked.is_empty() {
            self.grown = 0;
        }
    }
}

/// Tests: a connection, what it was given, how far its output had got, and
/// whether its lane waits for it.
#[cfg(test)]
pub(super) type LaneMarks = (ConnectionGeneration, OutputMark, OutputMark, bool);

/// Messages lost for want of room, not told yet (`Qos0Dropped`).
#[derive(Debug)]
pub(super) struct Lost {
    /// That of the first one.
    pub(super) origin: LiveOrigin,
    /// Its receiver, if it is alone.
    pub(super) target: Option<SessionId>,
    pub(super) receivers: u32,
    pub(super) reason: Qos0DropReason,
}

/// While a session is connected, the messages published at QoS 0 reach it
/// by the lane of its connection only. Connected means that whoever sends to
/// its connection knows it (`Owner::settled_connection`). The store holds one
/// for it in two cases: a message committed while it was not connected, and a
/// copy of a retained value that its SUBSCRIBE gave it. Both are older than
/// every message that enters the lane afterwards, and a client keeps the last
/// value it reads (MQTT-4.6.0-5 of MQTT 5, MQTT-4.6.0-6 of 3.1.1): the lane
/// stays closed until the reads have passed these rows and no message to be
/// sent at QoS 0 waits among those read. The revision of their commit is not
/// known: they are the rows up to that of the store when a read begun after
/// them brings its first page. Nothing is counted: a row refused, expired or
/// purged is one that no read finds.
#[derive(Debug, Default)]
pub(super) struct Qos0Hold {
    /// Whether there may be such rows.
    stored: bool,
    /// A read from the first row has begun since the last one was said.
    asked: bool,
    /// Its bound: the revision of the store at its first page.
    up_to: Option<Revision>,
    /// The reads of this connection have passed the bound.
    passed: bool,
    /// A command submitted before the session came back, or a retained replay
    /// under way, may still store one for it, or it is owed a SUBACK
    /// (`Owner::stored_qos0_open`).
    awaits: bool,
}

#[derive(Debug)]
pub(super) struct VolatileQueue {
    /// How many may wait.
    capacity: usize,
    pending: VecDeque<Volatile>,
    /// For each connection that was given a message.
    sent: SeqMap<ConnectionGeneration, LiveSent>,
    lanes: SeqMap<ConnectionGeneration, Lane>,
    /// The lanes whose oldest waiting delivery is to be looked at: it leaves, is
    /// dropped, or waits for the output. Each is served one delivery in its
    /// turn.
    ready: VecDeque<ConnectionGeneration>,
    parked_len: usize,
    /// What those that wait in a lane weigh, each as if no other shared its
    /// payload.
    parked_bytes: u64,
    /// What the live messages in memory count, waiting or being written.
    bytes: u64,
    /// What those being written count, a payload that they share once.
    writing: u64,
    /// All that has come back from those who write, as they last said it. It is
    /// out of the two above.
    freed: Freed,
    /// What the continuation has to tell before it serves.
    lost: VecDeque<Lost>,
    /// Those that wait and have an expiry. That of a frame is judged by whoever
    /// writes it.
    expiring_count: usize,
}

impl VolatileQueue {
    fn new(capacity: usize, max_sessions: usize) -> Self {
        Self {
            capacity,
            pending: VecDeque::new(),
            sent: SeqMap::with_limit(max_sessions),
            lanes: SeqMap::with_limit(max_sessions),
            ready: VecDeque::new(),
            parked_len: 0,
            parked_bytes: 0,
            bytes: 0,
            writing: 0,
            freed: Freed::default(),
            lost: VecDeque::new(),
            expiring_count: 0,
        }
    }

    /// Those that wait.
    pub(super) fn len(&self) -> usize {
        self.pending.len() + self.parked_len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Of the `count` receivers of one more message, how many the queue has
    /// room for within `limit` bytes: its `payload` once and a `part` each.
    /// With no message in memory, it takes one whatever it counts: nothing that
    /// leaves would ever make room for a message longer than the limit.
    fn room(&self, count: usize, payload: u64, part: u64, limit: u64) -> usize {
        let left = limit.saturating_sub(self.taken_bytes().saturating_add(payload));
        count
            .min(self.capacity - self.len())
            .min(usize::try_from(left / part).unwrap_or(usize::MAX))
            .max(usize::from(self.taken_bytes() == 0 && count > 0))
    }

    fn taken_bytes(&self) -> u64 {
        self.bytes
    }

    /// All that has come back from those who write, `freed` since the start.
    fn freed(&mut self, freed: Freed) {
        let before = core::mem::replace(&mut self.freed, freed);
        let left = |bytes: u64, now: u64, before| bytes.saturating_sub(now.wrapping_sub(before));
        self.bytes = left(self.bytes, freed.memory, before.memory);
        self.writing = left(self.writing, freed.writing, before.writing);
    }

    /// What the connections may still have in flight beyond `QOS0_BYTES` each:
    /// half of `limit` for them all, so that the other half stays for what
    /// waits, which gives way. One gets no more than what it leaves: a quarter
    /// if it is alone.
    fn free(&self, limit: u64) -> u64 {
        (limit / 2).saturating_sub(self.writing)
    }

    /// Whether `places` more deliveries of `bytes` have room.
    fn fits(&self, places: usize, bytes: u64, limit: u64) -> bool {
        self.len().saturating_add(places) <= self.capacity
            && self.taken_bytes().saturating_add(bytes) <= limit
    }

    /// What a message of `payload`, with a part of `part` for each of `count`
    /// receivers, may ask the others to leave: half of the queue, or its place
    /// for one receiver if that is more.
    fn asked(&self, count: usize, payload: u64, part: u64, limit: u64) -> (usize, u64) {
        let one = payload.saturating_add(part);
        let all = payload.saturating_add(part.saturating_mul(count as u64));
        let bytes = all.min((limit / 2).max(one)).min(limit);
        (count.min((self.capacity / 2).max(1)), bytes)
    }

    /// `places` more deliveries of `bytes` have no room: what waits at the
    /// connections that hold the most leaves, the oldest of each first, until
    /// they have some. The payload of a message leaves with its last place. Up
    /// to a sixteenth of the queue goes with it, so that the next message does
    /// not ask again. Nothing leaves if all that waits would not make the room
    /// of one receiver, `one`. A copy of a retained message that a SUBSCRIBE is
    /// owed is not here: it is a stored one.
    fn give_way(
        &mut self,
        places: usize,
        bytes: u64,
        one: u64,
        limit: u64,
    ) -> Result<(), CoreFault> {
        if self.parked_len == 0 || self.fits(places, bytes, limit) {
            return Ok(());
        }
        let enough = |leaves| {
            let stays = self.taken_bytes().saturating_sub(leaves);
            stays.saturating_add(one) <= limit
        };
        // What waits gives back a part each at least, and `parked_bytes` at
        // most: the walk of `loose` is for what is between the two.
        let parts = RECEIVER_BYTES.saturating_mul(self.parked_len as u64);
        let makes_room = enough(parts) || (enough(self.parked_bytes) && enough(self.loose()));
        if !makes_room || self.len() - self.parked_len + places.min(1) > self.capacity {
            return Ok(());
        }
        let (more_places, more_bytes) = (self.capacity / 16, limit / 16);
        let mut most: BinaryHeap<(u64, ConnectionGeneration)> = (self.lanes.iter())
            .filter(|(_, lane)| !lane.parked.is_empty())
            .map(|(generation, lane)| (lane.waiting, *generation))
            .collect();
        while let Some((_, generation)) = most.pop() {
            if self.fits(places, bytes, limit) {
                let next = (self.lanes.get(&generation))
                    .and_then(|lane| lane.parked.front())
                    .map_or(0, |item| item.shared.carried());
                if next > more_bytes || self.fits(places + more_places, bytes + more_bytes, limit) {
                    break;
                }
            }
            let (origin, target) = self.drop_oldest(generation)?;
            self.lose(Lost {
                origin,
                target: Some(target),
                receivers: 1,
                reason: Qos0DropReason::OutputSaturated,
            });
            if let Some(lane) = self.lanes.get(&generation)
                && !lane.parked.is_empty()
            {
                most.push((lane.waiting, generation));
            }
        }
        Ok(())
    }

    /// What leaves the queue if all that waits in a lane does: the part of each
    /// place, and the payloads that no other place keeps. O(deliveries that
    /// wait).
    fn loose(&self) -> u64 {
        let mut waiting: BTreeMap<_, (usize, &alloc::sync::Arc<LiveContent>)> = BTreeMap::new();
        for item in self.lanes.values().flat_map(|lane| &lane.parked) {
            let content = alloc::sync::Arc::as_ptr(&item.shared);
            waiting.entry(content).or_insert((0, &item.shared)).0 += 1;
        }
        (waiting.values())
            .map(|(parked, shared)| {
                let whole = *parked == alloc::sync::Arc::strong_count(shared);
                shared.place(whole) + shared.place(false) * (*parked as u64 - 1)
            })
            .sum()
    }

    /// `lost` joins what is not told yet for the same reason: never more than
    /// one record for each waits.
    pub(super) fn lose(&mut self, lost: Lost) {
        let mut waiting = self.lost.iter_mut();
        if let Some(first) = waiting.find(|first| first.reason == lost.reason) {
            first.target = None;
            first.receivers = first.receivers.saturating_add(lost.receivers);
        } else {
            self.lost.push_back(lost);
        }
    }

    /// What `places` more deliveries of `bytes` lack, with a sixteenth more so
    /// that the next message does not ask again.
    fn lack(&self, places: usize, bytes: u64, limit: u64) -> Room {
        let more = |over, part| if over > 0 { over + part / 16 } else { 0 };
        let places = (self.len().saturating_add(places)).saturating_sub(self.capacity);
        let bytes = (self.taken_bytes().saturating_add(bytes)).saturating_sub(limit);
        Room {
            bytes: more(bytes, limit),
            places: more(places as u64, self.capacity as u64) as usize,
        }
    }

    /// The connections that have deliveries in flight, and the room of all that
    /// they hold. `gone`: how far their outputs are now, if they have one.
    /// O(connections).
    fn holders(
        &self,
        gone: impl Fn(ConnectionKey) -> Option<OutputMark>,
    ) -> alloc::vec::Vec<Holder> {
        let holder = |(generation, sent): (&ConnectionGeneration, &LiveSent)| {
            let connection = ConnectionKey {
                session: sent.session,
                generation: *generation,
            };
            let gone = gone(connection).unwrap_or(sent.gone);
            let writing = sent.given.since(gone).1;
            let lane = self.lanes.get(generation);
            let (waiting, places) = lane.map_or((0, 0), |lane| (lane.waiting, lane.parked.len()));
            let bytes = writing.saturating_add(waiting);
            let room = Room { bytes, places };
            (sent.given != gone).then_some(Holder { connection, room })
        };
        self.sent.iter().filter_map(holder).collect()
    }

    /// The receivers of one message enter the queue. `room` said how many may.
    pub(super) fn admit(
        &mut self,
        items: impl ExactSizeIterator<Item = Volatile>,
    ) -> Result<(), CoreFault> {
        if self.len().saturating_add(items.len()) > self.capacity {
            return Err(CoreFault::StalePlan);
        }
        let count = items.len();
        for (n, item) in items.enumerate() {
            if n == 0 {
                self.bytes = (self.bytes)
                    .checked_add(item.message().bytes(count))
                    .ok_or(CoreFault::StalePlan)?;
            }
            self.expiring_count += usize::from(item.expiry().is_some());
            self.pending.push_back(item);
        }
        Ok(())
    }

    /// Whether a delivery that comes to wait at `generation` is looked at there:
    /// the lane waits for nothing yet.
    fn looks(&self, generation: ConnectionGeneration) -> bool {
        (self.lanes.get(&generation)).is_none_or(|lane| !lane.held && lane.asked.is_none())
    }

    fn front_pending(&self) -> Option<&Volatile> {
        self.pending.front()
    }

    fn has_more_pending(&self) -> bool {
        self.pending.len() > 1
    }

    fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Whether a continuation has nothing to serve here.
    pub(super) fn is_served(&self) -> bool {
        self.lost.is_empty() && self.ready.is_empty() && !self.has_pending()
    }

    /// Whether a message of `generation` may leave without waiting. What it was
    /// given since its output last answered may have left already: one that
    /// nothing waits for has the window of a client at rest.
    fn open(&self, generation: ConnectionGeneration) -> bool {
        (self.lanes.get(&generation)).is_none_or(|lane| !lane.held && lane.parked.is_empty())
            && (self.sent.get(&generation)).is_none_or(|sent| sent.has_window(QOS0_BYTES))
    }

    /// The bytes that `lane` may have in flight now.
    fn window(&self, lane: &Lane, limit: u64) -> u64 {
        lane.grown.min(self.free(limit)).max(QOS0_BYTES)
    }

    /// The point of its output that the lane of `generation` waits for before
    /// its oldest delivery leaves, or None if its window takes it now.
    fn awaits(&self, generation: ConnectionGeneration, limit: u64) -> Option<OutputMark> {
        let (lane, sent) = (self.lanes.get(&generation)?, self.sent.get(&generation)?);
        let bytes = self.window(lane, limit);
        (!sent.has_window(bytes)).then(|| {
            if lane.parked.len() < QOS0_PRESSED {
                sent.gone.half_way(sent.given)
            } else {
                sent.first_place(bytes)
            }
        })
    }

    /// The nearer point that the lane of `generation` waits for with one more
    /// delivery, if that makes `QOS0_PRESSED`. Its window may be smaller than
    /// when it asked, and the new point farther in messages or in bytes: it
    /// keeps the first one then, which its output may have reached already.
    fn presses(&self, generation: ConnectionGeneration, limit: u64) -> Option<OutputMark> {
        let (lane, sent) = (self.lanes.get(&generation)?, self.sent.get(&generation)?);
        let asked = (lane.asked).filter(|_| lane.parked.len() + 1 == QOS0_PRESSED)?;
        let point = sent.first_place(self.window(lane, limit));
        asked.reaches(point).then_some(point)
    }

    /// What the lane of `generation` asks of its output once it has nothing that
    /// waits, `bytes` given with that and the output at `gone`: to say when all
    /// has left, if it may have more in flight than a client at rest. Else a
    /// client that stops later would keep that much.
    fn rests_at(
        &self,
        generation: ConnectionGeneration,
        bytes: Option<u64>,
        gone: Option<OutputMark>,
    ) -> Option<OutputMark> {
        let (lane, sent) = (self.lanes.get(&generation)?, self.sent.get(&generation)?);
        let given = bytes.map_or(sent.given, |bytes| sent.given.plus(1, bytes));
        (lane.grown > 0 && gone.unwrap_or(sent.gone) != given).then_some(given)
    }

    /// The lane of `generation`.
    fn lane(&mut self, generation: ConnectionGeneration) -> Result<&mut Lane, CoreFault> {
        if !self.lanes.contains_key(&generation) {
            self.lanes.insert(generation, Lane::default());
        }
        (self.lanes.get_mut(&generation)).ok_or(CoreFault::StalePlan)
    }

    /// Closes the lane of `generation` (`Qos0Hold`).
    fn hold(&mut self, generation: ConnectionGeneration) {
        if let Ok(lane) = self.lane(generation) {
            lane.held = true;
            if core::mem::take(&mut lane.ready) {
                self.ready.retain(|ready| *ready != generation);
            }
        }
    }

    /// Whether the lane of `generation` joins those to serve once what it waits
    /// for is out of the way: its hold, its output, or both.
    fn wakes(&self, generation: ConnectionGeneration, held: bool) -> bool {
        (self.lanes.get(&generation)).is_some_and(|lane| lane.rests() && (held || !lane.held))
    }

    /// The oldest that waits at `generation` is to be looked at, unless it waits
    /// for something. A lane where nothing waits, and that waits for nothing, is
    /// over.
    fn settle(&mut self, generation: ConnectionGeneration) {
        let empty = (self.sent.get(&generation)).is_none_or(|sent| sent.gone == sent.given);
        let Some(lane) = self.lanes.get_mut(&generation) else {
            return;
        };
        if lane.asked.is_some() || lane.held || lane.ready {
            return;
        }
        if !lane.parked.is_empty() {
            lane.ready = true;
            self.ready.push_back(generation);
        } else if lane.grown == 0 || empty {
            self.lanes.remove(&generation);
        }
    }

    /// Opens the lane of `generation`.
    fn release(&mut self, generation: ConnectionGeneration) {
        if let Some(lane) = self.lanes.get_mut(&generation) {
            lane.held = false;
        }
        self.settle(generation);
    }

    /// The connection of `generation` has ended. Its output is over: what waits
    /// is dropped, with no answer to wait for.
    fn end(&mut self, generation: ConnectionGeneration) {
        self.sent.remove(&generation);
        if let Some(lane) = self.lanes.get_mut(&generation) {
            (lane.held, lane.asked, lane.grown) = (false, None, 0);
        }
        self.settle(generation);
    }

    /// The lane served next has asked its output for `point` (`awaits`).
    fn ask(&mut self, point: OutputMark) -> Result<(), CoreFault> {
        let generation = self.ready.pop_front().ok_or(CoreFault::StalePlan)?;
        let lane = self.lanes.get_mut(&generation);
        let lane = lane.ok_or(CoreFault::StalePlan)?;
        (lane.ready, lane.asked) = (false, Some(point));
        Ok(())
    }

    /// The output of `generation` has got to `gone`. `waited`: it was not at
    /// the point that the lane asked for yet when it did.
    fn output_gone(&mut self, generation: ConnectionGeneration, gone: OutputMark, waited: bool) {
        let Some(sent) = (self.sent.get_mut(&generation)).filter(|sent| gone.reaches(sent.gone))
        else {
            return;
        };
        let (_, taken) = sent.given.since(sent.gone);
        sent.gone = gone;
        let all = gone == sent.given;
        if let Some(lane) = self.lanes.get_mut(&generation) {
            let waited = lane.asked.take().is_some() && waited;
            // It took all. Its limit held it back if it was given as much:
            // short messages are held back by their number.
            let limit = lane.grown.max(QOS0_BYTES);
            if all && lane.parked.is_empty() {
                lane.grown = 0;
            } else if all && waited && taken >= limit {
                lane.grown = limit.saturating_mul(2);
            }
        }
        self.settle(generation);
    }

    /// The output of `generation` did not take a message of `bytes`: the point
    /// that the lane waits for may be beyond what is left.
    fn refused(&mut self, generation: ConnectionGeneration, bytes: u64) {
        if let Some(sent) = self.sent.get_mut(&generation) {
            sent.given = sent.given.minus(1, bytes);
        }
        if let Some(lane) = self.lanes.get_mut(&generation) {
            lane.asked = None;
            lane.shrinks();
        }
        self.settle(generation);
    }

    /// Deliveries of `generation` that wait for its window.
    fn parked(&self, generation: ConnectionGeneration) -> usize {
        self.lanes
            .get(&generation)
            .map_or(0, |lane| lane.parked.len())
    }

    /// The lane to serve next and its oldest waiting delivery.
    fn front_ready(&self) -> Option<(ConnectionGeneration, &Volatile)> {
        let generation = *self.ready.front()?;
        let item = self.lanes.get(&generation)?.parked.front()?;
        Some((generation, item))
    }

    fn other_ready(&self) -> bool {
        self.ready.len() > 1
    }

    /// `item` leaves the queue, dropped.
    fn forget(&mut self, item: Volatile) {
        self.expiring_count -= usize::from(item.expiry().is_some());
        self.bytes = self.bytes.saturating_sub(item.shared.leave());
    }

    /// `connection` is given a message of `bytes`.
    fn adds(&mut self, connection: ConnectionKey, bytes: u64) {
        if let Some(sent) = self.sent.get_mut(&connection.generation) {
            sent.given = sent.given.plus(1, bytes);
        } else {
            let sent = LiveSent {
                session: connection.session,
                given: OutputMark::new(1, bytes),
                gone: OutputMark::default(),
            };
            self.sent.insert(connection.generation, sent);
        }
    }

    /// `item` is given to its connection.
    fn give(&mut self, item: &Volatile) -> Result<(), CoreFault> {
        let connection = item.connection.ok_or(CoreFault::StalePlan)?;
        self.expiring_count -= usize::from(item.expiry().is_some());
        self.writing = self.writing.saturating_add(item.shared.given());
        self.adds(connection, item.shared.carried());
        Ok(())
    }

    /// A message of `bytes` goes to `connection` at once, its one receiver.
    fn give_whole(&mut self, connection: ConnectionKey, bytes: u64) -> Result<(), CoreFault> {
        self.bytes = self.bytes.checked_add(bytes).ok_or(CoreFault::StalePlan)?;
        self.writing = self.writing.saturating_add(bytes);
        self.adds(connection, bytes - RECEIVER_BYTES);
        Ok(())
    }

    fn give_front_pending(&mut self) -> Result<(), CoreFault> {
        let item = self.pending.pop_front().ok_or(CoreFault::StalePlan)?;
        self.give(&item)
    }

    fn drop_front_pending(&mut self) -> Result<(), CoreFault> {
        let item = self.pending.pop_front().ok_or(CoreFault::StalePlan)?;
        self.forget(item);
        Ok(())
    }

    /// The oldest pending delivery waits behind the window of its
    /// connection.
    fn park_front_pending(&mut self) -> Result<(), CoreFault> {
        let item = self.pending.pop_front().ok_or(CoreFault::StalePlan)?;
        let generation = item.connection.ok_or(CoreFault::StalePlan)?.generation;
        self.parked_bytes = (self.parked_bytes).saturating_add(item.shared.place(true));
        self.parked_len += 1;
        let lane = self.lane(generation)?;
        lane.waiting = lane.waiting.saturating_add(item.shared.carried());
        lane.parked.push_back(item);
        self.settle(generation);
        Ok(())
    }

    /// The oldest delivery that waits at `generation` leaves its lane.
    fn pop_waiting(&mut self, generation: ConnectionGeneration) -> Result<Volatile, CoreFault> {
        let lane = self
            .lanes
            .get_mut(&generation)
            .ok_or(CoreFault::StalePlan)?;
        let item = lane.parked.pop_front().ok_or(CoreFault::StalePlan)?;
        lane.waiting = lane.waiting.saturating_sub(item.shared.carried());
        self.parked_len = self.parked_len.saturating_sub(1);
        self.parked_bytes = (self.parked_bytes).saturating_sub(item.shared.place(true));
        Ok(item)
    }

    /// The oldest delivery that waits at `generation` is lost. Returns the
    /// origin of its message, and its receiver.
    fn drop_oldest(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(LiveOrigin, SessionId), CoreFault> {
        let item = self.pop_waiting(generation)?;
        let lost = (item.message().origin, item.target);
        self.forget(item);
        if let Some(lane) = self.lanes.get_mut(&generation) {
            lane.shrinks();
            if lane.parked.is_empty() && core::mem::take(&mut lane.ready) {
                self.ready.retain(|ready| *ready != generation);
            }
        }
        self.settle(generation);
        Ok(lost)
    }

    /// The oldest waiting delivery of the lane served next leaves it, `sent` to
    /// its connection or dropped. The lane stays among those to serve while
    /// others wait.
    fn serve_ready(&mut self, sent: bool) -> Result<(), CoreFault> {
        let generation = self.ready.pop_front().ok_or(CoreFault::StalePlan)?;
        let item = self.pop_waiting(generation)?;
        if let Some(lane) = self.lanes.get_mut(&generation) {
            lane.ready = false;
        }
        if sent {
            self.give(&item)?;
        } else {
            self.forget(item);
        }
        self.settle(generation);
        Ok(())
    }
}

/// How many of some publications each session is owed.
#[derive(Debug)]
pub(super) struct Counts(SegmentedMap<SessionId, u32>);

impl Counts {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn contains_key(&self, session: &SessionId) -> bool {
        self.0.contains_key(session)
    }

    pub(super) fn add_one(&mut self, session: SessionId) {
        *self.0.get_or_insert_default(session) += 1;
    }

    pub(super) fn remove_one(&mut self, session: SessionId) {
        if let Some(count) = self.0.get_mut(&session) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.0.remove(&session);
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct State {
    pub(super) connections: Connections,
    pub(super) deliveries: Deliveries,
    /// The sessions a publication submitted without a claim for them stores
    /// a delivery for (`open_stored`), with their number of such
    /// publications: none is claimed for them meanwhile.
    pub(super) non_inline_by_session: Counts,
    /// Those it stores one for at QoS 0 (`Owner::stored_qos0_open`).
    pub(super) stored_qos0: Counts,
    /// Sessions owed a scan of their stored work that no connection's
    /// settings hold: an obligation committed or recovered for them while
    /// they had no connection, or no installed settings, or a connection
    /// that ended with its discovery unfinished (`keep_discovery_of`). The
    /// mark is handed to the settings of their next connection when both
    /// exist (`hand_discovery_owed`), and comes back if that connection
    /// ends before a clean terminal page: the debt is the session's. At
    /// most one entry per session.
    pub(super) discovery_owed: BTreeSet<SessionId>,
    /// The sessions whose lane is closed, or will be when they come back.
    pub(super) qos0_holds: BTreeMap<SessionId, Qos0Hold>,
    /// These publications (`open_stored`).
    pub(super) pending_non_inline_pubs: BTreeSet<PublicationId>,
    /// The subscription changes that are with the store.
    pub(super) changes: super::changes::Changes,
    pub(super) retained: RetainedList,
    outgoing_limit: u64,
    pub(super) volatile: VolatileQueue,
    pub(super) continuation: Option<ContinuationId>,
    pub(super) continuations_started: bool,
    next_pubrec_rank: u64,
}

#[derive(Debug)]
pub(super) enum Change {
    RetainedSubmit {
        connection: usize,
        flight: alloc::boxed::Box<RetainedFlight>,
        live: Option<Live>,
    },
    /// `whole`: its copies are stored, with its value.
    RetainedDone {
        finished: Finished,
        whole: bool,
    },
    /// A fenced retained QoS 0 command, kept for its reissue at `deadline`.
    RetainedFenceKept {
        finished: Finished,
        deadline: DeadlineToken,
    },
    /// The command kept until `token`, issued again.
    RetainedReissued {
        token: DeadlineToken,
        flight: alloc::boxed::Box<RetainedFlight>,
        live: Option<Live>,
    },
    /// It is kept until `deadline`: an answer is missing.
    RetainedKept {
        token: DeadlineToken,
        deadline: DeadlineToken,
    },
    /// It is dropped.
    RetainedDropped {
        token: DeadlineToken,
    },
    Qos0Admit {
        connection: usize,
        ingress_order: u64,
        live: Option<Live>,
    },
    Qos0Direct {
        connection: usize,
        ingress_order: u64,
        effect: EffectId,
        publication: VolatilePublicationId,
        to: ConnectionKey,
        /// What the message counts.
        bytes: u64,
        /// The identifiers of the receiver.
        ids: Option<SubscriptionIds>,
    },
    Qos0Send {
        continuation: Option<ContinuationId>,
    },
    /// A stored message, before the live one that is served next.
    EmitFirst {
        slot: usize,
        sent: Sent,
        continuation: ContinuationId,
    },
    Qos0Drop {
        continuation: Option<ContinuationId>,
    },
    /// The oldest pending delivery waits for the window of `generation`. If as
    /// many as may wait there do, `full`, the oldest of them is lost. `nearer`:
    /// the point that the lane waits for from now on (`presses`).
    Qos0Park {
        generation: ConnectionGeneration,
        full: bool,
        nearer: Option<OutputMark>,
        continuation: Option<ContinuationId>,
    },
    /// The first of the losses is told.
    Qos0Told {
        continuation: Option<ContinuationId>,
    },
    /// The lane served next gives its oldest waiting delivery, `sent` to its
    /// connection or dropped.
    Qos0Serve {
        sent: bool,
        continuation: Option<ContinuationId>,
    },
    /// Its oldest waiting delivery waits until its output is at `point`.
    Qos0Await {
        point: OutputMark,
        continuation: Option<ContinuationId>,
    },
    /// The output of `connection` has got to `gone` (`Input::OutputGone`).
    OutputGone {
        connection: ConnectionGeneration,
        gone: OutputMark,
        waited: bool,
        continuation: Option<ContinuationId>,
    },
    /// It did not take a message of `bytes`.
    LiveRefused {
        connection: ConnectionGeneration,
        bytes: u64,
        continuation: Option<ContinuationId>,
    },
    Qos0Idle,
    /// The first message of a queue goes to the lanes of its receivers
    /// (`Owner::plan_queue_leave`).
    Qos0Leaves {
        live: Option<Live>,
        continuation: Option<ContinuationId>,
    },
    /// The lane of `session`, on `generation`, opens (`Qos0Hold`).
    Qos0HoldEnds {
        session: SessionId,
        generation: ConnectionGeneration,
        continuation: Option<ContinuationId>,
    },
    Consume {
        slot: usize,
        in_flight: InFlight,
        connection: ConnectionKey,
    },
    Consumed {
        slot: usize,
        finished: Finished,
        emission: Option<(EffectId, ConnectionKey)>,
        held_for: Option<ConnectionKey>,
    },

    Settings {
        index: Option<usize>,
        value: Connection,
    },
    Control(alloc::boxed::Box<Control>),
    ControlEnd {
        session: SessionId,
        /// The number of all the subscriptions from then on.
        revision: Option<Revision>,
        /// The replays of retained messages that it opened.
        replays: Option<OpenedReplays>,
        finished: Finished,
    },
    ReplayPage(alloc::boxed::Box<super::replays::Page>),
    /// The outcome of a page is known.
    ReplayPageDone {
        outcome: super::replays::PageOutcome,
        finished: Finished,
    },
    Scan {
        connection: usize,
        read: Read,
    },
    Page {
        connection: usize,
        discard: bool,
        /// Where the next read starts. A page that is dropped has none, but
        /// one that was empty for want of bytes: the start of its own read.
        next: Option<WorkCursor>,
        /// The place of the first message kept behind the gap, whose reads it
        /// ends: what it shows from there on is known.
        end: Option<WorkCursor>,
    },
    Claim {
        slot: usize,
        claim: DeliveryClaim,
        in_flight: InFlight,
        connection: usize,
    },
    Claimed {
        slot: usize,
        finished: Finished,
        emission: Option<Sent>,
    },
    Emit {
        slot: usize,
        sent: Sent,
    },
    Finish {
        slot: usize,
        in_flight: InFlight,
    },
    Discard {
        slot: usize,
        in_flight: InFlight,
    },
    PreparePubrel {
        slot: usize,
        in_flight: InFlight,
        rank: u64,
    },
    PubrelReady {
        slot: usize,
        finished: Finished,
    },
    Finished {
        slot: usize,
        finished: Finished,
    },
    Refused {
        slot: usize,
        finished: Finished,
        claiming: bool,
    },
    Await {
        operation: OperationId,
        phase: CommandPhase,
        resolution: Option<(DeadlineToken, EffectId)>,
        /// The first deadline of an operation whose `Persist` ran without
        /// one, armed because its answer left the outcome unknown.
        armed: Option<DeadlineToken>,
    },
    /// `connection` wrote its frame `effect`, that of the message at `slot`,
    /// whole if `complete`.
    Written {
        slot: usize,
        complete: bool,
        effect: EffectId,
        connection: ConnectionKey,
    },
    Expire {
        slot: usize,
        in_flight: InFlight,
    },
    NotStarted {
        slot: usize,
    },
    MessagesExpired,
    RetryDeferred {
        slot: usize,
        finished: Finished,
    },
    /// A finish or a PUBREL readiness, fenced: kept in its phase, its
    /// command marked refused, until `deadline` issues it again.
    FenceKept {
        slot: usize,
        finished: Finished,
        deadline: DeadlineToken,
    },
    /// The kept command issued again as `in_flight`.
    Reissued {
        slot: usize,
        in_flight: InFlight,
    },
    /// A kept fenced claim or consumption: the delivery waits again, and a
    /// work turn of its session claims it.
    Requeued {
        slot: usize,
    },
}

impl State {
    /// The publication `publication`, a Will's included, is submitted: it
    /// stores for each of `targets` a delivery that memory does not have. Until
    /// `close_stored`, no publication is claimed for them. Any other command
    /// that stores a delivery for another session than its own would have to
    /// count here too: a shared subscription that loses a member, for one.
    pub(super) fn open_stored(
        &mut self,
        publication: PublicationId,
        targets: impl IntoIterator<Item = SessionId>,
    ) {
        for target in targets {
            self.non_inline_by_session.add_one(target);
            self.deliveries.cut(target);
        }
        self.pending_non_inline_pubs.insert(publication);
    }

    /// The outcome of a publication `open_stored` counted is known.
    pub(super) fn close_stored(
        &mut self,
        publication: PublicationId,
        targets: impl IntoIterator<Item = SessionId>,
    ) {
        self.pending_non_inline_pubs.remove(&publication);
        for target in targets {
            self.non_inline_by_session.remove_one(target);
        }
    }

    pub(super) fn new(config: OwnerConfig) -> Result<Self, super::OwnerRefusal> {
        let max_sessions = super::entries(config.max_sessions);
        Ok(Self {
            connections: super::reserved(
                "max_sessions",
                config.max_sessions,
                Connections::ROW,
                Connections::new(config.max_sessions),
            )?,
            deliveries: super::reserved(
                "max_deliveries",
                config.max_deliveries,
                Deliveries::ROW,
                Deliveries::new(config.max_deliveries, max_sessions),
            )?,
            non_inline_by_session: Counts(SegmentedMap::with_limit(max_sessions)),
            stored_qos0: Counts(SegmentedMap::with_limit(max_sessions)),
            discovery_owed: BTreeSet::new(),
            qos0_holds: BTreeMap::new(),
            pending_non_inline_pubs: BTreeSet::new(),
            changes: super::changes::Changes::new(),
            retained: RetainedList::new(max_sessions, config.payload_bytes.get()),
            outgoing_limit: config.outgoing_bytes,
            volatile: VolatileQueue::new(super::entries(config.max_exchanges), max_sessions),
            continuation: None,
            continuations_started: false,
            next_pubrec_rank: 1,
        })
    }

    /// Whether a message loaded from the store that counts `bytes` has room
    /// beside `taken` (`Deliveries::give`).
    pub(super) fn has_room(&self, taken: u64, bytes: u64) -> bool {
        has_room(self.outgoing_limit, taken, bytes)
    }

    /// Whether a connection that holds `held` bytes of stored messages may have
    /// `bytes` more loaded beside `taken`: up to `CLIENT_BYTES`, or to
    /// `CLIENT_MOST` as long as the whole stays within half of the part. Beside
    /// that half any message has room (`has_room`): by itself, what is loaded
    /// past the first limit makes nobody wait. The first limits of others may
    /// fill the rest afterwards, and a read waits then until some of it is
    /// written, whichever part that is.
    ///
    /// The limit at QoS 0 (`QOS0_BYTES`) is another rule on purpose. What is
    /// given there cannot be dropped any more, and nobody is closed before
    /// messages are lost: that limit grows only with what the client takes.
    pub(super) fn takes_more(&self, held: u64, taken: u64, bytes: u64) -> bool {
        held < CLIENT_BYTES
            || held < CLIENT_MOST && taken.saturating_add(bytes) <= self.outgoing_limit / 2
    }

    /// Whether nothing more is read for `generation` until it has written some
    /// of what it holds. `wait`: sessions wait for room, or for their turn to
    /// read; it has no more than the first limit then. What it holds is part of
    /// what its session has loaded, and is counted only if that is too much.
    fn holds_enough(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        wait: bool,
    ) -> bool {
        let least = self.connections.page_bytes(generation);
        let more =
            |held| held < CLIENT_BYTES || !wait && self.takes_more(held, self.taken_bytes(), least);
        !more(self.deliveries.session_bytes(session))
            && !more(self.deliveries.held(session, generation))
    }

    /// The room that the next read of `generation` takes: a page as long as it
    /// may hold, no less than `Connections::page_bytes`.
    fn read_bytes(&self, session: SessionId, generation: ConnectionGeneration, wait: bool) -> u64 {
        let least = self.connections.page_bytes(generation);
        if wait {
            return least;
        }
        let free = (self.outgoing_limit / 2).saturating_sub(self.taken_bytes());
        let page = self.connections.whole_page_bytes(generation).min(free);
        let mut left = CLIENT_MOST.saturating_sub(self.deliveries.session_bytes(session));
        if left < page {
            left = CLIENT_MOST.saturating_sub(self.deliveries.held(session, generation));
        }
        page.min(left).max(least)
    }

    pub(super) fn work_bound(&self, input: &Input) -> u64 {
        if let Input::MessagesExpired { deliveries } = input {
            let count = capacity_of(deliveries.len());
            return count.saturating_mul(16).saturating_add(16);
        }
        let new = matches!(
            input,
            Input::ObservedPuback { .. }
                | Input::ObservedQos2Ack { .. }
                | Input::ConnectionSettings { .. }
                | Input::WorkPage { .. }
                | Input::Packet {
                    packet: InboundPacket::Subscribe { .. }
                        | InboundPacket::Unsubscribe { .. }
                        | InboundPacket::Puback { .. }
                        | InboundPacket::Qos2Ack { .. },
                    ..
                }
        );
        if !new
            && self.connections.is_empty()
            && self.changes.is_empty()
            && self.volatile.is_empty()
            && self.deliveries.is_empty()
        {
            return 0;
        }
        let slots = capacity_of(self.deliveries.capacity()).min(32);
        let connection_work = capacity_of(self.connections.capacity()).min(16);
        if let Input::WorkPage { items, .. } = input {
            let count = capacity_of(items.len());
            return connection_work
                .saturating_add(count.saturating_mul(16))
                .saturating_add(slots);
        }
        let filters = match input {
            Input::Packet {
                packet: InboundPacket::Subscribe { filters, .. },
                ..
            } => capacity_of(filters.len()),
            Input::Packet {
                packet: InboundPacket::Unsubscribe { filters, .. },
                ..
            } => capacity_of(filters.len()),
            _ => 0,
        };
        connection_work
            .saturating_add(slots)
            .saturating_add(filters.saturating_mul(8))
    }

    pub(super) fn connection(&self, generation: ConnectionGeneration) -> Option<usize> {
        self.connections.index_of(generation)
    }

    pub(super) fn delivery(&self, id: DeliveryId) -> Option<usize> {
        self.deliveries.slot_of(id)
    }

    pub(super) fn active(&self, generation: ConnectionGeneration) -> usize {
        self.deliveries.active(generation)
    }

    /// Whether one more message at QoS 1 or 2 may be sent to `connection`: its
    /// Receive Maximum is not reached, and no SUBACK goes before it.
    fn takes_message(&self, connection: &Connection) -> bool {
        !connection.suback_owed
            && self.active(connection.generation) < usize::from(connection.receive_maximum)
    }

    /// Whether one more QoS 0 delivery of `session` may be consumed for
    /// `generation` (record 0063). None once its client no longer reads: the
    /// next connection gets them. None before a SUBACK that it is owed.
    fn qos0_consume_room(&self, session: SessionId, generation: ConnectionGeneration) -> bool {
        self.deliveries
            .qos0_consumed_below(session, generation, QOS0_CONSUMED_WINDOW)
            && !self.connections.leaves(generation)
            && !self.connections.suback_owed(generation)
    }

    pub(super) fn next_send(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
        room: bool,
    ) -> Option<(usize, &Delivery)> {
        self.deliveries.next_send(session, generation, now, room)
    }

    fn next_pipelined_action(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
        (room, receive_maximum): (bool, u16),
        consumes: deliveries::Consumes,
        submitted: impl Fn(OperationId) -> bool,
    ) -> (Option<deliveries::PipelinedAction<'_>>, bool) {
        let active = self.active(generation);
        let most = most_claimed(receive_maximum).saturating_sub(active);
        self.deliveries.next_pipelined_action(
            session,
            generation,
            now,
            (room, most),
            consumes,
            submitted,
        )
    }

    pub(super) fn free_packet_id(
        &self,
        session: SessionId,
        maximum: u16,
    ) -> Option<OutboundPacketId> {
        self.deliveries.free_packet_id(
            session,
            maximum,
            MUTANT_EARLY_PI_RELEASE,
            MUTANT_IGNORE_OCCUPIED_PI,
        )
    }

    pub(super) fn loaded_bytes(&self) -> u64 {
        self.deliveries.loaded_bytes()
    }

    /// The room of the stored messages that is taken: by those loaded, and by
    /// the reads in flight, whatever their pages will hold.
    pub(super) fn taken_bytes(&self) -> u64 {
        self.loaded_bytes() + self.connections.taken_by_reads().1
    }

    /// The rows neither filled nor taken by a read in flight.
    pub(super) fn free_rows(&self) -> usize {
        let taken = self.deliveries.len() + self.connections.taken_by_reads().0;
        self.deliveries.capacity().saturating_sub(taken)
    }

    pub(super) fn close_work(&self) -> u64 {
        if self.connections.is_empty() {
            0
        } else {
            capacity_of(self.connections.capacity())
                .min(16)
                .saturating_add(capacity_of(self.deliveries.capacity()).min(32))
        }
    }

    pub(super) fn drop_session_cache(&mut self, session: SessionId) {
        self.deliveries.drop_session_cache(session);
    }

    pub(super) fn retired_flights(&self) -> usize {
        self.deliveries.retired_flights() + self.retained.retired()
    }

    pub(super) fn retire_session(
        &mut self,
        session: SessionId,
    ) -> alloc::vec::Vec<(DeliveryId, SessionId, Finished)> {
        self.retained.retire_session(session);
        self.deliveries.retire_session(session)
    }

    pub(super) fn close(
        &mut self,
        generation: ConnectionGeneration,
        work: &dyn crate::work::WorkObserver,
    ) -> alloc::vec::Vec<(DeliveryId, SessionId, Finished)> {
        self.connections.remove_generation(generation);
        self.volatile.end(generation);
        self.deliveries.close_generation(generation, work)
    }

    /// Whether the lane of `generation`, once open, starts the continuation.
    pub(super) fn close_wakes(&self, generation: ConnectionGeneration) -> bool {
        self.continuation.is_none() && self.volatile.wakes(generation, true)
    }

    /// Whether it does once its output answers.
    fn output_wakes(&self, generation: ConnectionGeneration) -> bool {
        self.continuation.is_none() && self.volatile.wakes(generation, false)
    }

    /// The continuation a step emitted, if any, now runs.
    pub(super) fn start_continuation(&mut self, continuation: Option<ContinuationId>) {
        if continuation.is_some() {
            self.continuation = continuation;
            self.continuations_started = true;
        }
    }

    pub(super) fn deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.retained.late_at(token).is_some()
            || self.retained.kept_until(token).is_some()
            || self.changes.by_deadline(token).is_some()
            || self.deliveries.deadline_is_live(token)
    }

    pub(super) fn known(&self, operation: OperationId) -> Option<Finished> {
        self.deliveries.known_claim_result(operation)
    }

    /// Whether a change of the subscriptions of `session` is with the store:
    /// its commit may add messages for that session, and for no other.
    fn changes_of(&self, session: SessionId) -> bool {
        self.changes.of(session).is_some()
    }
}

/// What the owner may do now with a claimed delivery.
pub(super) enum Emission {
    /// The frame was published in the draft.
    Frame(Sent),
    /// A gate holds the delivery; nothing was decided about it.
    Held,
    /// Its PUBLISH exceeds the Maximum Packet Size of its connection.
    TooLarge,
}

/// The size of the PUBLISH the profile sends for these bytes. There is one
/// encoding: fixed header, minimal Remaining Length, Topic Name, the Packet
/// Identifier above QoS 0, a variable-byte Property Length and the Message
/// Expiry Interval when the message has one (MQTT-3.3.2-6), payload. No
/// property is optional, so nothing can be left out to make a packet fit.
/// `None` is an arithmetic overflow.
#[must_use]
pub fn publish_packet_size(
    topic: usize,
    payload: usize,
    packet_identifier: bool,
    expiry: bool,
    props_wire_len: usize,
) -> Option<usize> {
    let prop_bytes = (usize::from(expiry) * 5).checked_add(props_wire_len)?;
    let prop_section =
        crate::contract::properties::varint_len(prop_bytes).checked_add(prop_bytes)?;
    let body = topic
        .checked_add(payload)?
        .checked_add(2 + usize::from(packet_identifier) * 2)?
        .checked_add(prop_section)?;
    let remaining = crate::contract::properties::varint_len(body);
    body.checked_add(remaining + 1)
}

fn changed(change: Change) -> super::Change {
    super::Change::Pubsub(change)
}
pub(super) fn blocked() -> Stop {
    Stop::Need(CapacityNeed {
        resource: Resource::ResultSlots,
        amount: 1,
        wake: WakeCondition::ResultDelivered,
    })
}

/// The work of marking `targets` stored targets on a commit
/// (`Owner::stored_targets_committed`): a session lookup, a scan owed and
/// a readiness hint each.
pub(super) fn stored_targets_work(targets: usize) -> u64 {
    capacity_of(targets).saturating_mul(4)
}

/// How many messages of a client may be claimed: those of its window, and as
/// many more, so that the claim of one is known by the time that the window has
/// room for it. A short window has 8 more: the commits under way are not fewer
/// because the window is short.
fn most_claimed(receive_maximum: u16) -> usize {
    let window = usize::from(receive_maximum);
    window.saturating_add(window.clamp(8, 256))
}

/// Whether `delivery`, the first of its session that is to be sent to
/// `generation`, waits for the store or for the window: those after it may be
/// claimed meanwhile.
fn waits_for_others(delivery: &Delivery, generation: ConnectionGeneration, room: bool) -> bool {
    match delivery.phase {
        Phase::ClaimPending(_)
        | Phase::ConsumePending(_, _)
        | Phase::InlineClaimPending(_)
        | Phase::StorePending(_) => true,
        Phase::Queued | Phase::AwaitPuback => {
            !room && delivery.qos != Qos::AtMostOnce && !delivery.ready_to_send(generation, room)
        }
        _ => false,
    }
}

impl Owner {
    pub(super) fn retained_work_bound(&self, input: &Input) -> u64 {
        if let Input::StoreResult { operation, .. } = input {
            // Its commit visits each of its targets.
            return stored_targets_work(self.pubsub.retained.receivers_of(*operation));
        }
        if (self.lifecycle_enabled || self.message_now.is_some())
            && matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Subscribe { .. },
                    ..
                }
            )
        {
            // Constant-time identity-range reservation (ADR 0051); stays above
            // the unit test's 200-unit minimum work guard while fitting well
            // inside runtime TurnGrant.
            256
        } else {
            0
        }
    }

    /// Whether a bounded work wake-up can advance already known online work.
    /// Empty scans are deliberately excluded; external notifications and the
    /// periodic fallback supply the authority to start a new discovery scan.
    #[must_use]
    pub fn has_ready_work(&self, session: SessionId) -> bool {
        self.ready_work_generation(session).is_some()
    }

    /// The first queued row of `session`, for a test that reports work
    /// left without a turn: no product decision reads it.
    #[doc(hidden)]
    #[must_use]
    pub fn first_queued_row(&self, session: SessionId) -> Option<DeliveryId> {
        let sd = self.pubsub.deliveries.session(session)?;
        sd.all
            .iter()
            .map(|idx| self.pubsub.deliveries.row(idx))
            .find(|d| matches!(d.phase, Phase::Queued) && !d.is_behind())
            .map(|d| d.id)
    }

    /// Returns the active connection generation of `session` when a bounded
    /// work wake-up can advance already known online work, avoiding duplicate
    /// session-binding lookups in the runtime.
    #[must_use]
    pub fn ready_work_generation(&self, session: SessionId) -> Option<ConnectionGeneration> {
        if self.recovery.is_some() {
            return None;
        }
        let generation = self.connection_of(session);
        let sd = self.pubsub.deliveries.session(session);
        if self.receipts.control_available()
            && !self.pubsub.deliveries.control_candidates().is_empty()
            && !self.session_is_changing(session)
            && sd.is_some_and(|sd| {
                sd.all.iter().any(|idx| {
                    self.pubsub
                        .deliveries
                        .row(idx)
                        .control_ready(self.message_now)
                })
            })
        {
            return generation;
        }
        let generation = generation?;
        let index = self.pubsub.connection(generation)?;
        if self.replay_page_due(session).is_some()
            || self.qos0_hold_ends(session, generation)
            || self.held_goes(session, generation).is_some()
        {
            return Some(generation);
        }
        let settings = self.pubsub.connections.as_slice()[index];
        let room = self.pubsub.takes_message(&settings);
        let needs_scan = settings.rescan_needed || self.pubsub.connections.has_after(generation);
        if let Some(sd) = sd
            && !sd.all.is_empty()
        {
            let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
            let busy = usize::from(sd.busy);
            let inline_pending = sd.inline_pending.len();
            // O(1) fast path for steady-state inline-claimed QoS 1: when every
            // delivery is already sent, busy, or awaiting inline admission and
            // no rescan/page cursor is pending, nothing can be emitted or claimed.
            if sent + busy + inline_pending == sd.all.len() {
                if !needs_scan {
                    return None;
                }
                if inline_pending == 0 {
                    return (room && !self.read_held(session, generation)).then_some(generation);
                }
            }
            if let Some((_, delivery)) =
                self.pubsub
                    .next_send(session, generation, self.message_now, room)
            {
                let consumes = self.consumes(session, generation);
                if matches!(delivery.phase, Phase::Queued)
                    && (delivery.qos == Qos::AtMostOnce || consumes.all)
                    && !consumes.room
                {
                    // Held until a write of the connection ends (record 0063).
                    return None;
                }
                // A claimed PUBLISH behind an earlier row still to be sent
                // waits for it, as `plan_delivery_emit` holds it: calling it
                // ready would plan the session again and again with nothing
                // to send, each plan a read of an empty page.
                if delivery.ready_to_send(generation, room)
                    && !(matches!(delivery.phase, Phase::AwaitPuback)
                        && !delivery.awaits_pubcomp()
                        && self.has_earlier_unsent(delivery, generation))
                {
                    return Some(generation);
                }
                if waits_for_others(delivery, generation, room) {
                    if sd.queued == 0 && !(room && needs_scan) {
                        return None;
                    }
                    let (candidate, can_prefetch) = self.pubsub.next_pipelined_action(
                        session,
                        generation,
                        self.message_now,
                        (room, settings.receive_maximum),
                        consumes,
                        |operation| self.is_submitted(operation),
                    );
                    if candidate.is_some() {
                        return Some(generation);
                    }
                    if !can_prefetch {
                        return None;
                    }
                }
            }
        }
        (room && needs_scan && !self.read_held(session, generation)).then_some(generation)
    }

    /// Whether no read of `session`'s work may start now: one is in flight or
    /// its connection has enough to write (`State::holds_enough`). A held
    /// session waits as during a read, and is not ready work.
    fn read_held(&self, session: SessionId, generation: ConnectionGeneration) -> bool {
        let connections = &self.pubsub.connections;
        connections.is_loading(generation)
            || (self.pubsub).holds_enough(session, generation, self.page_reads_wait)
    }

    /// A message to be sent at QoS 0 is `stored` for `session`: committed while
    /// the session was not connected, or copied by its SUBSCRIBE. False: a
    /// command that could store one was refused. Said before the session is
    /// marked for the read that finds the row; recovery says it too. A replay in pages
    /// says it when it starts, as its copies come later, and when it ends.
    pub fn hold_qos0(&mut self, session: SessionId, stored: bool) {
        // Asked again when the session comes back (`connect_qos0_hold`).
        let awaits = self.settled_connection(session).is_some() && self.stored_qos0_open(session);
        self.raise_qos0_hold(session, stored, awaits);
        // A read from the start, whatever the one in flight brings.
        if stored {
            if let Some(g) = self.connection_of(session) {
                self.pubsub.connections.clear_known_through(g);
            }
            if let Some(g) = self.settled_connection(session) {
                self.pubsub.connections.mark_dirty(g, true);
            }
        }
    }

    /// `hold_qos0`, on the owner that keeps the lane of `session`; `awaits`
    /// is `stored_qos0_open`.
    pub fn raise_qos0_hold(&mut self, session: SessionId, stored: bool, awaits: bool) {
        if stored || awaits {
            self.pubsub.qos0_holds.entry(session).or_default();
        }
        if let Some(hold) = self.pubsub.qos0_holds.get_mut(&session) {
            hold.awaits = awaits;
            if stored {
                *hold = Qos0Hold {
                    stored,
                    awaits,
                    ..Qos0Hold::default()
                };
            }
            if let Some(generation) = self.settled_connection(session) {
                self.pubsub.volatile.hold(generation);
            }
        }
    }

    /// `session` is connected: its lane is closed if a row waits for it, or
    /// if a command may still store one (`awaits`: `stored_qos0_open`). A
    /// message submitted from now on reaches it by the lane.
    pub fn connect_qos0_hold(&mut self, session: SessionId, awaits: bool) {
        if !awaits && !self.pubsub.qos0_holds.contains_key(&session) {
            return;
        }
        let Some(generation) = self.settled_connection(session) else {
            return;
        };
        // With no read owed, its rows are in memory.
        let passed = !self.pubsub.connections.discovery_unfinished(generation);
        let hold = self.pubsub.qos0_holds.entry(session).or_default();
        *hold = Qos0Hold {
            stored: hold.stored,
            asked: false,
            up_to: None,
            passed,
            awaits,
        };
        self.pubsub.volatile.hold(generation);
    }

    /// A SUBSCRIBE of `session` is served as several requests, and its SUBACK is
    /// `owed`, then sent, after the last of them. Until then its connection is
    /// sent no message, stored or not: with one request a client reads the SUBACK
    /// before the messages of its filters, and it does with several.
    pub fn owe_suback(&mut self, session: SessionId, owed: bool) {
        if let Some(generation) = self.connection_of(session) {
            self.pubsub.connections.set_suback_owed(generation, owed);
            if owed {
                self.lines.holds(generation, None);
            }
            self.raise_qos0_hold(session, false, self.stored_qos0_open(session));
        }
    }

    /// Whether a command without its last answer, fenced or not, or a retained
    /// replay under way, may store a message to be sent at QoS 0 for `session`, or
    /// a SUBACK goes before it.
    #[must_use]
    pub fn stored_qos0_open(&self, session: SessionId) -> bool {
        self.pubsub.stored_qos0.contains_key(&session)
            || self.pubsub.retained.owes(session)
            || self.will_qos0_open(session)
            || self.replaying(session)
            || (self.connection_of(session))
                .is_some_and(|generation| self.pubsub.connections.suback_owed(generation))
    }

    /// Whether nothing keeps the lane of `session` closed any more. That of a
    /// connection that leaves stays closed (`Owner::connection_leaves`).
    fn qos0_hold_ends(&self, session: SessionId, generation: ConnectionGeneration) -> bool {
        !self.pubsub.qos0_holds.is_empty()
            && self.pubsub.qos0_holds.get(&session).is_some_and(|hold| {
                !hold.awaits
                    && (!hold.stored
                        || hold.passed
                            && !self.pubsub.deliveries.has_unsent_qos0(
                                session,
                                generation,
                                self.message_now,
                            ))
            })
            && !self.pubsub.connections.leaves(generation)
    }

    /// The client of `generation` no longer reads, and the connection is to
    /// end. From now on its session is away: what the store may keep for it is
    /// stored, for the next connection. This one takes no stored message to be
    /// sent at QoS 0 any more, which would be lost with it, and its lane is
    /// closed: no later message passes one that is stored (`models/qos0-queue`).
    pub fn connection_leaves(&mut self, generation: ConnectionGeneration) {
        let connections = &mut self.pubsub.connections;
        if connections.index_of(generation).is_some() && !connections.leaves(generation) {
            connections.leave(generation);
            self.pubsub.volatile.hold(generation);
        }
    }

    /// The continuation that serves the lane of `generation` once open, if
    /// it has something to serve and none runs.
    pub(super) fn plan_qos0_release(
        &self,
        generation: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Option<ContinuationId>, Stop> {
        if self.pubsub.close_wakes(generation) {
            return self.qos0_continuation(draft).map(Some);
        }
        Ok(None)
    }

    /// What the close of `closed` ends: each consumed QoS 0 row held for it
    /// is dropped, and its lane opens, to drop what waited.
    pub(super) fn plan_closed_qos0(
        &self,
        closed: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        if self.pubsub.deliveries.has_qos0_ready() {
            for (delivery, target, operation) in self
                .pubsub
                .deliveries
                .qos0_ready_for_generation(closed, &*self.work)
            {
                draft.emit(|| Effect::Qos0Dropped {
                    origin: Qos0Origin::Consumed {
                        delivery,
                        operation,
                    },
                    target: Some(target),
                    receivers: 1,
                    reason: Qos0DropReason::ConnectionClosed,
                })?;
            }
        }
        draft.closed_continuation = self.plan_qos0_release(closed, draft)?;
        Ok(())
    }

    /// Whether `token` ends the delay of a fenced retained command. Dropped, it
    /// leaves its place in the list to a packet that waits for one, and gives
    /// no other answer to wake it.
    #[must_use]
    pub fn retained_kept_until(&self, token: DeadlineToken) -> bool {
        self.pubsub.retained.kept_until(token).is_some()
    }

    pub(super) fn qos0_continuation(&self, draft: &mut Draft) -> Result<ContinuationId, Stop> {
        let continuation = draw(
            &mut draft.counters.continuation,
            ContinuationId::checked_next,
        )?;
        draft.emit(|| Effect::Continue { continuation })?;
        Ok(continuation)
    }

    pub(super) fn qos0_continuation_unless_running(
        &self,
        draft: &mut Draft,
    ) -> Result<Option<ContinuationId>, Stop> {
        if self.pubsub.continuation.is_some() {
            return Ok(None);
        }
        self.qos0_continuation(draft).map(Some)
    }

    pub(super) fn plan_retained_qos0(
        &self,
        session: usize,
        origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let (generation, ingress_order) = origin;
        let Some(connection) = self.pubsub.connection(generation) else {
            return Err(IMPOSSIBLE);
        };
        let InboundPacket::Publish {
            qos: Qos::AtMostOnce,
            retain: true,
            dup: false,
            packet_id: None,
            topic,
            payload,
            properties,
            ..
        } = packet
        else {
            return Self::plan_close(generation, Some(session), CloseReason::ProtocolError, draft);
        };
        if let Some(props) = properties
            && (props.is_empty()
                || props.check().is_err()
                || props.check_payload(payload.as_slice()).is_err())
        {
            return Err(IMPOSSIBLE);
        }
        if ingress_order <= self.pubsub.connections.as_slice()[connection].last_qos0_ingress {
            return Self::plan_close(generation, Some(session), CloseReason::ProtocolError, draft);
        }
        let bytes = carried_bytes(topic, payload, properties.as_deref());
        if !self.pubsub.retained.admits(bytes) || !self.message_goes() {
            return Err(blocked());
        }
        let limits = self.limits.ok_or(IMPOSSIBLE)?;
        if topic.len() as u64 > u64::from(limits.max_topic_bytes)
            || payload.len() as u64 > limits.max_payload_bytes.get()
        {
            return Self::plan_close(
                generation,
                Some(session),
                CloseReason::CapacityExceeded,
                draft,
            );
        }
        let source = &self.sessions.as_slice()[session];
        let live = LiveOrigin::Volatile {
            publication: VolatilePublicationId {
                source: ConnectionKey {
                    session: source.id,
                    generation,
                },
                ingress_order,
            },
        };
        // Dropped for more receivers than an admission takes, the message
        // still gives its topic its value.
        let selected = self.select_qos0(source, topic, live, draft)?;
        // A connected receiver (`settled_connection`) gets the message by its
        // lane, at once, as any published at QoS 0: it keeps its order with
        // them. The store keeps the value, and a copy for each of the others
        // (record 0032).
        let mut lanes = alloc::vec::Vec::new();
        let mut absent = alloc::vec::Vec::new();
        for target in selected.iter().flat_map(|selected| selected.iter()) {
            match self.settled_connection(target.session) {
                Some(generation) => lanes.push(super::LiveQos0Target {
                    target: target.session,
                    connection: Some(ConnectionKey {
                        session: target.session,
                        generation,
                    }),
                    retain: target.rap,
                    group: target.group,
                }),
                None => absent.push(*target),
            }
        }
        self.room_for_receivers(generation, absent.len())?;
        let ids = selected
            .as_ref()
            .and_then(|selected| selected.identifiers());
        let mut flight =
            self.retained_qos0_flight(session, origin, packet, (absent.into(), ids), draft)?;
        let lanes = (lanes, selected.as_ref().map(|of| of.copies(None)));
        let live = self.plan_retained_live(session, packet, live, flight.place, lanes, draft)?;
        flight.loss_recorded = selected.is_none();
        Ok(changed(Change::RetainedSubmit {
            connection,
            flight: alloc::boxed::Box::new(flight),
            live,
        }))
    }

    /// The message of `packet`, whose value the retained command `operation` of
    /// the session at `session` stores, for the clients of `lanes`, whose
    /// identifiers are in `copies`. It waits in the queues if an older one is
    /// there, of its client or retained on its topic: a second issue as the first.
    fn plan_retained_live(
        &self,
        session: usize,
        packet: &InboundPacket,
        origin: LiveOrigin,
        operation: OperationId,
        (lanes, copies): (
            alloc::vec::Vec<super::LiveQos0Target>,
            Option<CopyProperties>,
        ),
        draft: &mut Draft,
    ) -> Result<Option<Live>, Stop> {
        let InboundPacket::Publish {
            topic,
            payload,
            expiry,
            properties,
            ..
        } = packet
        else {
            return Err(IMPOSSIBLE);
        };
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin,
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: *expiry,
            properties: CopyProperties {
                message: properties.clone(),
                ..copies.unwrap_or_default()
            },
        };
        let source = &self.sessions.as_slice()[session];
        let (count, targets) = (lanes.len(), lanes.into_iter());
        let ahead = self.commands_ahead(source.id, topic);
        if !ahead.is_empty() || self.waits_in_queue(&source.client_id, topic, true) {
            let as_stored = (ahead, Some(operation));
            self.plan_live_behind(&source.client_id, message, targets, as_stored, draft)
        } else {
            self.plan_live(message, targets, count, draft)
        }
    }

    /// Submits the retained QoS 0 command of `packet` from the session at
    /// `session`, with a copy for each of `selected`, which `ids` may give
    /// identifiers, at the current route revision: the first time, and again
    /// under a fresh operation after a resolution fenced it.
    fn retained_qos0_flight(
        &self,
        session: usize,
        origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        (selected, ids): (
            alloc::boxed::Box<[super::routing::Selected]>,
            Option<&ReceiverIds<SessionId>>,
        ),
        draft: &mut Draft,
    ) -> Result<RetainedFlight, Stop> {
        let (generation, ingress_order) = origin;
        let InboundPacket::Publish {
            topic,
            payload,
            expiry,
            properties,
            ..
        } = packet
        else {
            return Err(IMPOSSIBLE);
        };
        let source = &self.sessions.as_slice()[session];
        let operation = self.operation(draft)?;
        let request = RequestId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(&mut draft.counters.request, RequestSeq::checked_next)?,
        );
        let publication = PublicationId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(
                &mut draft.counters.publication,
                PublicationSeq::checked_next,
            )?,
        );
        let payload_id = PayloadId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(&mut draft.counters.payload, PayloadSeq::checked_next)?,
        );
        let route_revision = self.route_revision.ok_or(IMPOSSIBLE)?;
        let payload_ref = PayloadRef {
            id: payload_id,
            length: PayloadBytes::new(payload.len() as u64),
        };
        let costs = Costs {
            payload_bytes: payload_ref.length,
            references: References::new(selected.len() as u64 + u64::from(!payload.is_empty())),
            exchange_slots: ExchangeSlots::ZERO,
            receipt_slots: ReceiptSlots::new(1),
        };
        let packed = super::receivers::packed(selected.len(), selected.iter(), true)?;
        let recipe = if let Some(targets) = packed {
            let retained = WideRetainedQos0 {
                operation,
                request,
                publication,
                session: source.id,
                session_revision: source.revision,
                connection: generation,
                ingress_order,
                route_revision,
                message: WideMessage {
                    topic: topic.clone(),
                    payload: payload_ref,
                    costs,
                    targets,
                },
            };
            if let Some(expiry) = expiry {
                Recipe::ExpiringPublication(crate::contract::command::ExpiringPublication {
                    admission: crate::contract::command::ExpiringAdmission::WideQos0(retained),
                    expiry: *expiry,
                })
            } else {
                Recipe::WideRetainedQos0(retained)
            }
        } else {
            let mut targets = BoundedVec::with_capacity(selected.len())?;
            for target in super::receivers::listed(publication, selected.iter()) {
                targets.try_push(target).map_err(|_| IMPOSSIBLE)?;
            }
            let retained = crate::contract::retained::RetainedQos0 {
                operation,
                request,
                publication,
                session: source.id,
                session_revision: source.revision,
                connection: generation,
                ingress_order,
                route_revision,
                topic: topic.clone(),
                payload: payload_ref,
                costs,
                targets,
                retain_targets: super::receivers::flags(selected.len(), selected.iter())?,
            };
            if let Some(expiry) = expiry {
                Recipe::ExpiringPublication(crate::contract::command::ExpiringPublication {
                    admission: crate::contract::command::ExpiringAdmission::Qos0(retained),
                    expiry: *expiry,
                })
            } else {
                Recipe::RetainedQos0(retained)
            }
        };
        let recipe = if let Some(props) = properties {
            Recipe::AnnotatedPublication(crate::contract::command::AnnotatedPublication {
                inner: alloc::boxed::Box::new(recipe),
                properties: props.clone(),
            })
        } else {
            recipe
        };
        let ids = super::receivers::by_place(selected.iter(), ids)?;
        let recipe = super::receivers::with_identifiers(recipe, ids);
        let in_flight = self.plan_submission(operation, recipe, Some(payload.clone()), draft)?;
        Ok(RetainedFlight {
            publication,
            origin: VolatilePublicationId {
                source: ConnectionKey {
                    session: source.id,
                    generation,
                },
                ingress_order,
            },
            in_flight,
            place: operation,
            retired: false,
            outdated: false,
            noted: alloc::vec::Vec::new(),
            targets: selected,
            packet: packet.clone(),
            spared: 0,
            loss_recorded: false,
        })
    }
    fn plan_retained_qos0_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        // A fenced command kept for its reissue is finished: a late answer
        // of it is judged as such.
        let Some(flight) = self.pubsub.retained.get(operation) else {
            return Ok(None);
        };
        if !flight.in_flight.answers.names(effect) {
            return Ok(Some(super::Change::Nothing));
        }
        let outcome = match reply {
            StoreReply::Outcome(outcome) => *outcome,
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
        };
        let verdict = flight
            .in_flight
            .phase
            .on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
        let mut dropped = |reason| flight.dropped(flight.owed(), reason, draft);
        let (phase, facts) = match (verdict, outcome) {
            (Verdict::Transition(CommandPhase::Committed), StoreOutcome::Committed(facts)) => {
                match facts {
                    CommitFacts::RetainedQos0Stored { publication }
                        if publication == flight.publication => {}
                    // Dropped for the absent sessions.
                    CommitFacts::RetainedQos0Short { publication, .. }
                        if publication == flight.publication =>
                    {
                        dropped(Qos0DropReason::CapacityExceeded)?;
                    }
                    _ => return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation })),
                }
                (CommandPhase::Consumed, Some(facts))
            }
            // A fenced command never executed, and the retained mutation
            // is still owed: a clear must remove the previous value
            // ([MQTT-3.3.1-6]). It is kept, and issued again one resolution
            // delay later under a fresh operation, before the later ones of
            // its topic. A newer value of its topic is stored, or its
            // source's session gone, so that it can no longer be admitted:
            // dropped.
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(RejectReason::Fenced),
            ) if !flight.retired && !flight.outdated => {
                draft.receipt_consumed = Some(operation);
                let deadline = self.arm_deadline(draft)?;
                return Ok(Some(changed(Change::RetainedFenceKept {
                    finished: Finished::new(
                        operation,
                        flight.in_flight.answers.clone(),
                        CommandPhase::RejectedCertain,
                        None,
                    ),
                    deadline,
                })));
            }
            // `PreconditionFailed` cannot come here while the publisher's
            // session exists. A session keeps its revision until it ends,
            // and the route revision moves with a subscription change or
            // the end of a session. None is open when the command leaves
            // (`routes_at_rest`); a later change reaches the store behind
            // it, and a later end waits until the store has it.
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(reason),
            ) => {
                dropped(if matches!(reason, RejectReason::CapacityExceeded(_)) {
                    Qos0DropReason::CapacityExceeded
                } else {
                    Qos0DropReason::WriteFailed
                })?;
                (CommandPhase::RejectedCertain, None)
            }
            (Verdict::Transition(CommandPhase::Indeterminate), _) => {
                return Ok(Some(changed(Change::Await {
                    operation,
                    phase: CommandPhase::Indeterminate,
                    resolution: None,
                    armed: if flight.in_flight.deadline().is_none() {
                        Some(self.arm_deadline(draft)?)
                    } else {
                        None
                    },
                })));
            }
            _ => return Err(IMPOSSIBLE),
        };
        draft.receipt_consumed = Some(operation);
        Ok(Some(changed(Change::RetainedDone {
            whole: matches!(facts, Some(CommitFacts::RetainedQos0Stored { .. })),
            finished: Finished::new(operation, flight.in_flight.answers.clone(), phase, facts),
        })))
    }
    pub(super) fn plan_qos0_packet(
        &self,
        session: usize,
        origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let (generation, ingress_order) = origin;
        let Some(connection) = self.pubsub.connection(generation) else {
            return Self::plan_close(generation, Some(session), CloseReason::ProtocolError, draft);
        };
        let InboundPacket::Publish {
            qos: Qos::AtMostOnce,
            dup: false,
            retain: false,
            packet_id: None,
            topic,
            payload,
            expiry,
            properties,
        } = packet
        else {
            return Self::plan_close(generation, Some(session), CloseReason::ProtocolError, draft);
        };
        if let Some(props) = properties
            && (props.is_empty()
                || props.check().is_err()
                || props.check_payload(payload.as_slice()).is_err())
        {
            return Err(IMPOSSIBLE);
        }
        if ingress_order <= self.pubsub.connections.as_slice()[connection].last_qos0_ingress {
            return Self::plan_close(generation, Some(session), CloseReason::ProtocolError, draft);
        }
        let limits = self.limits.ok_or(IMPOSSIBLE)?;
        if topic.len() as u64 > u64::from(limits.max_topic_bytes)
            || payload.len() as u64 > limits.max_payload_bytes.get()
        {
            return Self::plan_close(
                generation,
                Some(session),
                CloseReason::CapacityExceeded,
                draft,
            );
        }
        let source = &self.sessions.as_slice()[session];
        let publication = VolatilePublicationId {
            source: ConnectionKey {
                session: source.id,
                generation,
            },
            ingress_order,
        };
        let origin = LiveOrigin::Volatile { publication };
        let admit = |live| {
            Ok(changed(Change::Qos0Admit {
                connection,
                ingress_order,
                live,
            }))
        };
        let Some(selected) = self.select_qos0(source, topic, origin, draft)? else {
            return admit(None);
        };
        // Its receivers are the sessions connected now, and no open session
        // command changes them. An open change of the subscriptions of one of
        // them, or of its own client, was taken before it, and it waits: an
        // UNSUBSCRIBE stops new messages from the moment it is taken
        // (MQTT-3.10.4-2), and the copies that a SUBSCRIBE commits close the
        // lane before the next message (`hold_qos0`).
        let changes = &self.pubsub.changes;
        if !changes.is_empty()
            && (changes.of(source.id).is_some()
                || selected.iter().any(|to| changes.of(to.session).is_some()))
        {
            return Err(Self::after_changes(draft));
        }
        if selected.len() == 0 {
            draft.emit(|| Effect::Qos0Dropped {
                origin: Qos0Origin::Live(origin),
                target: None,
                receivers: 0,
                reason: Qos0DropReason::NoSubscribers,
            })?;
            return admit(None);
        }
        let ahead = self.commands_ahead(source.id, topic);
        let waits = !ahead.is_empty() || self.waits_in_queue(&source.client_id, topic, false);
        if !waits
            && self.inline_claim_enabled
            && selected.len() == 1
            && !self.pubsub.volatile.has_pending()
            && self.pubsub.volatile.ready.is_empty()
            && let Some(target) = selected.iter().next()
            && let Some(target_gen) = self.connection_of(target.session)
            && self.pubsub.volatile.open(target_gen)
            && let copies = selected.copies(None)
            && let of_ids = copies.wire_len_of(target.session, target.group) as u64
            && let heading = heading_bytes(topic, properties.as_deref()) + of_ids
            && let part = RECEIVER_BYTES + heading
            && let length = payload.len() as u64
            && self
                .pubsub
                .volatile
                .room(1, length, part, self.pubsub.outgoing_limit)
                == 1
            && expiry.is_none_or(|exp| {
                self.message_now
                    .is_some_and(|now| exp.state(now) != ExpiryState::Expired)
            })
        {
            let target_conn = ConnectionKey {
                session: target.session,
                generation: target_gen,
            };
            let properties = heading as usize - topic.len();
            if self.qos0_fits(target_conn, topic, payload, *expiry, properties)
                && self.ready_row(target_conn).is_none()
            {
                // The emission is written once the step is committed, with
                // the PUBLISH's own bytes (`Owner::emit_lent_qos0`).
                let effect = draft.reserve()?;
                return Ok(changed(Change::Qos0Direct {
                    connection,
                    ingress_order,
                    effect,
                    publication,
                    to: target_conn,
                    bytes: length + part,
                    ids: copies.identifiers_of(target.session, target.group),
                }));
            }
        }
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin,
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: *expiry,
            properties: selected.copies(properties.clone()),
        };
        let targets = selected.iter().map(|target| super::LiveQos0Target {
            target: target.session,
            connection: self.live_connection(target.session),
            retain: false,
            group: target.group,
        });
        admit(if waits {
            self.plan_live_behind(&source.client_id, message, targets, (ahead, None), draft)?
        } else {
            self.plan_live(message, targets, selected.len(), draft)?
        })
    }

    /// The connection that takes a live message for `session`.
    #[inline]
    pub(super) fn live_connection(&self, session: SessionId) -> Option<ConnectionKey> {
        let generation = self.connection_of(session);
        generation.map(|generation| ConnectionKey {
            session,
            generation,
        })
    }

    /// The receivers of a message `source` publishes at QoS 0 to `topic`;
    /// `None`: more than an admission takes, and it is dropped.
    fn select_qos0(
        &self,
        source: &super::Session,
        topic: &SharedBytes,
        origin: LiveOrigin,
        draft: &mut Draft,
    ) -> Result<Option<super::routing::Selection>, Stop> {
        let maximum = self.limits.ok_or(IMPOSSIBLE)?.max_targets;
        let message = super::groups::Published {
            source: Some(source.client_id.as_slice()),
            topic: topic.as_slice(),
            qos: Qos::AtMostOnce,
            maximum,
        };
        let mut selected = super::routing::Selection::empty();
        match self.choose_receivers(message, &mut selected, draft) {
            Ok(_) => Ok(Some(selected)),
            Err(super::routing::Refusal::Revision) => Err(IMPOSSIBLE),
            Err(super::routing::Refusal::Capacity) => {
                draft.emit(|| Effect::Qos0Dropped {
                    origin: Qos0Origin::Live(origin),
                    target: None,
                    receivers: maximum.saturating_add(1),
                    reason: Qos0DropReason::CapacityExceeded,
                })?;
                Ok(None)
            }
        }
    }

    /// `message`, published at QoS 0, for the lanes of its `count` receivers
    /// `targets`, in the order it was received.
    pub(super) fn plan_live(
        &self,
        message: LiveMessage,
        targets: impl Iterator<Item = super::LiveQos0Target> + Clone,
        count: usize,
        draft: &mut Draft,
    ) -> Result<Option<Live>, Stop> {
        if count == 0 {
            return Ok(None);
        }
        let short = self.pubsub.volatile.room(
            count,
            message.payload.len() as u64,
            message.part(),
            self.pubsub.outgoing_limit,
        ) < count;
        let first = if short { message.first(count) } else { 0 };
        let shared = alloc::sync::Arc::new(LiveContent::from(message));
        let mut items = alloc::vec::Vec::with_capacity(count);
        items.extend(targets.cycle().skip(first).take(count).map(|to| Volatile {
            shared: shared.clone(),
            target: to.target,
            connection: to.connection,
            retain: to.retain,
            group: to.group,
        }));
        let continuation = self.qos0_continuation_unless_running(draft)?;
        Ok(Some(Live::Queued {
            items,
            continuation,
            short,
        }))
    }

    /// `message` waits behind an earlier one on its topic, of `client_id` or
    /// retained as itself, for its receivers `targets`, if there are any. The
    /// commands `ahead` take their place before it, and `retained` stores its
    /// value.
    #[cold]
    fn plan_live_behind(
        &self,
        client_id: &SharedBytes,
        message: LiveMessage,
        targets: impl Iterator<Item = super::LiveQos0Target>,
        (ahead, retained): (alloc::vec::Vec<OperationId>, Option<OperationId>),
        draft: &mut Draft,
    ) -> Result<Option<Live>, Stop> {
        let targets: alloc::vec::Vec<_> = targets.collect();
        if targets.is_empty() {
            return Ok(None);
        }
        let batch = super::LiveQos0Batch { message, targets };
        let waits = self.plan_queue_wait(
            client_id,
            (batch, alloc::vec::Vec::new()),
            (ahead, retained),
            draft,
        )?;
        Ok(Some(Live::Behind(alloc::boxed::Box::new(waits))))
    }

    /// Whether `connection` takes a packet with `properties` bytes of them.
    fn qos0_fits(
        &self,
        connection: ConnectionKey,
        topic: &SharedBytes,
        payload: &SharedBytes,
        expiry: Option<MessageExpiry>,
        properties: usize,
    ) -> bool {
        let Some(settings) = self
            .pubsub
            .connection(connection.generation)
            .map(|i| self.pubsub.connections.as_slice()[i])
        else {
            return false;
        };
        publish_packet_size(
            topic.len(),
            payload.len(),
            false,
            expiry.is_some(),
            properties,
        )
        .is_some_and(|n| n <= settings.maximum_packet_size as usize)
    }

    pub(super) fn plan_qos0_continue(
        &self,
        continuation: ContinuationId,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if self.pubsub.continuation != Some(continuation) {
            return if self.pubsub.continuations_started {
                Ok(super::Change::Nothing)
            } else {
                Err(IMPOSSIBLE)
            };
        }
        let volatile = &self.pubsub.volatile;
        if let Some(lost) = volatile.lost.front() {
            let more = volatile.lost.len() > 1 || !volatile.ready.is_empty();
            let next = if more || volatile.has_pending() || self.qos0_queues.is_ready() {
                Some(self.qos0_continuation(draft)?)
            } else {
                None
            };
            draft.emit(|| Effect::Qos0Dropped {
                origin: Qos0Origin::Live(lost.origin),
                target: lost.target,
                receivers: lost.receivers,
                reason: lost.reason,
            })?;
            return Ok(changed(Change::Qos0Told { continuation: next }));
        }
        // What waited leaves before what came after: the lanes that may give
        // one go first, one delivery each in its turn.
        if let Some((generation, v)) = volatile.front_ready() {
            // The one place where a lane is judged: what waits leaves if the
            // window takes it, and else asks the output to say when it does.
            let point = volatile.awaits(generation, self.pubsub.outgoing_limit);
            if point.is_none()
                && let Some(change) = self.plan_ready_first(v, draft)?
            {
                return Ok(changed(change));
            }
            let reason = self.qos0_drop_reason(v, point.is_none())?;
            let asks = point.filter(|_| reason.is_none());
            let next = if volatile.other_ready()
                || volatile.has_pending()
                || self.qos0_queues.is_ready()
                || asks.is_none() && volatile.parked(generation) > 1
            {
                Some(self.qos0_continuation(draft)?)
            } else {
                None
            };
            if let Some(point) = asks {
                let connection = v.connection.ok_or(IMPOSSIBLE)?;
                draft.emit(|| Effect::AwaitOutput { connection, point })?;
                return Ok(changed(Change::Qos0Await {
                    point,
                    continuation: next,
                }));
            }
            match reason {
                Some(reason) => {
                    draft.emit(|| Effect::Qos0Dropped {
                        origin: Qos0Origin::Live(v.message().origin),
                        target: Some(v.target),
                        receivers: 1,
                        reason,
                    })?;
                }
                None => self.emit_volatile(v, draft)?,
            }
            if volatile.parked(generation) == 1
                && let Some(connection) = v.connection
                && let bytes = reason.is_none().then(|| v.shared.carried())
                && let Some(point) = volatile.rests_at(generation, bytes, None)
            {
                draft.emit(|| Effect::AwaitOutput { connection, point })?;
            }
            return Ok(changed(Change::Qos0Serve {
                sent: reason.is_none(),
                continuation: next,
            }));
        }
        let Some(v) = self.pubsub.volatile.front_pending() else {
            return self.plan_queue_leave(draft).map(changed);
        };
        let leaves = (v.connection).is_some_and(|key| volatile.open(key.generation));
        if leaves && let Some(change) = self.plan_ready_first(v, draft)? {
            return Ok(changed(change));
        }
        let reason = self.qos0_drop_reason(v, leaves)?;
        // One that is to wait there is looked at next, unless its lane waits
        // for something already.
        let looks = !leaves
            && reason.is_none()
            && (v.connection).is_some_and(|key| volatile.looks(key.generation));
        let next = if volatile.has_more_pending() || self.qos0_queues.is_ready() || looks {
            Some(self.qos0_continuation(draft)?)
        } else {
            None
        };
        if let Some(reason) = reason {
            draft.emit(|| Effect::Qos0Dropped {
                origin: Qos0Origin::Live(v.message().origin),
                target: Some(v.target),
                receivers: 1,
                reason,
            })?;
            return Ok(changed(Change::Qos0Drop { continuation: next }));
        }
        let generation = v.connection.ok_or(IMPOSSIBLE)?.generation;
        // The window of the connection is full, its lane is closed, or
        // earlier deliveries wait: this one waits behind them, in its
        // order. Past what a connection may keep waiting, the oldest is
        // dropped: the client gets the last values.
        if !leaves {
            let nearer = volatile.presses(generation, self.pubsub.outgoing_limit);
            if let Some(point) = nearer {
                let connection = v.connection.ok_or(IMPOSSIBLE)?;
                draft.emit(|| Effect::AwaitOutput { connection, point })?;
            }
            let full = self.pubsub.volatile.parked(generation) >= QOS0_PARKED;
            if full {
                let oldest = (self.pubsub.volatile.lanes.get(&generation))
                    .and_then(|lane| lane.parked.front())
                    .ok_or(IMPOSSIBLE)?;
                draft.emit(|| Effect::Qos0Dropped {
                    origin: Qos0Origin::Live(oldest.message().origin),
                    target: Some(oldest.target),
                    receivers: 1,
                    reason: Qos0DropReason::OutputSaturated,
                })?;
            }
            return Ok(changed(Change::Qos0Park {
                generation,
                full,
                nearer,
                continuation: next,
            }));
        }
        self.emit_volatile(v, draft)?;
        Ok(changed(Change::Qos0Send { continuation: next }))
    }

    /// The stored message that goes to the client of `v` before it: one that
    /// memory has ready for it. A commit makes many copies ready, and its step
    /// sends the first of them only: a message published after it, at QoS 0,
    /// would pass the others.
    fn plan_ready_first(&self, v: &Volatile, draft: &mut Draft) -> Result<Option<Change>, Stop> {
        let Some((slot, d)) = v.connection.and_then(|to| self.ready_row(to)) else {
            return Ok(None);
        };
        let Emission::Frame(sent) = self.plan_delivery_emit(d, true, draft)? else {
            return Ok(None);
        };
        Ok(Some(Change::EmitFirst {
            slot,
            sent,
            continuation: self.qos0_continuation(draft)?,
        }))
    }

    /// The stored message to send next on `connection`, if nothing holds it.
    fn ready_row(&self, connection: ConnectionKey) -> Option<(usize, &Delivery)> {
        if self.pubsub.deliveries.is_empty() {
            return None;
        }
        let generation = self.connection_of(connection.session)?;
        let settings = self.pubsub.connections.as_slice()[self.pubsub.connection(generation)?];
        let room = self.pubsub.takes_message(&settings);
        self.pubsub
            .next_send(connection.session, generation, self.message_now, room)
            .filter(|(_, d)| {
                generation == connection.generation
                    && matches!(d.phase, Phase::AwaitPuback)
                    && d.ready_to_send(generation, room)
            })
    }

    /// Why a volatile delivery cannot be sent now, if it cannot. Its receiver
    /// is judged again only as it `leaves`, when the access policy is no
    /// longer the one it was chosen under: the policy then in force decides.
    fn qos0_drop_reason(&self, v: &Volatile, leaves: bool) -> Result<Option<Qos0DropReason>, Stop> {
        let message = v.message();
        let expiry = message.expiry;
        if let Some(expiry) = expiry {
            let now = self.message_now.ok_or(IMPOSSIBLE)?;
            if expiry.state(now) == ExpiryState::Expired {
                return Ok(Some(Qos0DropReason::MessageExpired));
            }
        }
        Ok(match v.connection {
            None => Some(Qos0DropReason::DestinationAbsent),
            Some(key) if self.connection_of(v.target) != Some(key.generation) => {
                Some(Qos0DropReason::ConnectionClosed)
            }
            Some(_)
                if leaves
                    && message.access_revision != self.access_revision()
                    && !self.may_read(v.target, message.topic.as_slice()) =>
            {
                Some(Qos0DropReason::AccessRevoked)
            }
            Some(key)
                if !self.qos0_fits(
                    key,
                    &message.topic,
                    &message.payload,
                    expiry,
                    message.properties.wire_len_of(v.target, v.group),
                ) =>
            {
                Some(Qos0DropReason::PacketTooLarge)
            }
            _ => None,
        })
    }

    fn emit_volatile(&self, v: &Volatile, draft: &mut Draft) -> Result<(), Stop> {
        let connection = v.connection.ok_or(IMPOSSIBLE)?;
        let message = v.message();
        draft.emit(|| Effect::EmitQos0 {
            connection,
            frame: Qos0Frame::Live(LiveFrame::Shared(v.shared.clone())),
            cause: DeliveryCause::LiveExact,
            retain: v.retain,
            topic: message.topic.clone(),
            payload: message.payload.clone(),
            expiry: message.expiry.map(alloc::boxed::Box::new),
            properties: message.properties.of_copy(v.target, v.group),
        })?;
        Ok(())
    }

    /// The output of `connection` answers a lane that waits for it.
    pub(super) fn plan_output_gone(
        &self,
        connection: ConnectionKey,
        gone: OutputMark,
        waited: bool,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let volatile = &self.pubsub.volatile;
        if volatile.parked(connection.generation) == 0
            && let Some(point) = volatile.rests_at(connection.generation, None, Some(gone))
        {
            draft.emit(|| Effect::AwaitOutput { connection, point })?;
        }
        let connection = connection.generation;
        Ok(changed(Change::OutputGone {
            connection,
            gone,
            waited,
            continuation: self.plan_output_wake(connection, draft)?,
        }))
    }

    /// It did not take a live message: it is lost.
    pub(super) fn plan_live_refused(
        &self,
        connection: ConnectionKey,
        origin: LiveOrigin,
        bytes: u64,
        reason: Qos0DropReason,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        draft.emit(|| Effect::Qos0Dropped {
            origin: Qos0Origin::Live(origin),
            target: Some(connection.session),
            receivers: 1,
            reason,
        })?;
        let connection = connection.generation;
        Ok(changed(Change::LiveRefused {
            connection,
            bytes,
            continuation: self.plan_output_wake(connection, draft)?,
        }))
    }

    /// The continuation that looks at the lane of `connection`, if something
    /// waits there and none runs.
    fn plan_output_wake(
        &self,
        connection: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Option<ContinuationId>, Stop> {
        if self.pubsub.output_wakes(connection) {
            return self.qos0_continuation(draft).map(Some);
        }
        Ok(None)
    }

    fn plan_qos0_terminal(
        &self,
        effect: EffectId,
        connection: ConnectionKey,
        reason: Option<Qos0DropReason>,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if let Some(slot) = self.pubsub.deliveries.slot_by_frame(effect) {
            let d = self.pubsub.deliveries.row(slot);
            if let Phase::Qos0Writing(finished) = &d.phase
                && d.frame == Some((effect, connection))
            {
                if let Some(reason) = reason {
                    draft.emit(|| Effect::Qos0Dropped {
                        origin: Qos0Origin::Consumed {
                            delivery: d.id,
                            operation: finished.operation,
                        },
                        target: Some(d.target),
                        receivers: 1,
                        reason,
                    })?;
                }
                return Ok(Some(changed(Change::Finished {
                    slot,
                    finished: (**finished).clone(),
                })));
            }
        }
        Ok(None)
    }

    pub(super) fn plan_qos0_refusal(
        &self,
        effect: EffectId,
        connection: ConnectionKey,
        reason: Qos0DropReason,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        Ok(self
            .plan_qos0_terminal(effect, connection, Some(reason), draft)?
            .unwrap_or(super::Change::Nothing))
    }

    pub(super) fn plan_qos0_or_pubsub_frame(
        &self,
        effect: EffectId,
        connection: ConnectionKey,
        progress: FrameProgress,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        let qos0_terminal = match progress {
            FrameProgress::Expired => Some(Some(Qos0DropReason::MessageExpired)),
            FrameProgress::Failed => Some(Some(Qos0DropReason::WriteFailed)),
            FrameProgress::Written { confirmed, total } if total > 0 && confirmed == total => {
                Some(None)
            }
            _ => None,
        };
        let found = if MUTANT_STALE_OUTGOING_FRAME_RESULT {
            self.pubsub
                .deliveries
                .iter()
                .find(|(_, d)| !d.retired && d.frame.is_some_and(|(_, sent)| sent == connection))
        } else {
            self.pubsub
                .deliveries
                .slot_by_frame(effect)
                .and_then(|slot| {
                    let d = self.pubsub.deliveries.row(slot);
                    (d.frame == Some((effect, connection))).then_some((slot, d))
                })
        };
        let Some((slot, d)) = found else {
            return Ok(None);
        };
        if let Some(reason) = qos0_terminal
            && let Phase::Qos0Writing(finished) = &d.phase
        {
            if let Some(reason) = reason {
                draft.emit(|| Effect::Qos0Dropped {
                    origin: Qos0Origin::Consumed {
                        delivery: d.id,
                        operation: finished.operation,
                    },
                    target: Some(d.target),
                    receivers: 1,
                    reason,
                })?;
            }
            return Ok(Some(changed(Change::Finished {
                slot,
                finished: (**finished).clone(),
            })));
        }
        if d.retired {
            return Ok(None);
        }
        // A callback for a replaced generation never establishes transmission
        // authority for the new connection or for another reusable PI.
        if self.connection_of(d.target) != Some(connection.generation) {
            return Ok(None);
        }
        let change = match progress {
            FrameProgress::Expired
                if matches!(d.phase, Phase::AwaitPuback)
                    && d.certain_never_started
                    && d.expiry().is_some_and(|expiry| {
                        self.message_now
                            .is_some_and(|now| expiry.state(now) == ExpiryState::Expired)
                    }) =>
            {
                Change::Expire {
                    slot,
                    in_flight: self.submit_expiry(d, draft)?,
                }
            }
            FrameProgress::Expired if matches!(d.phase, Phase::AwaitPuback) => {
                Change::NotStarted { slot }
            }
            FrameProgress::Written { confirmed, total } if confirmed > 0 && confirmed <= total => {
                Change::Written {
                    slot,
                    complete: confirmed == total,
                    effect,
                    connection,
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(changed(change)))
    }

    pub(super) fn plan_settings(
        &self,
        connection: ConnectionGeneration,
        receive_maximum: u16,
        maximum_packet_size: u32,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if self.is_closed(connection) {
            return Ok(super::Change::Nothing);
        }
        if receive_maximum == 0 || maximum_packet_size == 0 {
            return Err(IMPOSSIBLE);
        }
        let index = self.pubsub.connection(connection);
        if index.is_none() && self.pubsub.connections.len() == self.pubsub.connections.capacity() {
            draft.close(connection, CloseReason::CapacityExceeded)?;
            return Ok(super::Change::Nothing);
        }
        let mut value = Connection {
            generation: connection,
            last_qos0_ingress: 0,
            maximum_packet_size,
            receive_maximum: receive_maximum.min(MAX_OUTGOING_WINDOW),
            rescan_needed: false,
            caught_up: false,
            dirty_during_load: false,
            unread: super::connections::NOT_UNREAD,
            leaves: false,
            suback_owed: false,
        };
        if let Some(index) = index {
            let current = self.pubsub.connections.as_slice()[index];
            if current.receive_maximum != value.receive_maximum
                || current.maximum_packet_size != value.maximum_packet_size
            {
                return Err(IMPOSSIBLE);
            }
            value = current;
        }
        Ok(changed(Change::Settings { index, value }))
    }

    /// Correlates an ACK to the current occurrence eligible on this exact
    /// generation. Local write callbacks are not prerequisites for MQTT ACKs.
    #[must_use]
    pub fn puback_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
    ) -> Option<PubackTarget> {
        self.outgoing_ack_target(connection, packet_id, |delivery, _| {
            delivery.qos == Qos::AtLeastOnce && matches!(delivery.phase, Phase::AwaitPuback)
        })
    }

    #[must_use]
    pub fn qos2_ack_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        kind: Qos2Ack,
    ) -> Option<PubackTarget> {
        self.outgoing_ack_target(connection, packet_id, |delivery, claim| {
            delivery.qos == Qos::ExactlyOnce
                && match kind {
                    Qos2Ack::Pubrec => matches!(delivery.phase, Phase::AwaitPuback),
                    Qos2Ack::Pubcomp => {
                        claim.await_pubcomp && matches!(delivery.phase, Phase::AwaitPuback)
                    }
                }
        })
    }

    /// The packet identifiers of the outgoing deliveries `session` holds:
    /// those an acknowledgement of its client can name.
    pub fn outgoing_packet_ids(
        &self,
        session: SessionId,
    ) -> impl Iterator<Item = OutboundPacketId> + '_ {
        let deliveries = &self.pubsub.deliveries;
        deliveries
            .session(session)
            .into_iter()
            .flat_map(|held| held.all.iter())
            .filter_map(|index| deliveries.row(index).claim.map(|claim| claim.packet_id))
    }

    /// What an acknowledgement of `packet_id` read now on `connection` names:
    /// the delivery whose PUBLISH or PUBREL an adapter accepted for that
    /// connection, and that still waits for one. A frame that waits in the
    /// box was not sent: nothing the peer said can be about it.
    #[must_use]
    pub fn sent_ack_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
    ) -> Option<PubackTarget> {
        self.outgoing_ack_target(connection, packet_id, |delivery, _| {
            delivery.qos != Qos::AtMostOnce && matches!(delivery.phase, Phase::AwaitPuback)
        })
        .filter(|target| !self.outbox.holds(target.frame))
    }

    /// The outgoing deliveries whose PUBLISH or PUBREL was emitted and that
    /// are not over.
    #[must_use]
    pub fn emitted_deliveries(&self) -> usize {
        self.pubsub.deliveries.frames()
    }

    /// Whether the owner currently holds any expiring deliveries or volatile
    /// publications requiring up-to-date message clock observations.
    #[must_use]
    pub fn has_expiring_messages(&self) -> bool {
        self.pubsub.deliveries.has_expiring() || self.pubsub.volatile.expiring_count > 0
    }

    fn outgoing_ack_slot(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        eligible: impl Fn(&Delivery, DeliveryClaim) -> bool,
    ) -> Option<(usize, PubackTarget)> {
        if self.connection_of(connection.session) != Some(connection.generation) {
            return None;
        }
        if !MUTANT_IGNORE_OCCUPIED_PI && !MUTANT_EARLY_PI_RELEASE {
            let idx = self
                .pubsub
                .deliveries
                .slot_by_target_pi(connection.session, packet_id)?;
            let delivery = self.pubsub.deliveries.row(idx);
            let claim = delivery.claim?;
            let (frame, sent) = delivery.frame?;
            return (eligible(delivery, claim)
                && sent == connection
                && claim.packet_id == packet_id)
                .then_some((
                    idx,
                    PubackTarget {
                        delivery: delivery.id,
                        claim: claim.operation,
                        frame,
                    },
                ));
        }
        let sd = self.pubsub.deliveries.session(connection.session)?;
        sd.all.iter().find_map(|idx| {
            let delivery = self.pubsub.deliveries.row(idx);
            let claim = delivery.claim?;
            let (frame, sent) = delivery.frame?;
            (eligible(delivery, claim) && sent == connection && claim.packet_id == packet_id)
                .then_some((
                    idx,
                    PubackTarget {
                        delivery: delivery.id,
                        claim: claim.operation,
                        frame,
                    },
                ))
        })
    }

    fn outgoing_ack_target(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        eligible: impl Fn(&Delivery, DeliveryClaim) -> bool,
    ) -> Option<PubackTarget> {
        self.outgoing_ack_slot(connection, packet_id, eligible)
            .map(|(_, target)| target)
    }

    pub(super) fn plan_observed_qos2_ack(
        &self,
        connection: ConnectionKey,
        kind: Qos2Ack,
        packet_id: OutboundPacketId,
        reason: u8,
        target: Option<PubackTarget>,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if self.connection_of(connection.session) != Some(connection.generation) {
            return Ok(super::Change::Nothing);
        }
        if !kind.accepts(reason) {
            return Self::plan_close(
                connection.generation,
                self.session_of(connection.generation),
                CloseReason::ProtocolError,
                draft,
            );
        }
        let Some(target) = target else {
            return Ok(super::Change::Nothing);
        };
        if self.qos2_ack_target(connection, packet_id, kind) != Some(target) {
            return Ok(super::Change::Nothing);
        }
        let slot = self.pubsub.delivery(target.delivery).ok_or(IMPOSSIBLE)?;
        let delivery = self.pubsub.deliveries.row(slot);
        if kind == Qos2Ack::Pubrec {
            if delivery.claim.is_some_and(|c| c.await_pubcomp) {
                if reason < 0x80 && delivery.frame.is_some_and(|(_, sent)| sent == connection) {
                    draft.frame(connection, OutboundFrame::Pubrel { packet_id })?;
                }
                return Ok(super::Change::Nothing);
            }
            return Ok(changed(self.after_pubrec(slot, delivery, reason, draft)?));
        }
        let operation = self.operation(draft)?;
        let recipe = Recipe::FinishDelivery(self.finish_recipe(delivery, operation)?);
        let in_flight = self.plan_submission(operation, recipe, None, draft)?;
        Ok(changed(Change::Finish { slot, in_flight }))
    }

    fn after_pubrec(
        &self,
        slot: usize,
        delivery: &Delivery,
        reason: u8,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let operation = self.operation(draft)?;
        let guarded = self.finish_recipe(delivery, operation)?;
        // A negative PUBREC terminates the exchange without sending PUBREL.
        if reason >= 0x80 {
            let in_flight =
                self.plan_submission(operation, Recipe::FinishDelivery(guarded), None, draft)?;
            return Ok(Change::Finish { slot, in_flight });
        }
        let rank = delivery.pubrec_rank.unwrap_or(self.pubsub.next_pubrec_rank);
        let in_flight =
            self.plan_submission(operation, Recipe::PreparePubrel(guarded), None, draft)?;
        Ok(Change::PreparePubrel {
            slot,
            in_flight,
            rank,
        })
    }

    pub(super) fn plan_observed_puback(
        &self,
        connection: ConnectionKey,
        packet_id: OutboundPacketId,
        reason: u8,
        target: Option<PubackTarget>,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if self.connection_of(connection.session) != Some(connection.generation) {
            return Ok(super::Change::Nothing);
        }
        if !Acknowledgement::Puback.accepts(reason) {
            return Self::plan_close(
                connection.generation,
                self.session_of(connection.generation),
                CloseReason::ProtocolError,
                draft,
            );
        }
        let Some(target) = target else {
            return Ok(super::Change::Nothing);
        };
        let Some((slot, matched)) = self.outgoing_ack_slot(connection, packet_id, |delivery, _| {
            delivery.qos == Qos::AtLeastOnce && matches!(delivery.phase, Phase::AwaitPuback)
        }) else {
            return Ok(super::Change::Nothing);
        };
        if matched != target {
            return Ok(super::Change::Nothing);
        }
        let delivery = self.pubsub.deliveries.row(slot);
        let operation = self.operation(draft)?;
        let recipe = Recipe::FinishDelivery(FinishDelivery {
            operation,
            delivery: target.delivery,
            target: delivery.target,
            target_revision: delivery.revision,
            packet_id,
            claim: target.claim,
        });
        let in_flight = self.plan_submission(operation, recipe, None, draft)?;
        Ok(changed(Change::Finish { slot, in_flight }))
    }

    pub(super) fn plan_pubsub_packet(
        &self,
        session_index: usize,
        connection: ConnectionGeneration,
        packet: &InboundPacket,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let session = &self.sessions.as_slice()[session_index];
        let key = ConnectionKey {
            session: session.id,
            generation: connection,
        };
        if let InboundPacket::Puback { packet_id, reason } = packet {
            // Legacy synchronous adapters associate and consume in this
            // single transition. Product input freezes the target earlier.
            return self.plan_observed_puback(
                key,
                *packet_id,
                *reason,
                self.puback_target(key, *packet_id),
                draft,
            );
        }
        if let InboundPacket::Qos2Ack {
            kind,
            packet_id,
            reason,
        } = packet
        {
            return self.plan_observed_qos2_ack(
                key,
                *kind,
                *packet_id,
                *reason,
                self.qos2_ack_target(key, *packet_id, *kind),
                draft,
            );
        }
        if self.lifecycle_mutates_routes() {
            return Err(blocked());
        }
        let (packet_id, subscribing) = match packet {
            InboundPacket::Subscribe { packet_id, .. } => (*packet_id, true),
            InboundPacket::Unsubscribe { packet_id, .. } => (*packet_id, false),
            _ => return Err(IMPOSSIBLE),
        };
        // An exchange or another request may carry the same identifier: each has
        // its own answer. One change of a session at a time: this one waits for
        // its own, or for a place, and that closes no group.
        if self.pubsub.changes.of(session.id).is_some() || !self.pubsub.changes.open() {
            return Err(blocked());
        }
        if self.pubsub.connection(connection).is_none() {
            return Self::plan_close(
                connection,
                Some(session_index),
                CloseReason::ProtocolError,
                draft,
            );
        }
        let (changes, results, adds) = self.subscription_changes(session.id, packet, draft)?;
        if changes.is_empty() {
            draft.frame(
                key,
                if subscribing {
                    OutboundFrame::Suback { packet_id, results }
                } else {
                    OutboundFrame::Unsuback { packet_id, results }
                },
            )?;
            return Ok(super::Change::Nothing);
        }
        // Validate route capacity without cloning the entire route table.
        if self.projected_route_count(session.id, changes.as_slice()) > self.routes.capacity() {
            let mut refused = results;
            for code in &mut refused.codes[..usize::from(refused.len)] {
                if *code < 128 {
                    *code = if subscribing { 0x97 } else { 0x83 };
                }
            }
            draft.frame(
                key,
                if subscribing {
                    OutboundFrame::Suback {
                        packet_id,
                        results: refused,
                    }
                } else {
                    OutboundFrame::Unsuback {
                        packet_id,
                        results: refused,
                    }
                },
            )?;
            return Ok(super::Change::Nothing);
        }
        let mut control_changes = BoundedVec::with_capacity(changes.len())?;
        for c in changes.as_slice() {
            control_changes
                .try_push(c.clone())
                .map_err(|_| IMPOSSIBLE)?;
        }
        let operation = self.operation(draft)?;
        let sent = self.route_revision.ok_or(IMPOSSIBLE)?;
        let update = UpdateSubscriptions {
            operation,
            session: session.id,
            session_revision: session.revision,
            route_revision: sent,
            changes,
        };
        let recipe = Recipe::UpdateSubscriptions(update);
        let in_flight = self.plan_submission(operation, recipe, None, draft)?;
        Ok(changed(Change::Control(alloc::boxed::Box::new(Control {
            session: session.id,
            session_revision: session.revision,
            connection: key,
            packet_id,
            packet: packet.clone(),
            results,
            changes: control_changes,
            adds,
            sent,
            in_flight,
        }))))
    }

    /// The first of `count` consecutive identities, which no other
    /// publication takes.
    pub(super) fn reserve_publications(
        &self,
        count: u64,
        draft: &mut Draft,
    ) -> Result<PublicationId, Stop> {
        let exhausted = Stop::Exhausted(Exhaustion::IdentityCounter);
        let first = draft.counters.publication.ok_or(exhausted)?;
        let last = first.get().checked_add(count - 1).ok_or(exhausted)?;
        draft.counters.publication = last.checked_add(1).map(PublicationSeq::new);
        Ok(PublicationId::new(
            self.incarnation,
            self.epoch,
            self.id,
            first,
        ))
    }

    /// What `packet` changes, the answer to each filter, and how many filters
    /// it adds to the session. A filter that finds no room waits for the end of
    /// the changes in flight, which may leave some, and is refused without any.
    /// One is refused too if a message could match more subscriptions of the
    /// session with an identifier than a copy takes (`owner/identified.rs`).
    fn subscription_changes(
        &self,
        session: SessionId,
        packet: &InboundPacket,
        draft: &mut Draft,
    ) -> Result<(BoundedVec<GrantedSubscriptionChange>, FilterResults, usize), Stop> {
        let mut changes = BoundedVec::with_capacity(MAX_FILTERS)?;
        let mut adds = 0;
        let mut codes = [0u8; MAX_FILTERS];
        let mut len = 0usize;
        match packet {
            InboundPacket::Subscribe {
                filters, denied, ..
            } => {
                // Those with an identifier that the packet adds.
                let mut identified = 0;
                let taken = self.routes.len() + self.pubsub.changes.added();
                let room = self.routes.capacity().saturating_sub(taken);
                for item in filters.as_slice() {
                    if denied & (1 << len) != 0 {
                        codes[len] = 0x87;
                        len += 1;
                        continue;
                    }
                    if !crate::contract::topic::valid_filter(item.filter.as_slice()) {
                        codes[len] = 0x8f;
                        len += 1;
                        continue;
                    }
                    let repeated = changes
                        .as_slice()
                        .iter()
                        .any(|c: &GrantedSubscriptionChange| c.topic == item.filter);
                    let held = self.route_by_key.get(&(session, item.filter.clone()));
                    let adds_identifier = !repeated
                        && super::identified::is_counted(&item.filter, item.identifier)
                        && !held.is_some_and(|&index| self.is_identified(index));
                    if adds_identifier && !self.takes_identifier(session, &item.filter, identified)
                    {
                        codes[len] = 0x97;
                        len += 1;
                        continue;
                    }
                    if !repeated && held.is_none() {
                        if adds == room {
                            if !self.pubsub.changes.is_empty() {
                                return Err(Self::after_changes(draft));
                            }
                            codes[len] = 0x97;
                            len += 1;
                            continue;
                        }
                        adds += 1;
                    }
                    identified += usize::from(adds_identifier);
                    let granted = item.qos;
                    codes[len] = granted.to_wire();
                    len += 1;
                    changes
                        .try_push(GrantedSubscriptionChange {
                            topic: item.filter.clone(),
                            granted: Some(granted),
                            options: item.options,
                            identifier: item.identifier,
                        })
                        .map_err(|_| IMPOSSIBLE)?;
                }
            }
            InboundPacket::Unsubscribe { filters, .. } => {
                for topic in filters.as_slice() {
                    let allowed = crate::contract::topic::valid_filter(topic.as_slice());
                    let removed_before = changes
                        .as_slice()
                        .iter()
                        .any(|c| c.topic == *topic && c.granted.is_none());
                    let present = allowed
                        && !removed_before
                        && self.route_by_key.contains_key(&(session, topic.clone()));
                    codes[len] = if !allowed {
                        0x8f
                    } else if present {
                        0
                    } else {
                        0x11
                    };
                    len += 1;
                    // Nothing to remove, nothing for the store: no change of
                    // this session is under way (`plan_pubsub_packet`).
                    if present {
                        changes
                            .try_push(GrantedSubscriptionChange {
                                topic: topic.clone(),
                                granted: None,
                                options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
                                identifier: None,
                            })
                            .map_err(|_| IMPOSSIBLE)?;
                    }
                }
            }
            _ => return Err(IMPOSSIBLE),
        }
        if len == 0 || len > MAX_FILTERS {
            return Err(IMPOSSIBLE);
        }
        if let Some(limits) = self.limits
            && changes.as_slice().iter().any(|c| {
                c.granted.is_some() && c.topic.len() as u64 > u64::from(limits.max_topic_bytes)
            })
        {
            return Err(IMPOSSIBLE);
        }
        Ok((
            changes,
            FilterResults::new(&codes[..len]).map_err(|_| IMPOSSIBLE)?,
            adds,
        ))
    }

    fn projected_route_count(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
    ) -> usize {
        let mut count = self.routes.len();
        for (i, change) in changes.iter().enumerate() {
            if changes[i + 1..]
                .iter()
                .any(|later| later.topic == change.topic)
            {
                continue;
            }
            let existed = self
                .route_by_key
                .contains_key(&(session, change.topic.clone()));
            match (existed, change.granted.is_some()) {
                (true, false) => count = count.saturating_sub(1),
                (false, true) => count = count.saturating_add(1),
                _ => {}
            }
        }
        count
    }

    /// The expired messages to remove now, which no connection ever sent. Those
    /// of a session with an operation in flight wait for its answer: the store
    /// may have ended the session, and removed them with it. At most
    /// `MAX_CONCURRENT_SESSION_OPENS` sessions have one.
    fn removals_due(&self) -> impl Iterator<Item = (usize, &Delivery)> {
        let deliveries = &self.pubsub.deliveries;
        let candidates = deliveries.control_candidates().iter();
        candidates
            .map(|&slot| (slot, deliveries.row(slot)))
            .filter(|(_, d)| {
                d.control_ready(self.message_now) && !self.session_is_changing(d.target)
            })
    }

    /// Whether a wake would find a message to remove.
    pub(super) fn has_control_work(&self) -> bool {
        self.removals_due().next().is_some()
    }

    pub(super) fn plan_pubsub_control_work(
        &self,
        session: Option<SessionId>,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if !self.receipts.control_available() {
            return Ok(None);
        }
        let Some((slot, d)) = self
            .removals_due()
            .filter(|(_, d)| session.is_none_or(|session| d.target == session))
            .min_by_key(|(_, d)| d.id)
        else {
            return Ok(None);
        };
        let in_flight = self.submit_expiry(d, draft)?;
        Ok(Some(changed(Change::Expire { slot, in_flight })))
    }

    /// The read of stored work selected by `plan_work`. It is emitted only if
    /// the adapter admitted one (`Owner::set_page_reads_admitted`) and the
    /// stored messages have room for its page, which it takes; otherwise the
    /// step hands its input back before any effect or correlation.
    fn plan_page_read(
        &self,
        session: SessionId,
        connection: usize,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if !self.page_reads_admitted {
            draft.page_refused = true;
            return Err(Stop::Need(super::PAGE_REFUSED));
        }
        let connections = &self.pubsub.connections;
        let generation = connections.as_slice()[connection].generation;
        let mut rows = u32::try_from(self.pubsub.free_rows())
            .map_or(WORK_PAGE_LIMIT, |free| free.min(WORK_PAGE_LIMIT));
        let mut bytes = (self.pubsub).read_bytes(session, generation, self.page_reads_wait);
        let until = self.pubsub.deliveries.end_of_gap(session).map(|d| d.id);
        let room = |bytes| self.pubsub.has_room(self.pubsub.taken_bytes(), bytes);
        if until.is_some() && !room(bytes) && !connections.left_out(generation) {
            // Nothing may be in the gap: this asks. If there is something, the
            // messages kept behind it give their room to the next read.
            (rows, bytes) = (rows.min(1), 0);
        }
        if rows == 0 || !room(bytes) {
            draft.page_refused = true;
            return Err(Stop::Need(CapacityNeed {
                resource: Resource::PayloadBytes,
                // It can go on with the least page, whatever it would ask for.
                amount: connections.page_bytes(generation),
                wake: WakeCondition::ResourceReleased,
            }));
        }
        let after = connections
            .after_of(generation)
            .or_else(|| connections.known_through_of(generation));
        let effect = draft.emit(|| Effect::LoadWork {
            session,
            limit: rows,
            after,
            until,
            bytes,
        })?;
        Ok(changed(Change::Scan {
            connection,
            read: Read {
                effect,
                session,
                after,
                until,
                rows,
                bytes,
                ended: alloc::vec::Vec::new(),
            },
        }))
    }

    pub(super) fn plan_work(
        &self,
        session: SessionId,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if let Some(change) = self.plan_pubsub_control_work(Some(session), draft)? {
            return Ok(change);
        }
        let Some(generation) = self.connection_of(session) else {
            return Ok(super::Change::Nothing);
        };
        let Some(connection) = self.pubsub.connection(generation) else {
            return Ok(super::Change::Nothing);
        };
        if let Some(page) = self.plan_replay_page(session, draft)? {
            return Ok(changed(Change::ReplayPage(alloc::boxed::Box::new(page))));
        }
        if let Some(change) = self.plan_held(session, generation, draft)? {
            return Ok(change);
        }
        if self.qos0_hold_ends(session, generation) {
            return Ok(changed(Change::Qos0HoldEnds {
                session,
                generation,
                continuation: self.plan_qos0_release(generation, draft)?,
            }));
        }
        let settings = self.pubsub.connections.as_slice()[connection];
        let room = self.pubsub.takes_message(&settings);
        let loading = self.read_held(session, generation);
        let needs_scan = settings.rescan_needed || self.pubsub.connections.has_after(generation);
        if let Some(sd) = self.pubsub.deliveries.session(session)
            && !sd.all.is_empty()
        {
            let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
            let busy = usize::from(sd.busy);
            let inline_pending = sd.inline_pending.len();
            if sent + busy + inline_pending == sd.all.len() {
                if !room || loading || (inline_pending > 0 && !needs_scan) {
                    return Ok(super::Change::Nothing);
                }
                if inline_pending == 0 {
                    return self.plan_page_read(session, connection, draft);
                }
            }
        }
        let next = self
            .pubsub
            .next_send(session, generation, self.message_now, room);
        let mut claim_target = None;
        let mut consume_target = None;
        let mut allow_prefetch = true;
        // The connection of a session in memory runs the exchanges of its copies
        // too: they leave the store as those at QoS 0 do.
        let consumes = self.consumes(session, generation);
        if let Some((_, d)) = next
            && waits_for_others(d, generation, room)
        {
            let sd = self.pubsub.deliveries.session(session).ok_or(IMPOSSIBLE)?;
            if sd.queued == 0 && (!room || !needs_scan || loading) {
                return Ok(super::Change::Nothing);
            }
            // A lost (Indeterminate) claim/consume result must be reconciled
            // before later deliveries proceed. Healthy Submitted claims
            // pipeline QoS 1/2 claims within Receive Maximum; healthy
            // Submitted consumes pipeline QoS 0 consumes within
            // QOS0_CONSUMED_WINDOW without reordering across QoS classes.
            let (candidate, can_prefetch) = self.pubsub.next_pipelined_action(
                session,
                generation,
                self.message_now,
                (room, settings.receive_maximum),
                consumes,
                |operation| self.is_submitted(operation),
            );
            match candidate {
                Some(deliveries::PipelinedAction::Claim(slot, d)) => {
                    claim_target = Some((slot, d));
                }
                Some(deliveries::PipelinedAction::Consume(slot, d)) => {
                    consume_target = Some((slot, d));
                }
                None if can_prefetch && !loading && needs_scan => {
                    allow_prefetch = true;
                }
                None => {
                    return Ok(super::Change::Nothing);
                }
            }
        } else {
            allow_prefetch = false;
        }
        if claim_target.is_none()
            && consume_target.is_none()
            && let Some((slot, d)) = next
            && let Phase::Qos0Ready(finished, connection) = &d.phase
        {
            let (emission, _) =
                self.plan_consumed(d, finished.operation, *connection, false, draft)?;
            return Ok(changed(Change::Consumed {
                slot,
                finished: (**finished).clone(),
                emission,
                held_for: None,
            }));
        }
        if claim_target.is_none()
            && consume_target.is_none()
            && let Some((slot, d)) = next
            && matches!(d.phase, Phase::AwaitPuback)
            && d.ready_to_send(generation, room)
        {
            match self.plan_delivery_emit(d, true, draft)? {
                Emission::Frame(sent) => {
                    return Ok(changed(Change::Emit { slot, sent }));
                }
                Emission::TooLarge => {
                    // MQTT-3.1.2-25: the PUBLISH is not sent and the delivery
                    // ends as a completed one. The finish guarded by its
                    // claim ends the claim and the obligation together, once.
                    let operation = self.operation(draft)?;
                    let in_flight = self.plan_submission(
                        operation,
                        Recipe::FinishDelivery(self.finish_recipe(d, operation)?),
                        None,
                        draft,
                    )?;
                    return Ok(changed(Change::Discard { slot, in_flight }));
                }
                Emission::Held => {}
            }
        }
        let consume_candidate = consume_target.or_else(|| {
            if claim_target.is_none() {
                next.filter(|(_, d)| {
                    matches!(d.phase, Phase::Queued)
                        && (d.qos == Qos::AtMostOnce || consumes.all)
                        && d.payload.is_some()
                })
            } else {
                None
            }
        });
        if let Some((slot, d)) = consume_candidate {
            // The frame of a consumed delivery must find a place in the
            // output queue: the store no longer owes the message. No more
            // are consumed (in flight or being written) than the connection
            // window allows (record 0063); the end of a write brings this
            // work back.
            if !consumes.room {
                return Ok(super::Change::Nothing);
            }
            let operation = self.operation(draft)?;
            let recipe = Recipe::ConsumeDelivery(ConsumeDelivery {
                operation,
                delivery: d.id,
                target: d.target,
                target_revision: d.revision,
            });
            let in_flight = self.plan_submission(operation, recipe, None, draft)?;
            return Ok(changed(Change::Consume {
                slot,
                in_flight,
                connection: ConnectionKey {
                    session,
                    generation,
                },
            }));
        }
        let claim_candidate = claim_target.or_else(|| {
            if room {
                next.filter(|(_, d)| matches!(d.phase, Phase::Queued) && d.payload.is_some())
            } else {
                None
            }
        });
        if let Some((slot, d)) = claim_candidate {
            let Some(packet_id) = self.pubsub.free_packet_id(session, u16::MAX) else {
                draft.close(generation, CloseReason::CapacityExceeded)?;
                return Ok(super::Change::Nothing);
            };
            let operation = self.operation(draft)?;
            let claim = DeliveryClaim {
                operation,
                packet_id,
                await_pubcomp: false,
            };
            let recipe = Recipe::ClaimDelivery(ClaimDelivery {
                operation,
                delivery: d.id,
                target: d.target,
                target_revision: d.revision,
                packet_id,
            });
            let in_flight = self.plan_submission(operation, recipe, None, draft)?;
            return Ok(changed(Change::Claim {
                slot,
                claim,
                in_flight,
                connection,
            }));
        }
        if room
            && !loading
            && (allow_prefetch
                || next.is_none_or(|(_, d)| {
                    !matches!(
                        d.phase,
                        Phase::ClaimPending(_)
                            | Phase::ConsumePending(_, _)
                            | Phase::InlineClaimPending(_)
                            | Phase::StorePending(_)
                    )
                }))
        {
            return self.plan_page_read(session, connection, draft);
        }
        Ok(super::Change::Nothing)
    }

    pub(super) fn plan_work_page(
        &self,
        effect: EffectId,
        session: SessionId,
        items: &[WorkItem],
        next: Option<WorkCursor>,
        left_out: u64,
        frontier: Option<Revision>,
    ) -> Result<super::Change, Stop> {
        let Some(connection) = self.pubsub.connections.reading(effect, session) else {
            return Ok(super::Change::Nothing);
        };
        let settings = self.pubsub.connections.as_slice()[connection];
        let read = self
            .pubsub
            .connections
            .loading_of(settings.generation)
            .ok_or(IMPOSSIBLE)?;
        if self.connection_of(session) != Some(settings.generation) {
            return Ok(changed(Change::Page {
                connection,
                discard: true,
                next: None,
                end: None,
            }));
        }
        // The place of the message that the read was to end at, met.
        let met = next.filter(|next| read.until == Some(next.delivery));
        // Nothing committed after the start of a replay under way is shown.
        if items.len() > read.rows as usize
            || frontier
                .is_some_and(|frontier| items.last().is_some_and(|last| last.order_rev > frontier))
            || items.windows(2).any(|w| w[0].cursor() >= w[1].cursor())
            || read
                .after
                .is_some_and(|after| items.first().is_some_and(|first| first.cursor() <= after))
            || match met {
                Some(end) => (items.last().map(WorkItem::cursor))
                    .max(read.after)
                    .is_some_and(|before| before >= end),
                None => {
                    next.is_some_and(|next| items.last().is_none_or(|last| last.cursor() != next))
                }
            }
        {
            return Err(IMPOSSIBLE);
        }
        let target = self
            .session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .ok_or(IMPOSSIBLE)?;
        let mut bytes = 0;
        for (position, item) in items.iter().enumerate() {
            bytes += carried_bytes(&item.topic, &item.payload, item.properties.as_deref());
            if read.ended.contains(&item.delivery) {
                continue;
            }
            if item.target != session
                || item.target_revision != target.revision
                || (item.cause == DeliveryCause::RetainedReplay && !item.retain)
                || item.claim.is_some_and(|claim| !claim.valid_for(item.qos))
                || item
                    .properties
                    .as_ref()
                    .is_some_and(|p| p.is_empty() || p.check_copy().is_err())
            {
                return Err(IMPOSSIBLE);
            }
            if let Some(claim) = item.claim {
                let op_conflict = self
                    .pubsub
                    .deliveries
                    .slots_by_claim_op(claim.operation)
                    .is_some_and(|slots| {
                        slots.iter().any(|idx| {
                            let d = self.pubsub.deliveries.row(idx);
                            d.id != item.delivery
                                && (d.target == item.target
                                    || d.id.publication != item.delivery.publication)
                        })
                    });
                let pi_conflict = self
                    .pubsub
                    .deliveries
                    .session(item.target)
                    .is_some_and(|sd| {
                        sd.all.iter().any(|idx| {
                            let d = self.pubsub.deliveries.row(idx);
                            d.id != item.delivery
                                && d.claim
                                    .is_some_and(|other| other.packet_id == claim.packet_id)
                        })
                    });
                if claim.operation.incarnation() != self.incarnation
                    || claim.operation.epoch() > self.epoch
                    || op_conflict
                    || pi_conflict
                    || items[..position].iter().any(|other| {
                        other.claim.is_some_and(|other| {
                            other.operation == claim.operation || other.packet_id == claim.packet_id
                        })
                    })
                {
                    return Err(IMPOSSIBLE);
                }
            }
            let known = self
                .pubsub
                .delivery(item.delivery)
                .map(|i| self.pubsub.deliveries.row(i));
            if let Some(known) = known {
                if known.target != item.target
                    || known.revision != item.target_revision
                    || known.qos != item.qos
                    || known.expiry() != item.expiry
                    || (known.topic.is_some()
                        && (known.retain != item.retain
                            || known.cause != item.cause
                            || known.properties != item.properties))
                    || known
                        .topic
                        .as_ref()
                        .is_some_and(|topic| *topic != item.topic)
                    || known
                        .payload
                        .as_ref()
                        .is_some_and(|payload| *payload != item.payload)
                {
                    return Err(IMPOSSIBLE);
                }
                if let Some(claim) = item.claim
                    && known.claim.is_none_or(|held| {
                        held.operation != claim.operation || held.packet_id != claim.packet_id
                    })
                {
                    return Err(IMPOSSIBLE);
                }
            }
        }
        debug_assert!(bytes <= read.bytes, "a page over the room of its read");
        let kept = |id| {
            let known = self.pubsub.delivery(id);
            known.is_some_and(|slot| self.pubsub.deliveries.row(slot).is_behind())
        };
        // One without a message is read again from its start if it ended for
        // want of bytes, and then with room for the first one, or if it met its
        // end, which has left memory since.
        let again =
            items.is_empty() && (left_out > 0 || met.is_some_and(|met| !kept(met.delivery)));
        // The first message kept behind the gap ends it: the one that the read
        // was to end at, or one that it shows, kept since it was asked for. A
        // read that has met neither says nothing of what lacks.
        let end = if again {
            None
        } else {
            (items.iter().map(WorkItem::cursor).chain(met)).find(|place| kept(place.delivery))
        };
        Ok(changed(Change::Page {
            connection,
            discard: again,
            // With no end, it goes on after the last message shown, never after
            // `met`: that one has left memory, and may be still to be sent.
            next: if again {
                read.after
            } else {
                next.filter(|_| end.is_none())
                    .and(items.last().map(WorkItem::cursor))
            },
            end,
        }))
    }

    fn expired_unclaimed_item(&self, item: &WorkItem) -> bool {
        item.claim.is_none()
            && item.expiry.is_some_and(|expiry| {
                self.message_now
                    .is_some_and(|now| expiry.state(now) == ExpiryState::Expired)
            })
    }

    fn consumes(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
    ) -> deliveries::Consumes {
        let room = self.pubsub.qos0_consume_room(session, generation);
        self.lines.consumes(generation, room)
    }

    fn has_earlier_unsent(&self, delivery: &Delivery, generation: ConnectionGeneration) -> bool {
        let Some(sd) = self.pubsub.deliveries.session(delivery.target) else {
            return false;
        };
        if sd.all.is_empty() {
            return false;
        }
        let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
        let busy = usize::from(sd.busy);
        let self_uncounted = !Deliveries::is_busy_delivery(delivery)
            && Deliveries::sent_gen(delivery) != Some((delivery.target, generation));
        if self_uncounted && sent + busy + 1 == sd.all.len() {
            return false;
        }
        let inline_len = sd.inline_pending.len();
        if sent + busy + inline_len == sd.all.len() {
            sd.inline_pending.iter().any(|idx| {
                let earlier = self.pubsub.deliveries.row(idx);
                earlier.cursor() < delivery.cursor()
                    && earlier.waiting_to_send(generation, self.message_now)
            })
        } else {
            sd.waiting_candidates(generation).iter().any(|idx| {
                let earlier = self.pubsub.deliveries.row(idx);
                earlier.cursor() < delivery.cursor()
                    && earlier.waiting_to_send(generation, self.message_now)
            })
        }
    }

    fn plan_consumed(
        &self,
        d: &Delivery,
        operation: OperationId,
        connection: ConnectionKey,
        may_hold: bool,
        draft: &mut Draft,
    ) -> Result<ConsumedPlan, Stop> {
        let (Some(topic), Some(payload)) = (&d.topic, &d.payload) else {
            return Err(IMPOSSIBLE);
        };
        if d.qos != Qos::AtMostOnce {
            // Its session ends with its connection, and what is held behind it
            // does not wait for one that has expired.
            let goes = d.expiry_allows_send(self.message_now)
                && self.connection_of(d.target) == Some(connection.generation);
            if goes && may_hold && self.has_earlier_unsent(d, connection.generation) {
                return Ok((None, Some(connection)));
            }
            if goes {
                self.plan_leave_copy(d, (topic, payload), operation, connection, draft)?;
            }
            return Ok((None, None));
        }
        let reason = if !d.expiry_allows_send(self.message_now) {
            Some(Qos0DropReason::MessageExpired)
        } else if self.connection_of(d.target) != Some(connection.generation) {
            Some(Qos0DropReason::ConnectionClosed)
        } else if !self.qos0_fits(
            connection,
            topic,
            payload,
            d.expiry(),
            d.properties
                .as_deref()
                .map_or(0, PublishProperties::wire_len),
        ) {
            Some(Qos0DropReason::PacketTooLarge)
        } else {
            None
        };
        if let Some(reason) = reason {
            draft.emit(|| Effect::Qos0Dropped {
                origin: Qos0Origin::Consumed {
                    delivery: d.id,
                    operation,
                },
                target: Some(d.target),
                receivers: 1,
                reason,
            })?;
            return Ok((None, None));
        }
        if may_hold && self.has_earlier_unsent(d, connection.generation) {
            return Ok((None, Some(connection)));
        }
        let effect = draft.emit(|| Effect::EmitQos0 {
            connection,
            frame: Qos0Frame::Stored {
                delivery: d.id,
                operation,
            },
            cause: d.cause,
            retain: d.retain,
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: d.expiry.clone(),
            properties: d.properties.clone(),
        })?;
        Ok((Some((effect, connection)), None))
    }

    /// Every gate that holds a delivery stands ahead of the size test, so a
    /// delivery is found too large exactly where its PUBLISH would have been
    /// emitted, in delivery order and on the connection of that moment.
    ///
    /// `listed`: whether `delivery` is a row of the table already.
    pub(super) fn plan_delivery_emit(
        &self,
        delivery: &Delivery,
        listed: bool,
        draft: &mut Draft,
    ) -> Result<Emission, Stop> {
        if !delivery.expiry_allows_send(self.message_now) {
            return Ok(Emission::Held);
        }
        let Some(generation) = self.connection_of(delivery.target) else {
            return Ok(Emission::Held);
        };
        let Some(settings) = self
            .pubsub
            .connection(generation)
            .map(|i| self.pubsub.connections.as_slice()[i])
        else {
            return Ok(Emission::Held);
        };
        let Some(claim) = delivery.claim else {
            return Ok(Emission::Held);
        };
        let connection = ConnectionKey {
            session: delivery.target,
            generation,
        };
        if claim.await_pubcomp {
            let effect = draft.emit(|| Effect::EmitFrame {
                connection,
                frame: OutboundFrame::Pubrel {
                    packet_id: claim.packet_id,
                },
                publish_order: None,
                pubrel: Some((delivery.id, claim.operation)),
            })?;
            return Ok(Emission::Frame(Sent {
                effect,
                connection,
                report: false,
            }));
        }
        if delivery.window != Some(generation) && !self.pubsub.takes_message(&settings) {
            return Ok(Emission::Held);
        }
        let held = self.pubsub.deliveries.session(delivery.target);
        if let Some(sd) = held
            && !sd.all.is_empty()
        {
            let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
            let busy = usize::from(sd.busy);
            let self_uncounted = listed
                && !Deliveries::is_busy_delivery(delivery)
                && Deliveries::sent_gen(delivery) != Some((delivery.target, generation));
            let only_self_waiting = self_uncounted && sent + busy + 1 == sd.all.len();
            if !only_self_waiting {
                let inline_len = sd.inline_pending.len();
                if sent + busy + inline_len == sd.all.len() {
                    if sd.inline_pending.iter().any(|idx| {
                        let earlier = self.pubsub.deliveries.row(idx);
                        earlier.cursor() < delivery.cursor()
                            && earlier.waiting_to_send(generation, self.message_now)
                    }) {
                        return Ok(Emission::Held);
                    }
                } else if sd.waiting_candidates(generation).iter().any(|idx| {
                    let earlier = self.pubsub.deliveries.row(idx);
                    earlier.cursor() < delivery.cursor()
                        && earlier.waiting_to_send(generation, self.message_now)
                }) {
                    // This also protects a claim result delivered after takeover:
                    // restored earlier exchanges are replayed before newer ones.
                    return Ok(Emission::Held);
                }
            }
        }
        let (Some(topic), Some(payload)) = (&delivery.topic, &delivery.payload) else {
            return Ok(Emission::Held);
        };
        let size = publish_packet_size(
            topic.len(),
            payload.len(),
            true,
            delivery.expiry.is_some(),
            delivery
                .properties
                .as_deref()
                .map_or(0, crate::contract::properties::PublishProperties::wire_len),
        )
        .ok_or(IMPOSSIBLE)?;
        if size > settings.maximum_packet_size as usize {
            return Ok(Emission::TooLarge);
        }
        // Without the report, the content goes with the acknowledgement. The
        // clients that never send one keep half of the room at most so, which
        // `State::has_room` allows for.
        let bytes = delivery.loaded_bytes();
        let taken = self.pubsub.taken_bytes() + if listed { 0 } else { bytes };
        let untold = held.map_or(0, SessionDeliveries::untold_bytes);
        let report = delivery.expiry.is_some()
            || taken > self.pubsub.outgoing_limit / 2
            || untold.saturating_add(bytes) > REPORT_BYTES;
        let effect = draft.emit(|| Effect::EmitPublish {
            connection,
            delivery: delivery.id,
            cause: delivery.cause,
            qos: delivery.qos,
            packet_id: claim.packet_id,
            claim: claim.operation,
            topic: topic.clone(),
            payload: payload.clone(),
            dup: delivery.may_have_started,
            retain: delivery.retain,
            expiry: delivery.expiry.clone(),
            properties: delivery.properties.clone(),
            report,
        })?;
        Ok(Emission::Frame(Sent {
            effect,
            connection,
            report,
        }))
    }

    pub(super) fn plan_pubsub_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if !self.pubsub.retained.is_empty()
            && let Some(change) = self.plan_retained_qos0_result(effect, operation, reply, draft)?
        {
            return Ok(Some(change));
        }
        let control = self.pubsub.changes.by_operation(operation);
        let delivery = self
            .pubsub
            .deliveries
            .slot_by_op(operation)
            .map(|slot| (slot, self.pubsub.deliveries.row(slot)));
        let page = self.replays.page(operation);
        let in_flight = if let Some(c) = control {
            &c.in_flight
        } else if let Some(page) = page {
            &page.in_flight
        } else if let Some((_, d)) = delivery {
            let in_flight = d.in_flight().ok_or(IMPOSSIBLE)?;
            // A fenced command kept for its reissue is finished: a late
            // answer of it is judged as such.
            if in_flight.phase == CommandPhase::RejectedCertain {
                return Ok(None);
            }
            in_flight
        } else {
            return Ok(None);
        };
        if !in_flight.answers.names(effect) {
            return Ok(Some(super::Change::Nothing));
        }
        let outcome = match reply {
            StoreReply::Outcome(o) => *o,
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
        };
        let verdict = in_flight
            .phase
            .on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
        let finished =
            |phase, facts| Finished::new(operation, in_flight.answers.clone(), phase, facts);
        match (verdict, outcome) {
            (Verdict::Transition(CommandPhase::Committed), StoreOutcome::Committed(facts)) => {
                draft.receipt_consumed = Some(operation);
                let done = finished(CommandPhase::Consumed, Some(facts));
                if let Some(c) = control {
                    // The answer to a command asked for again may come behind
                    // those of later ones: it is compared with the number that
                    // the change names, and the highest one is kept.
                    let held = self.route_revision.ok_or(IMPOSSIBLE)?;
                    let ahead = self.pubsub.changes.len() as u64;
                    let (revision, replays) = match facts {
                        CommitFacts::SubscriptionsChanged {
                            session,
                            route_revision,
                            replays,
                        } if session == c.session
                            && route_revision > c.sent
                            && route_revision.get().saturating_sub(held.get()) <= ahead
                            && replays.is_none_or(|replays| {
                                self.may_open(session, c.changes.as_slice(), replays)
                            }) =>
                        {
                            (held.max(route_revision), replays)
                        }
                        _ => {
                            return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                        }
                    };
                    self.control_answer(c, c.results, draft)?;
                    return Ok(Some(changed(Change::ControlEnd {
                        session: c.session,
                        revision: Some(revision),
                        replays,
                        finished: done,
                    })));
                }
                if let Some(page) = page {
                    return Ok(Some(changed(Change::ReplayPageDone {
                        outcome: page
                            .served(facts)
                            .ok_or(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }))?,
                        finished: done,
                    })));
                }
                let (slot, d) = delivery.ok_or(IMPOSSIBLE)?;
                if matches!(d.phase, Phase::PubrelPending(_)) {
                    let claim = d.claim.ok_or(IMPOSSIBLE)?;
                    if facts
                        != (CommitFacts::DeliveryPubrelReady {
                            delivery: d.id,
                            target: d.target,
                            packet_id: claim.packet_id,
                            claim: claim.operation,
                        })
                    {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    let change = if d.retired {
                        Change::Finished {
                            slot,
                            finished: done,
                        }
                    } else {
                        Change::PubrelReady {
                            slot,
                            finished: done,
                        }
                    };
                    return Ok(Some(changed(change)));
                }
                if matches!(d.phase, Phase::ExpirePending(_)) {
                    let claim = d.claim.ok_or(IMPOSSIBLE)?;
                    let expected = CommitFacts::DeliveryExpired {
                        delivery: d.id,
                        target: d.target,
                        packet_id: claim.packet_id,
                        claim: claim.operation,
                    };
                    if facts != expected {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    return Ok(Some(changed(Change::Finished {
                        slot,
                        finished: done,
                    })));
                }
                if d.retired {
                    let expected = match d.phase {
                        Phase::ConsumePending(_, _) => CommitFacts::DeliveryConsumed {
                            delivery: d.id,
                            target: d.target,
                        },
                        Phase::ClaimPending(_) => {
                            let claim = d.claim.ok_or(IMPOSSIBLE)?;
                            CommitFacts::DeliveryClaimed {
                                delivery: d.id,
                                target: d.target,
                                packet_id: claim.packet_id,
                                claim: claim.operation,
                            }
                        }
                        Phase::FinishPending(_) | Phase::DiscardPending(_) => {
                            let claim = d.claim.ok_or(IMPOSSIBLE)?;
                            CommitFacts::DeliveryFinished {
                                delivery: d.id,
                                target: d.target,
                                packet_id: claim.packet_id,
                                claim: claim.operation,
                            }
                        }
                        _ => return Err(IMPOSSIBLE),
                    };
                    if facts != expected {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    if matches!(d.phase, Phase::DiscardPending(_)) {
                        draft.emit(|| Effect::DeliveryDiscarded {
                            delivery: d.id,
                            target: d.target,
                            operation,
                            reason: DeliveryDiscardReason::PacketTooLarge,
                        })?;
                    }
                    if matches!(d.phase, Phase::ConsumePending(_, _)) && d.qos == Qos::AtMostOnce {
                        draft.emit(|| Effect::Qos0Dropped {
                            origin: Qos0Origin::Consumed {
                                delivery: d.id,
                                operation,
                            },
                            target: Some(d.target),
                            receivers: 1,
                            reason: Qos0DropReason::ConnectionClosed,
                        })?;
                    }
                    return Ok(Some(changed(Change::Finished {
                        slot,
                        finished: done,
                    })));
                }
                if let Phase::ConsumePending(_, connection) = d.phase {
                    if facts
                        != (CommitFacts::DeliveryConsumed {
                            delivery: d.id,
                            target: d.target,
                        })
                    {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    let (emission, held_for) =
                        self.plan_consumed(d, operation, connection, true, draft)?;
                    return Ok(Some(changed(Change::Consumed {
                        slot,
                        finished: done,
                        emission,
                        held_for,
                    })));
                }
                let claim = d.claim.ok_or(IMPOSSIBLE)?;
                if matches!(d.phase, Phase::ClaimPending(_)) {
                    if facts
                        != (CommitFacts::DeliveryClaimed {
                            delivery: d.id,
                            target: d.target,
                            packet_id: claim.packet_id,
                            claim: claim.operation,
                        })
                    {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    // A delivery found too large is not decided here: it
                    // keeps its claim and its window, and the work turn
                    // that follows this commit submits its discard.
                    let emission = match self.plan_delivery_emit(d, true, draft)? {
                        Emission::Frame(sent) => Some(sent),
                        Emission::Held | Emission::TooLarge => None,
                    };
                    Ok(Some(changed(Change::Claimed {
                        slot,
                        finished: done,
                        emission,
                    })))
                } else {
                    if facts
                        != (CommitFacts::DeliveryFinished {
                            delivery: d.id,
                            target: d.target,
                            packet_id: claim.packet_id,
                            claim: claim.operation,
                        })
                    {
                        return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                    }
                    if matches!(d.phase, Phase::DiscardPending(_)) {
                        draft.emit(|| Effect::DeliveryDiscarded {
                            delivery: d.id,
                            target: d.target,
                            operation,
                            reason: DeliveryDiscardReason::PacketTooLarge,
                        })?;
                    }
                    Ok(Some(changed(Change::Finished {
                        slot,
                        finished: done,
                    })))
                }
            }
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(reason),
            ) => {
                draft.receipt_consumed = Some(operation);
                let done = finished(CommandPhase::RejectedCertain, None);
                if let Some(c) = control {
                    let mut results = c.results;
                    let subscribe = matches!(c.packet, InboundPacket::Subscribe { .. });
                    let code = if subscribe && matches!(reason, RejectReason::CapacityExceeded(_)) {
                        0x97
                    } else {
                        0x83
                    };
                    for code_at in &mut results.codes[..usize::from(results.len)] {
                        if *code_at < 128 {
                            *code_at = code;
                        }
                    }
                    self.control_answer(c, results, draft)?;
                    return Ok(Some(changed(Change::ControlEnd {
                        session: c.session,
                        revision: None,
                        replays: None,
                        finished: done,
                    })));
                }
                if let Some(page) = page {
                    return Ok(Some(changed(Change::ReplayPageDone {
                        outcome: self.replay_page_refused(page, reason)?,
                        finished: done,
                    })));
                }
                let (slot, d) = delivery.ok_or(IMPOSSIBLE)?;
                if d.retired {
                    return Ok(Some(changed(Change::Finished {
                        slot,
                        finished: done,
                    })));
                }
                // The store does not have the message. It had ended, it
                // expired, or a policy reload removed it, and the answer to
                // that comes after this one, or the page that showed the
                // message came after that answer. Or memory kept it while it
                // was stored, and the store refused it. The client did nothing
                // wrong: the message leaves the memory.
                //
                // A store that refused a message which it still holds would
                // contradict the owner, and nothing here would tell. The
                // message would wait for the next connection, which reads all
                // of them again, and so would each one that is given its
                // Packet Identifier until then. The event `store_result` shows
                // each refusal.
                if reason == RejectReason::PreconditionFailed
                    && !matches!(d.phase, Phase::ExpirePending(_))
                {
                    let change = if matches!(d.phase, Phase::PubrelPending(_)) {
                        // The PUBREC is answered first, in its turn
                        // (MQTT-4.3.3-4): the end of the exchange is refused
                        // in the same way.
                        Change::PubrelReady {
                            slot,
                            finished: done,
                        }
                    } else {
                        Change::Finished {
                            slot,
                            finished: done,
                        }
                    };
                    return Ok(Some(changed(change)));
                }
                // A fenced finish or PUBREL readiness never executed, and
                // the acknowledgement the client sent is still to be made
                // durable: the command is kept and issued again one
                // resolution delay later. The delivery is not sent again
                // meanwhile (MQTT-4.4.0-1). A fenced claim or consumption
                // is kept as long, then claimed again by a work turn.
                if reason == RejectReason::Fenced
                    && matches!(
                        d.phase,
                        Phase::FinishPending(_)
                            | Phase::PubrelPending(_)
                            | Phase::ClaimPending(_)
                            | Phase::ConsumePending(_, _)
                    )
                {
                    let deadline = self.arm_deadline(draft)?;
                    return Ok(Some(changed(Change::FenceKept {
                        slot,
                        finished: done,
                        deadline,
                    })));
                }
                if matches!(d.phase, Phase::ExpirePending(_)) {
                    // The end of its session may have gone before it in the
                    // store, and be read after it. The message went with the
                    // session then: a policy reload and the removal of expired
                    // messages leave alone those that are claimed.
                    let gone = reason == RejectReason::PreconditionFailed
                        && self.session_may_have_ended(d.target);
                    let change = match reason {
                        RejectReason::Fenced => Change::RetryDeferred {
                            slot,
                            finished: done,
                        },
                        _ if gone => Change::Finished {
                            slot,
                            finished: done,
                        },
                        _ => return Err(IMPOSSIBLE),
                    };
                    return Ok(Some(changed(change)));
                }
                // A fenced command was certainly not applied, and says
                // nothing of what a client did: no connection is closed. A
                // fenced discard keeps its claim and the next work turn
                // decides again, against the connection of that moment; a
                // fenced claim or consumption is claimed again.
                if reason != RejectReason::Fenced
                    && let Some(connection) = self.connection_of(d.target)
                    && !matches!(d.phase,Phase::ConsumePending(_,key) if key.generation!=connection)
                {
                    draft.close(connection, CloseReason::CapacityExceeded)?;
                }
                Ok(Some(changed(Change::Refused {
                    slot,
                    finished: done,
                    claiming: matches!(
                        d.phase,
                        Phase::ClaimPending(_) | Phase::ConsumePending(_, _)
                    ),
                })))
            }
            (Verdict::Transition(CommandPhase::Indeterminate), _) => {
                Ok(Some(changed(Change::Await {
                    operation,
                    phase: CommandPhase::Indeterminate,
                    resolution: None,
                    armed: if in_flight.deadline().is_none() {
                        Some(self.arm_deadline(draft)?)
                    } else {
                        None
                    },
                })))
            }
            _ => Err(IMPOSSIBLE),
        }
    }

    fn control_answer(
        &self,
        control: &Control,
        results: FilterResults,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        if self.connection_of(control.session) != Some(control.connection.generation) {
            return Ok(());
        }
        let frame = if matches!(control.packet, InboundPacket::Subscribe { .. }) {
            OutboundFrame::Suback {
                packet_id: control.packet_id,
                results,
            }
        } else {
            OutboundFrame::Unsuback {
                packet_id: control.packet_id,
                results,
            }
        };
        draft.frame(control.connection, frame)
    }

    pub(super) fn plan_pubsub_deadline(
        &self,
        token: DeadlineToken,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if let Some(kept) = self.pubsub.retained.kept_until(token) {
            return self
                .plan_fenced_retained_reissue(kept, token, draft)
                .map(Some);
        }
        let waiting = self
            .pubsub
            .retained
            .late_at(token)
            .map(|flight| &flight.in_flight)
            .or_else(|| {
                (self.pubsub.changes.by_deadline(token))
                    .map(|c| &c.in_flight)
                    .or_else(|| {
                        self.pubsub
                            .deliveries
                            .slot_by_deadline(token)
                            .and_then(|idx| self.pubsub.deliveries.row(idx).in_flight())
                    })
                    .or_else(|| Some(&self.replays.waiting_for(token)?.in_flight))
            });
        let Some(in_flight) = waiting else {
            return Ok(None);
        };
        if in_flight.phase == CommandPhase::RejectedCertain {
            let slot = self.pubsub.deliveries.slot_by_deadline(token);
            return self
                .plan_fenced_delivery_reissue(slot.ok_or(IMPOSSIBLE)?, draft)
                .map(Some);
        }
        let Verdict::Transition(phase) = in_flight.phase.on(CommandEvent::ResultTimeout) else {
            return Err(IMPOSSIBLE);
        };
        // The answer of the resolution is admitted first (`ReplyRoom`).
        if !self.reply_admitted(draft) {
            return Err(super::sessions::no_reply_room());
        }
        let effect = draft.emit(|| Effect::ResolveAndFence {
            operation: in_flight.operation,
        })?;
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: self.resolution_delay,
        })?;
        Ok(Some(changed(Change::Await {
            operation: in_flight.operation,
            phase,
            resolution: Some((deadline, effect)),
            armed: None,
        })))
    }

    /// Issues the fenced retained QoS 0 command kept until `token` again,
    /// under a fresh operation, for those of its receivers that
    /// `reissue_targets` keeps: the connected ones had it at once. It goes
    /// before the later ones of its topic (`RetainedList::goes_next`), so it
    /// overwrites no newer value.
    /// One is stored already, or its source's session gone, it is dropped.
    ///
    /// It passes the gate of a PUBLISH (`routes_at_rest`), and waits for the
    /// answer to the end of its session: the store would apply that end first
    /// and refuse it. Nothing it waits for waits for it: a session command
    /// waits for the store's first answers (`command_waits`), and a fenced
    /// command has had its own.
    fn plan_fenced_retained_reissue(
        &self,
        kept: &RetainedFlight,
        token: DeadlineToken,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let source = kept.origin.source;
        let session = (!kept.retired && !kept.outdated)
            .then(|| self.session_by_id.get(&source.session).copied())
            .flatten();
        let Some(session) = session else {
            kept.dropped(kept.owed(), Qos0DropReason::WriteFailed, draft)?;
            return Ok(changed(Change::RetainedDropped { token }));
        };
        // First: behind an older one that waits for the same, it goes next.
        self.routes_at_rest(draft)?;
        if (self.lifecycle.iter()).any(|flight| flight.ends == Some(source.session)) {
            return Err(blocked());
        }
        if !self.pubsub.retained.goes_next(kept) {
            let deadline = self.arm_deadline(draft)?;
            return Ok(changed(Change::RetainedKept { token, deadline }));
        }
        // The identifiers too are those of the subscriptions now.
        let mut ids = alloc::vec::Vec::new();
        let mut stored = self.reissue_targets(kept, &mut ids);
        let mut recorded = kept.loss_recorded;
        let lanes = self.noted_subscribers(kept, &mut stored, &mut ids, &mut recorded, draft)?;
        let ids = ReceiverIds::new(ids).map_err(|_| IMPOSSIBLE)?;
        let mut flight = self.retained_qos0_flight(
            session,
            (source.generation, kept.origin.ingress_order),
            &kept.packet,
            (stored.into(), ids.as_ref()),
            draft,
        )?;
        let origin = LiveOrigin::Volatile {
            publication: kept.origin,
        };
        // Behind what came since, which the queues keep by the operation.
        let copies = CopyProperties {
            identifiers: ids,
            ..CopyProperties::default()
        };
        let lanes = (lanes, Some(copies));
        let live =
            self.plan_retained_live(session, &kept.packet, origin, flight.place, lanes, draft)?;
        flight.place = kept.place;
        flight.loss_recorded = recorded;
        Ok(changed(Change::RetainedReissued {
            token,
            flight: alloc::boxed::Box::new(flight),
            live,
        }))
    }

    /// The receivers a reissue of `kept` stores a copy for, among those it had
    /// one for. Each still exists, still subscribes to its topic, since an
    /// UNSUBSCRIBE already answered lets no message be added (MQTT-3.10.4-2),
    /// and may read it under the policy in force: the purge of a reload that
    /// ended since the first issue finds no copy stored later. `ids` gets their
    /// identifiers.
    fn reissue_targets(
        &self,
        kept: &RetainedFlight,
        ids: &mut alloc::vec::Vec<(SessionId, SubscriptionId)>,
    ) -> alloc::vec::Vec<super::routing::Selected> {
        let InboundPacket::Publish { topic, .. } = &kept.packet else {
            return Default::default();
        };
        kept.targets
            .iter()
            .filter(|target| {
                self.survives(target.session, target.revision)
                    && self.may_read(target.session, topic.as_slice())
            })
            .filter_map(|target| {
                let rap = self.subscribed(target.session, topic.as_slice(), ids)?;
                Some(super::routing::Selected { rap, ..*target })
            })
            .collect()
    }

    /// The clients that get the second issue of `kept` because they asked for its
    /// value meanwhile, if they still subscribe to its topic and may read it: by
    /// the lane of those that are connected, or a copy in `stored` for one that is
    /// away or owed another copy, which its lane would come after. A value has
    /// RETAIN set, as in any answer to a SUBSCRIBE (MQTT 5.0, 3.8.3.1; MQTT
    /// 3.1.1, [MQTT-3.3.1-8]). A clear answers none: it has the bit of a
    /// message for an established subscription (MQTT 5.0, [MQTT-3.3.1-12] and
    /// [MQTT-3.3.1-13]; MQTT 3.1.1, [MQTT-3.3.1-9]). `recorded` says whether
    /// the message has its record of a loss. `ids` gets their identifiers. `stored`
    /// stays in the order of the sessions, that of every command
    /// (`receivers::packed` takes no other).
    fn noted_subscribers(
        &self,
        kept: &RetainedFlight,
        stored: &mut alloc::vec::Vec<super::routing::Selected>,
        ids: &mut alloc::vec::Vec<(SessionId, SubscriptionId)>,
        recorded: &mut bool,
        draft: &mut Draft,
    ) -> Result<alloc::vec::Vec<super::LiveQos0Target>, Stop> {
        let InboundPacket::Publish { topic, payload, .. } = &kept.packet else {
            return Err(IMPOSSIBLE);
        };
        let most = self.limits.ok_or(IMPOSSIBLE)?.max_targets as usize;
        let last = self.pubsub.retained.last_to_go_again(topic);
        let mut lanes = alloc::vec::Vec::new();
        let mut left_out = 0;
        for &Note { session, had, .. } in &kept.noted {
            if had.is_some_and(|later| last >= Some(later))
                || stored.iter().any(|copy| copy.session == session)
                || !self.may_read(session, topic.as_slice())
            {
                continue;
            }
            let Some(as_published) = self.subscribed(session, topic.as_slice(), ids) else {
                continue;
            };
            let retain = as_published || !payload.is_empty();
            if stored.len() + lanes.len() >= most {
                left_out += 1;
                continue;
            }
            let connected = self.settled_connection(session);
            if let Some(generation) = connected.filter(|_| !self.pubsub.retained.owes(session)) {
                lanes.push(super::LiveQos0Target {
                    target: session,
                    connection: Some(ConnectionKey {
                        session,
                        generation,
                    }),
                    retain,
                    group: None,
                });
            } else if let Some(&index) = self.session_by_id.get(&session) {
                stored.push(super::routing::Selected {
                    session,
                    revision: self.sessions.as_slice()[index].revision,
                    row: index,
                    qos: Qos::AtMostOnce,
                    rap: retain,
                    group: None,
                });
            }
        }
        if left_out > 0 {
            kept.dropped(left_out, Qos0DropReason::CapacityExceeded, draft)?;
            *recorded = true;
        }
        stored.sort_unstable_by_key(|copy| copy.session);
        Ok(lanes)
    }

    /// The retained command `operation` has its last answer. Committed, it
    /// ends the older ones of its topic, and the lanes that wait for a copy of
    /// theirs wait for it no more.
    pub(super) fn retained_decided(
        &mut self,
        operation: OperationId,
        committed: bool,
    ) -> Option<alloc::boxed::Box<RetainedFlight>> {
        let mut spared = alloc::vec::Vec::new();
        self.pubsub.retained.later_answered(operation, committed);
        let flight = (self.pubsub.retained).decided(operation, committed, &mut spared);
        self.stored_qos0_answered(spared.iter().map(|t| (t.session, t.revision)), false);
        flight
    }

    /// The PUBLISH of `input`, at QoS 0, is for the subscribers of its topic
    /// that are connected: the second issue of an older one would come after it
    /// (`RetainedFlight::noted`). That a client loses it on its way changes
    /// nothing. Retained, it has the place `place` in the list.
    fn passes_older(&mut self, input: &Input, place: Option<OperationId>) {
        if self.pubsub.retained.has_notes()
            && let Input::Packet {
                connection,
                packet: InboundPacket::Publish { topic, .. },
                ..
            } = input
            && let Some(source) = self.session_for_connection(*connection)
        {
            let mut retained = core::mem::take(&mut self.pubsub.retained);
            retained.passed_by(source, topic, place, |session| {
                self.settled_connection(session).is_some()
            });
            self.pubsub.retained = retained;
        }
    }

    /// The SUBSCRIBE `control` is stored, its routes not applied yet: it is
    /// owed the retained messages of its filters, as the store finds them. A
    /// retained command submitted before it and not decided may turn out to be
    /// fenced: it was not among them (`RetainedFlight::noted`).
    fn note_subscriber(&mut self, control: &Control) {
        if self.pubsub.retained.is_empty() {
            return;
        }
        let session = control.session;
        let changes = control.changes.as_slice();
        let replayed = self.replayed(session, changes);
        let most = self.limits.map_or(0, |limits| limits.max_targets as usize);
        self.pubsub.retained.note(session, most, |source, topic| {
            changes.iter().zip(&replayed).any(|(change, replayed)| {
                replayed.is_some()
                    && !(change.options.no_local() && source == session)
                    && crate::contract::topic::matches(change.topic.as_slice(), topic)
            })
        });
    }

    /// Issues a kept fenced finish or PUBREL readiness again, under a fresh
    /// operation, from the delivery's own claim: the command it was. A kept
    /// claim or consumption waits again for a work turn; the row of a
    /// session that ended meanwhile goes, nothing being owed to it.
    fn plan_fenced_delivery_reissue(
        &self,
        slot: usize,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let d = self.pubsub.deliveries.row(slot);
        if d.retired {
            let fenced = d.in_flight().ok_or(IMPOSSIBLE)?;
            return Ok(changed(Change::Finished {
                slot,
                finished: Finished::new(
                    fenced.operation,
                    fenced.answers.clone(),
                    CommandPhase::RejectedCertain,
                    None,
                ),
            }));
        }
        if matches!(
            d.phase,
            Phase::ClaimPending(_) | Phase::ConsumePending(_, _)
        ) {
            return Ok(changed(Change::Requeued { slot }));
        }
        let operation = self.operation(draft)?;
        let guarded = self.finish_recipe(d, operation)?;
        let recipe = match d.phase {
            Phase::FinishPending(_) => Recipe::FinishDelivery(guarded),
            Phase::PubrelPending(_) => Recipe::PreparePubrel(guarded),
            _ => return Err(IMPOSSIBLE),
        };
        let in_flight = self.plan_submission(operation, recipe, None, draft)?;
        Ok(changed(Change::Reissued { slot, in_flight }))
    }

    fn finish_recipe(
        &self,
        delivery: &Delivery,
        operation: OperationId,
    ) -> Result<FinishDelivery, Stop> {
        let claim = delivery.claim.ok_or(IMPOSSIBLE)?;
        Ok(FinishDelivery {
            operation,
            delivery: delivery.id,
            target: delivery.target,
            target_revision: delivery.revision,
            packet_id: claim.packet_id,
            claim: claim.operation,
        })
    }

    fn submit_expiry(&self, delivery: &Delivery, draft: &mut Draft) -> Result<InFlight, Stop> {
        let expiry = delivery.expiry().ok_or(IMPOSSIBLE)?;
        let observed = self.message_now.ok_or(IMPOSSIBLE)?;
        if expiry.state(observed) != ExpiryState::Expired || !delivery.certain_never_started {
            return Err(IMPOSSIBLE);
        }
        let operation = self.operation(draft)?;
        self.plan_submission(
            operation,
            Recipe::ExpireDelivery(ExpireDelivery {
                finish: self.finish_recipe(delivery, operation)?,
                expiry,
                observed,
            }),
            None,
            draft,
        )
    }

    pub(super) fn plan_messages_expired(
        &self,
        deliveries: &[crate::contract::message_expiry::ExpiredDelivery],
    ) -> Result<super::Change, Stop> {
        if deliveries.len() > 4_096 {
            return Err(IMPOSSIBLE);
        }
        let mut seen = BTreeSet::new();
        for expired in deliveries {
            if !seen.insert((expired.delivery, expired.target)) {
                return Err(IMPOSSIBLE);
            }
        }
        Ok(changed(Change::MessagesExpired))
    }

    /// Checks a recovered delivery against the deliveries held and the
    /// earlier ones of its page (`page`), and its target against the
    /// sessions held and read: each is a lookup in an index.
    pub(super) fn valid_outbound_fact(
        &self,
        delivery: DeliveryId,
        target: SessionId,
        revision: Revision,
        qos: Qos,
        claim: Option<DeliveryClaim>,
        page: &super::recovery_index::PageIndex<'_>,
    ) -> bool {
        let session_ok = self
            .session_by_id
            .get(&target)
            .is_some_and(|&index| self.sessions.as_slice()[index].revision == revision)
            || page.session_revisions.contains(&(target, revision));
        let deliveries = &self.pubsub.deliveries;
        let last = page.last_delivery.or(self.recovered.last_delivery);
        // A delivery that does not come after the last one, which may be the
        // same again; a claim of the target under the same Packet Identifier;
        // or a claim of the same operation for the same target or for another
        // publication.
        let conflict = last.is_some_and(|last| delivery <= last)
            || claim.is_some_and(|claim| {
                deliveries
                    .slot_by_target_pi(target, claim.packet_id)
                    .is_some()
                    || page.claimed_packets.contains(&(target, claim.packet_id))
                    || self
                        .recovered
                        .claims
                        .meets(claim.operation, delivery.publication, target)
                    || page
                        .claims
                        .meets(claim.operation, delivery.publication, target)
            });
        claim.is_none_or(|claim| claim.valid_for(qos))
            && session_ok
            && self.recovered.deliveries + page.deliveries < deliveries.capacity()
            && claim.is_none_or(|c| {
                c.operation.incarnation() == self.incarnation && c.operation.epoch() < self.epoch
            })
            && !conflict
    }

    pub(super) fn add_outbound_fact(
        &mut self,
        place: WorkCursor,
        target: SessionId,
        revision: Revision,
        cause: DeliveryCause,
        kind: (Qos, Option<DeliveryClaim>, Option<MessageExpiry>),
    ) -> Result<(), CoreFault> {
        let (qos, claim, expiry) = kind;
        // The session's next connection reads what the store holds for it:
        // a message no connection has taken, which stays there until then as
        // one committed while the session is away does, and the bytes of a
        // claimed one, whose row holds its metadata only. One that awaits
        // its PUBCOMP needs no bytes for its PUBREL.
        if !claim.is_some_and(|claim| claim.await_pubcomp) {
            self.pubsub.discovery_owed.insert(target);
        }
        if claim.is_none() {
            return Ok(());
        }
        let mut delivery = Delivery::metadata(place, target, revision, qos, claim);
        delivery.cause = cause;
        delivery.expiry = expiry.map(alloc::boxed::Box::new);
        self.pubsub.deliveries.push(delivery)
    }

    /// Returns the first target session of a pending inline-claimed admission, if any.
    #[must_use]
    pub fn inline_claim_target(&self, operation: OperationId) -> Option<SessionId> {
        let slots = self.pubsub.deliveries.slots_by_claim_op(operation)?;
        slots.iter().find_map(|slot| {
            let d = self.pubsub.deliveries.row(slot);
            matches!(d.phase, Phase::InlineClaimPending(op) if op == operation).then_some(d.target)
        })
    }

    /// Returns all target sessions of a pending inline-claimed admission.
    #[must_use]
    pub fn inline_claim_targets(&self, operation: OperationId) -> alloc::vec::Vec<SessionId> {
        let Some(slots) = self.pubsub.deliveries.slots_by_claim_op(operation) else {
            return alloc::vec::Vec::new();
        };
        slots
            .iter()
            .filter_map(|slot| {
                let d = self.pubsub.deliveries.row(slot);
                matches!(d.phase, Phase::InlineClaimPending(op) if op == operation)
                    .then_some(d.target)
            })
            .collect()
    }

    /// The connection of `session` that a message may be sent to at once, if
    /// any: its settings are installed, whoever sends to it knows it
    /// (`Connection::attached`), and its client still reads. Without one the
    /// session is away: what the store may keep for it is stored.
    pub(super) fn settled_connection(&self, session: SessionId) -> Option<ConnectionGeneration> {
        self.connection_of(session).filter(|generation| {
            (self.pubsub.connection(*generation))
                .is_some_and(|index| !self.pubsub.connections.as_slice()[index].leaves)
        })
    }

    /// Hands the scan owed to `session` (`State::discovery_owed`) to its
    /// connection's settings, once both exist: the first turn of a resumed
    /// connection may send a cached redelivery or a recovered PUBREL and
    /// return before any read, and nothing else would wake the read of
    /// what the store holds for it. So does the content of its messages
    /// already written to an earlier connection. A session owed nothing
    /// costs no read.
    pub(super) fn hand_discovery_owed(&mut self, session: SessionId) {
        if let Some(generation) = self.settled_connection(session)
            && (self.pubsub.discovery_owed.remove(&session)
                || self.pubsub.deliveries.lacks_content(session))
        {
            self.pubsub.connections.mark_dirty(generation, true);
        }
        self.connect_qos0_hold(session, self.stored_qos0_open(session));
    }

    /// `session` lacks stored messages, or will. `rescan`: it may read them now,
    /// and they may be anywhere.
    pub(super) fn mark_session_dirty(&mut self, session: SessionId, rescan: bool) {
        if rescan {
            self.pubsub.deliveries.cut(session);
        }
        match self.settled_connection(session) {
            Some(generation) => self.pubsub.connections.mark_dirty(generation, rescan),
            None => self.owe_discovery(session),
        }
    }

    /// Rows of `session` may have become visible anywhere: its next read
    /// begins at the first one.
    pub(super) fn read_from_the_start(&mut self, session: SessionId) {
        if let Some(generation) = self.connection_of(session) {
            self.pubsub.connections.clear_known_through(generation);
        }
        self.mark_session_dirty(session, true);
    }

    /// `session`, with no settled connection, owes a scan, if it still
    /// exists: a retired session owes nothing, and a late result naming it
    /// must not recreate its mark. O(log S).
    fn owe_discovery(&mut self, session: SessionId) {
        if self.session_by_id.contains_key(&session) {
            self.pubsub.discovery_owed.insert(session);
        }
    }

    pub(super) fn mark_session_dirty_from(
        &mut self,
        session: SessionId,
        publication: PublicationId,
    ) {
        match self.settled_connection(session) {
            Some(generation) => self
                .pubsub
                .connections
                .mark_dirty_from(generation, publication),
            None => self.owe_discovery(session),
        }
    }

    /// How many stored messages, or contents of one, left the memory.
    #[must_use]
    pub fn page_room_releases(&self) -> u64 {
        self.pubsub.deliveries.released()
    }

    /// Whether a read refused for want of `bytes` (`Resource::PayloadBytes`)
    /// would find them now.
    #[must_use]
    pub fn has_page_room(&self, bytes: u64) -> bool {
        self.pubsub.free_rows() > 0 && self.pubsub.has_room(self.pubsub.taken_bytes(), bytes)
    }

    /// `delivery`, for `session`, has ended (`Connections::ended`).
    fn ended_for(&mut self, session: SessionId, delivery: DeliveryId) {
        if let Some(generation) = self.connection_of(session) {
            self.pubsub.connections.ended(generation, delivery);
        }
    }

    /// The adapter has disposed of the page of `read`. If its connection had
    /// ended, its room comes back now, not before.
    pub fn page_gone(&mut self, read: EffectId) {
        self.pubsub.connections.page_gone(read);
    }

    /// The connection of `session` and the window of it, for the messages it
    /// can send.
    fn window_of(
        sessions: &BoundedVec<super::Session>,
        session_by_id: &SegmentedMap<SessionId, usize>,
        connections: &Connections,
        session: SessionId,
    ) -> Option<(Option<ConnectionGeneration>, usize)> {
        let &index = session_by_id.get(&session)?;
        let Some(generation) = sessions.as_slice()[index].connection else {
            return Some((None, 0));
        };
        let settings = connections.as_slice()[connections.index_of(generation)?];
        Some((Some(generation), usize::from(settings.receive_maximum)))
    }

    /// A session without a connection holds no content. While the first read of
    /// the line waits for room, none holds that of a message that it cannot
    /// send: those of then gave it back (`Self::evict_unsendable_payloads`),
    /// and `session` does when it may have some: a page came, its connection
    /// ended, or an operation on one of its messages did.
    pub(super) fn give_back_unsendable(&mut self, session: SessionId) {
        if self.page_reads_wait || self.connection_of(session).is_none() {
            self.evict_session(session);
        }
    }

    /// Takes back the content of the messages of `session` that it cannot send
    /// now.
    fn evict_session(&mut self, session: SessionId) {
        self.let_go_all(session);
        if let Some((connection, window)) = Self::window_of(
            &self.sessions,
            &self.session_by_id,
            &self.pubsub.connections,
            session,
        ) {
            let (bytes, before) = self
                .pubsub
                .deliveries
                .evict_session(session, connection, window);
            if let Some(connection) = connection.filter(|_| bytes > 0) {
                self.pubsub.connections.read_again(connection, before);
            }
        }
    }

    /// The transport of `connection` says something of its frame `effect`,
    /// whatever became of it: it passed those before. The content of those that
    /// have no report of their own goes, as when it wrote it
    /// (`Change::Written`).
    pub(super) fn frames_passed(&mut self, connection: ConnectionKey, effect: EffectId) {
        let session = connection.session;
        if self.pubsub.deliveries.is_covered(session)
            && self.connection_of(session) == Some(connection.generation)
        {
            self.last_step_absorbed = false;
            self.gives_back(session, |deliveries| {
                deliveries.written_through(connection, effect);
            });
        }
    }

    /// `written` drops contents of `session`, which may be read for again. The
    /// limit that held it may have moved since with what the others hold: it is
    /// looked at each time that the session held as much as the least of them.
    fn gives_back(&mut self, session: SessionId, written: impl FnOnce(&mut Deliveries)) {
        let held = self.pubsub.deliveries.session_bytes(session) >= CLIENT_BYTES;
        written(&mut self.pubsub.deliveries);
        if held
            && let Some(connection) = self.connection_of(session)
            && self.pubsub.connections.needs_read(connection)
            && !self.read_held(session, connection)
        {
            self.push_ready_target_once(session);
        }
    }

    /// An operation on the row at `slot` ended, and the row stays:
    /// `Self::give_back_unsendable`, unless it is being sent.
    fn operation_ended(&mut self, slot: usize) {
        if let Some(d) = self.pubsub.deliveries.get(slot)
            && d.payload.is_some()
            && (d.window.is_none() || d.window != self.connection_of(d.target))
        {
            self.give_back_unsendable(d.target);
        }
    }

    /// All that has come back from the frames of live messages since the start,
    /// as those who write say it (`LiveFrame::end`). The core reads it before it
    /// decides whether a message has room.
    pub fn live_freed(&mut self, freed: Freed) {
        self.pubsub.volatile.freed(freed);
        self.lines.freed(freed.exchanges);
    }

    /// Whether `live_freed` was told as much of the messages in memory.
    #[must_use]
    pub fn lines_know(&self, freed: Freed) -> bool {
        self.lines.know(freed.exchanges)
    }

    /// Room for `places` more deliveries of `bytes`, `one` for the first of
    /// them, from what waits (`VolatileQueue::give_way`). What is still lacking
    /// is being written (`Self::take_qos0_lack`), unless deliveries are
    /// pending: these have not reached their lanes, where they may leave or
    /// give way. A steady flow always leaves some moment without any: the
    /// continuation that gives them goes before the next message.
    fn free_live(&mut self, places: usize, bytes: u64, one: u64) -> Result<(), CoreFault> {
        let limit = self.pubsub.outgoing_limit;
        let volatile = &mut self.pubsub.volatile;
        volatile.give_way(places, bytes, one, limit)?;
        if !volatile.has_pending() && !volatile.fits(places, bytes, limit) {
            self.qos0_lack = Some(volatile.lack(places, bytes, limit));
        }
        Ok(())
    }

    /// A read that takes `bytes` found no room: the content of stored messages
    /// that cannot be sent now is dropped until it has some
    /// (`Deliveries::evict_unsendable`). Those of a session without a
    /// connection are read back on its next one, as after a recovery; those
    /// that wait for an acknowledgement of others, once it has come: a
    /// session whose window is full reads nothing (`plan_work`). Returns the
    /// bytes freed: nonzero, the read may be asked for again. None while reads
    /// wait already (`Self::give_back_unsendable`).
    pub fn evict_unsendable_payloads(&mut self, bytes: u64) -> u64 {
        let need = self
            .pubsub
            .taken_bytes()
            .saturating_add(bytes)
            .saturating_sub(self.pubsub.outgoing_limit);
        if need == 0 || self.page_reads_wait {
            return 0;
        }
        let sessions = &self.sessions;
        let session_by_id = &self.session_by_id;
        let connections = &self.pubsub.connections;
        let binding = |session| Self::window_of(sessions, session_by_id, connections, session);
        let mut again = alloc::vec::Vec::new();
        let mut gone = alloc::vec::Vec::new();
        let freed = self
            .pubsub
            .deliveries
            .evict_unsendable(need, binding, &mut again, &mut gone);
        for (generation, before) in again {
            self.pubsub.connections.read_again(generation, before);
        }
        self.read_back(gone);
        freed
    }

    /// The messages that `session` keeps behind a gap leave memory.
    fn let_go_all(&mut self, session: SessionId) {
        let mut gone = alloc::vec::Vec::new();
        (self.pubsub.deliveries).let_go(session, u64::MAX, &mut gone);
        self.read_back(gone);
    }

    /// The messages of `gone` left memory: their sessions read them back, those
    /// not committed yet once they are.
    fn read_back(&mut self, gone: alloc::vec::Vec<deliveries::Gone>) {
        for deliveries::Gone {
            session,
            revision,
            publication,
            unanswered,
        } in gone
        {
            let unclaimed = unanswered.and_then(|operation| {
                match self.non_inline_targets_by_op.get_mut(&operation) {
                    Some((_, unclaimed)) => Some(unclaimed),
                    None => self.wills.unclaimed_mut(operation),
                }
            });
            match unclaimed {
                Some(unclaimed) => {
                    unclaimed.kept.retain(|keep| keep.target != session);
                    // `plan_keep` keeps none at QoS 0.
                    let at_qos0 = false;
                    unclaimed.read.push(super::FromStore {
                        session,
                        revision,
                        at_qos0,
                    });
                    self.pubsub.open_stored(publication, [session]);
                }
                None => self.mark_session_dirty_from(session, publication),
            }
        }
    }

    /// What a read that takes `bytes` lacks, with a sixteenth more so that the
    /// next one does not wait too. It comes back from what is being written
    /// (`Self::page_holders`): nothing that waits gives it
    /// (`Self::evict_unsendable_payloads`). None if it has room.
    #[must_use]
    pub fn page_lack(&self, bytes: u64) -> Option<Room> {
        let taken = self.pubsub.taken_bytes();
        let limit = self.pubsub.outgoing_limit;
        (!self.pubsub.has_room(taken, bytes)).then(|| Room {
            bytes: (taken - limit / 2).min(taken.saturating_add(bytes) - limit) + limit / 16,
            places: 0,
        })
    }

    /// Whether a read under way holds room: it comes back with its page.
    #[must_use]
    pub fn reads_hold_room(&self) -> bool {
        self.pubsub.connections.taken_by_reads().1 > 0
    }

    /// The connections that hold room of the stored messages and have
    /// something to write. O(rows).
    #[must_use]
    pub fn page_holders(&self) -> alloc::vec::Vec<Holder> {
        (self.pubsub.deliveries).holders(|session| self.connection_of(session))
    }

    /// What a message published at QoS 0 lacked since this was last asked. It
    /// is lost.
    pub fn take_qos0_lack(&mut self) -> Option<Room> {
        self.qos0_lack.take()
    }

    /// The connections that hold room of the QoS 0 messages and have some to
    /// write. `gone` says how far their outputs have got, if they still have
    /// one. O(connections).
    #[must_use]
    pub fn qos0_holders(
        &self,
        gone: impl Fn(ConnectionKey) -> Option<OutputMark>,
    ) -> alloc::vec::Vec<Holder> {
        self.pubsub.volatile.holders(gone)
    }

    /// A message published at QoS 0 enters the lanes of its receivers. Those
    /// the queue still has no room for lose it, each on its own; returns
    /// whether all do.
    pub(super) fn apply_live(&mut self, live: Option<Live>) -> Result<bool, CoreFault> {
        match live {
            None => {}
            Some(Live::Behind(waits)) => return Ok(self.wait_behind(*waits)),
            Some(Live::Queued {
                mut items,
                continuation,
                short,
            }) => {
                let count = items.len();
                if short && let Some(first) = items.first() {
                    let message = first.message();
                    let limit = self.pubsub.outgoing_limit;
                    let (payload, part) = (message.payload.len() as u64, message.part());
                    let (places, bytes) = (self.pubsub.volatile).asked(count, payload, part, limit);
                    let origin = message.origin;
                    self.free_live(places, bytes, message.bytes(1))?;
                    let volatile = &mut self.pubsub.volatile;
                    let served = volatile.room(count, payload, part, limit);
                    if served < count {
                        volatile.lose(Lost {
                            origin,
                            target: None,
                            receivers: number(count - served),
                            reason: Qos0DropReason::CapacityExceeded,
                        });
                        items.truncate(served);
                    }
                }
                let none = items.is_empty();
                self.pubsub.volatile.admit(items.into_iter())?;
                self.pubsub.start_continuation(continuation);
                return Ok(none);
            }
        }
        Ok(false)
    }

    /// A publication that stores a delivery for each of `targets` is
    /// committed: each session that still exists at the revision it matched
    /// owes a scan from `publication`, and the step names it so that the
    /// runtime wakes it (`Owner::last_inline_ready_target`), whether the
    /// commit was answered or resolved. A session comes once for each of its
    /// copies, one after the other, and is named once. O(targets).
    pub(super) fn stored_targets_committed(
        &mut self,
        publication: PublicationId,
        targets: impl Iterator<Item = (SessionId, Revision)>,
    ) {
        let mut last = None;
        for (session, revision) in targets {
            if last.replace(session) != Some(session) && self.survives(session, revision) {
                self.mark_session_dirty_from(session, publication);
                self.push_inline_ready_target(session);
                self.last_step_may_unblock_work = true;
            }
        }
    }

    /// A command that stores a message at QoS 0 for each of `targets` has its
    /// last answer.
    pub(super) fn stored_qos0_answered(
        &mut self,
        targets: impl Iterator<Item = (SessionId, Revision)>,
        stored: bool,
    ) {
        for (session, revision) in targets {
            if self.survives(session, revision) {
                self.stored_qos0_known(session, stored);
            }
        }
    }

    /// `stored_qos0_answered`, for `session`, which exists (`hold_qos0`). When
    /// nothing is `stored`, no read may follow: the end of the hold is work of
    /// its own.
    pub(super) fn stored_qos0_known(&mut self, session: SessionId, stored: bool) {
        self.hold_qos0(session, stored);
        if !stored {
            // A session has one copy at most that is stored at QoS 0, none being
            // for a group, and nothing else of the step names it: a search among
            // the names is of no use.
            self.push_inline_ready_target(session);
            self.last_step_may_unblock_work = true;
        }
    }

    /// Whether `session` still exists at `revision`.
    pub(super) fn survives(&self, session: SessionId, revision: Revision) -> bool {
        self.session_by_id
            .get(&session)
            .is_some_and(|&index| self.sessions.as_slice()[index].revision == revision)
    }

    /// `generation` of `session` ends or is replaced: the discovery it
    /// left unfinished goes back to the session, with what was kept behind it.
    pub(super) fn keep_discovery_of(
        &mut self,
        session: SessionId,
        generation: ConnectionGeneration,
    ) {
        self.let_go_all(session);
        if self.pubsub.connections.discovery_unfinished(generation) {
            self.pubsub.discovery_owed.insert(session);
        }
    }

    pub(super) fn inline_claims_globally_allowed(&self) -> bool {
        self.inline_claim_enabled && !self.page_reads_wait && self.pubsub.changes.is_empty()
    }

    /// Whether no other publication of `session` forbids to claim one with
    /// its admission. One stored without a claim is open: it is read from
    /// the store after its commit, and the claim would pass it. So would it
    /// pass the copy a retained message at QoS 0 is owed. An earlier claim has
    /// an unknown outcome: it may still commit, and a claim that commits after
    /// it is sent only once it is known. A replay still has copies to store,
    /// which go before it.
    pub(super) fn session_claimable(&self, session: SessionId) -> bool {
        !self.pubsub.non_inline_by_session.contains_key(&session)
            && !self.pubsub.retained.owes(session)
            && !self.replaying(session)
    }

    /// The place of a claim on the message for `selected` with its admission, if
    /// it may be claimed then. The message counts `bytes`. With `at_once`, only
    /// if it has its place in the window too: a claimed message that is read again
    /// counts as sent, whatever its age. So one that expires waits unclaimed (MQTT
    /// 5.0, [MQTT-3.3.2-5]).
    pub(super) fn plan_inline_claim(
        &self,
        selected: routing::Selected,
        bytes: u64,
        at_once: bool,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        if !self.inline_claims_globally_allowed()
            || self.pubsub.free_rows() == 0
            || !self.pubsub.has_room(self.pubsub.taken_bytes(), bytes)
        {
            return None;
        }
        self.plan_inline_claim_target(selected, (self.pubsub.taken_bytes(), bytes), at_once)
    }

    /// Whether memory keeps a message stored without a claim for `selected`, and
    /// whether it comes after a gap then. It counts `bytes`, and `taken` are
    /// taken already. As many are kept as may be claimed. None is kept behind a
    /// second gap: the read of the first one says where one row stands, no
    /// other.
    pub(super) fn plan_keep(
        &self,
        selected: routing::Selected,
        (taken, bytes): (u64, u64),
    ) -> Option<bool> {
        let session = selected.session;
        // A copy of a retained message, or a message stored at QoS 0, is still
        // to be read: they say themselves when that has been done.
        if selected.qos == Qos::AtMostOnce
            || self.pubsub.retained.owes(session)
            || self.replaying(session)
            || self.pubsub.qos0_holds.contains_key(&session)
        {
            return None;
        }
        let generation = self.settled_connection(session)?;
        let settings = self.pubsub.connections.as_slice()[self.pubsub.connection(generation)?];
        let deliveries = &self.pubsub.deliveries;
        let rows = deliveries.session(session).map_or(0, |sd| sd.all.len());
        let behind = self.pubsub.connections.has_more(&settings)
            || self.pubsub.non_inline_by_session.contains_key(&session)
            || deliveries.end_of_gap(session).is_some();
        (rows < most_claimed(settings.receive_maximum)
            && self
                .pubsub
                .takes_more(deliveries.session_bytes(session), taken, bytes)
            && !(behind && deliveries.is_cut(session)))
        .then_some(behind)
    }

    /// `plan_inline_claim` for one of several targets: the message counts
    /// `bytes`, and `taken` are taken already.
    pub(super) fn plan_inline_claim_target(
        &self,
        selected: routing::Selected,
        (taken, bytes): (u64, u64),
        at_once: bool,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        if selected.qos == Qos::AtMostOnce || !self.session_claimable(selected.session) {
            return None;
        }
        let generation = self.connection_of(selected.session)?;
        let conn_idx = self.pubsub.connection(generation)?;
        let settings = self.pubsub.connections.as_slice()[conn_idx];
        let session_deliveries = self.pubsub.deliveries.session(selected.session);
        if self.pubsub.connections.has_more(&settings)
            || session_deliveries.is_some_and(|sd| {
                sd.has_behind() || sd.all.len() >= most_claimed(settings.receive_maximum)
            })
            || at_once && !self.takes_window(selected.session, generation, None)
            || !(self.pubsub).takes_more(
                self.pubsub.deliveries.session_bytes(selected.session),
                taken,
                bytes,
            )
        {
            return None;
        }
        if let Some(sd) = session_deliveries
            && !sd.all.is_empty()
        {
            let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
            let busy = usize::from(sd.busy);
            let inline_len = sd.inline_pending.len();
            if sent + busy + inline_len == sd.all.len() {
                for idx in &sd.inline_pending {
                    let d = self.pubsub.deliveries.row(idx);
                    if !matches!(d.phase, Phase::InlineClaimPending(op) if self.is_submitted(op)) {
                        return None;
                    }
                }
            } else {
                for idx in sd.waiting_candidates(generation) {
                    let d = self.pubsub.deliveries.row(idx);
                    if !d.waiting_to_send(generation, self.message_now) || d.awaits_pubcomp() {
                        continue;
                    }
                    match &d.phase {
                        Phase::AwaitPuback => {}
                        Phase::ClaimPending(f) if f.phase == CommandPhase::Submitted => {}
                        Phase::InlineClaimPending(op) if self.is_submitted(*op) => {}
                        _ => return None,
                    }
                }
            }
        }
        let packet_id = self.pubsub.free_packet_id(selected.session, u16::MAX)?;
        Some((generation, packet_id))
    }

    pub(super) fn plan_inline_claim_result(
        &self,
        operation: OperationId,
        committed: bool,
        draft: &mut Draft,
    ) -> Result<Option<super::InlineOutcome>, Stop> {
        let Some(slots) = self.pubsub.deliveries.slots_by_claim_op(operation) else {
            return Ok(None);
        };
        if slots.len() == 1 {
            let slot = slots.iter().next().ok_or(IMPOSSIBLE)?;
            let d = self.pubsub.deliveries.row(slot);
            if !matches!(d.phase, Phase::InlineClaimPending(op) if op == operation) {
                return Ok(None);
            }
            if !committed || d.retired {
                return Ok(Some(super::InlineOutcome::One(
                    super::InlineSlotOutcome::Remove(slot),
                )));
            }
            let emission = if draft.effects.count + 1 < super::MAX_TRANSITION_EFFECTS {
                match self.plan_delivery_emit(d, true, draft)? {
                    Emission::Frame(sent) => Some(sent),
                    Emission::Held | Emission::TooLarge => None,
                }
            } else {
                None
            };
            return Ok(Some(super::InlineOutcome::One(
                super::InlineSlotOutcome::Committed { slot, emission },
            )));
        }
        let mut outcomes = alloc::vec::Vec::with_capacity(slots.len());
        for slot in slots.iter() {
            let d = self.pubsub.deliveries.row(slot);
            if !matches!(d.phase, Phase::InlineClaimPending(op) if op == operation) {
                continue;
            }
            if !committed || d.retired {
                outcomes.push(super::InlineSlotOutcome::Remove(slot));
                continue;
            }
            let emission = if draft.effects.count + 1 < super::MAX_TRANSITION_EFFECTS {
                match self.plan_delivery_emit(d, true, draft)? {
                    Emission::Frame(sent) => Some(sent),
                    Emission::Held | Emission::TooLarge => None,
                }
            } else {
                None
            };
            outcomes.push(super::InlineSlotOutcome::Committed { slot, emission });
        }
        if outcomes.is_empty() {
            Ok(None)
        } else {
            Ok(Some(super::InlineOutcome::Many(outcomes)))
        }
    }

    /// The stored message in `slot` is given to its connection.
    fn apply_emit(&mut self, slot: usize, sent: Sent) -> Result<(), CoreFault> {
        if self.pubsub.deliveries.get(slot).is_none() {
            return Err(CoreFault::StalePlan);
        }
        self.pubsub.deliveries.mutate(slot, |d| {
            if !d.awaits_pubcomp() {
                d.window = Some(sent.connection.generation);
            }
            if d.frame.is_some() {
                d.certain_never_started = false;
            }
            d.frame = Some((sent.effect, sent.connection));
            d.may_have_started = true;
            d.local_write_completed = false;
        });
        self.pubsub.deliveries.give(slot, sent);
        Ok(())
    }

    pub(super) fn apply_inline_claim_insert(
        &mut self,
        of: super::PlannedClaim,
        topic: SharedBytes,
        payload: SharedBytes,
        expiry: Option<MessageExpiry>,
        properties: Option<alloc::sync::Arc<crate::contract::properties::PublishProperties>>,
    ) -> Result<(), CoreFault> {
        let claim = DeliveryClaim {
            operation: of.claim_operation,
            packet_id: of.packet_id,
            await_pubcomp: false,
        };
        let mut d = Delivery::metadata(
            self.pubsub.deliveries.claim_place(of.target, of.delivery),
            of.target,
            of.target_revision,
            of.qos,
            Some(claim),
        );
        d.phase = Phase::InlineClaimPending(of.claim_operation);
        d.window = (self.takes_window(of.target, of.generation, None)).then_some(of.generation);
        d.may_have_started = false;
        d.certain_never_started = true;
        d.retain = of.retain;
        d.expiry = expiry.map(alloc::boxed::Box::new);
        d.topic = Some(topic);
        d.payload = Some(payload);
        d.properties = properties;
        self.pubsub.deliveries.push(d)
    }

    /// Memory keeps the message of `publication`, which `operation` stores.
    #[expect(
        clippy::too_many_arguments,
        reason = "the parts of the message are given one by one, as to a claim"
    )]
    pub(super) fn apply_keep(
        &mut self,
        operation: OperationId,
        publication: PublicationId,
        keep: super::Keep,
        topic: SharedBytes,
        payload: SharedBytes,
        expiry: Option<MessageExpiry>,
        properties: Option<alloc::sync::Arc<crate::contract::properties::PublishProperties>>,
    ) -> Result<(), CoreFault> {
        let id = DeliveryId {
            publication,
            index: keep.target_index,
        };
        let place = if keep.behind {
            Deliveries::place_behind(id)
        } else {
            self.pubsub.deliveries.claim_place(keep.target, id)
        };
        let mut d = Delivery::metadata(place, keep.target, keep.target_revision, keep.qos, None);
        d.phase = Phase::StorePending(operation);
        d.retain = keep.retain;
        d.expiry = expiry.map(alloc::boxed::Box::new);
        d.topic = Some(topic);
        d.payload = Some(payload);
        d.properties = properties;
        self.pubsub.deliveries.push(d)
    }

    /// `operation`, which stores the message that memory keeps for `keep`, has
    /// its answer.
    pub(super) fn kept_answered(
        &mut self,
        operation: OperationId,
        publication: PublicationId,
        keep: super::Keep,
        committed: bool,
    ) {
        let session = keep.target;
        let id = DeliveryId {
            publication,
            index: keep.target_index,
        };
        let Some(slot) = self.pubsub.deliveries.slot_of(id) else {
            // It left memory first. The store has it, unless its session was
            // retired.
            if committed && self.session_by_id.contains_key(&session) {
                self.mark_session_dirty_from(session, publication);
                self.push_inline_ready_target(session);
                self.last_step_may_unblock_work = true;
            }
            return;
        };
        let before = self.stored_end(session);
        let deliveries = &mut self.pubsub.deliveries;
        let row = deliveries.row(slot);
        if committed {
            if matches!(row.phase, Phase::StorePending(op) if op == operation) {
                deliveries.mutate(slot, |d| d.phase = Phase::Queued);
            }
        } else if row.in_flight().is_some() {
            // Its claim is refused too, and that answer ends the row.
            deliveries.rewrite(slot, |d| {
                d.retired = true;
                d.window = None;
                d.topic = None;
                d.payload = None;
                d.properties = None;
            });
        } else {
            deliveries.remove(slot);
        }
        self.ask_for_the_end(session, before);
        self.push_inline_ready_target(session);
        self.last_step_may_unblock_work = true;
        self.give_back_unsendable(session);
    }

    /// The message that ends the gap of `session`, if a read finds it: from its
    /// commit on.
    fn stored_end(&self, session: SessionId) -> Option<DeliveryId> {
        let end = self.pubsub.deliveries.end_of_gap(session);
        end.filter(|d| matches!(d.phase, Phase::Queued))
            .map(|d| d.id)
    }

    /// Evicts the cached copies expired at `now`, unclaimed and queued. Returns
    /// the sessions they belonged to, each once.
    pub(super) fn evict_expired_cache(&mut self, now: MessageTime) -> alloc::vec::Vec<SessionId> {
        let (mut evicted, mut ends) = (alloc::vec::Vec::new(), alloc::vec::Vec::new());
        self.pubsub
            .deliveries
            .evict_expired(now, &mut evicted, &mut ends);
        for session in ends {
            self.ask_for_the_end(session, None);
        }
        evicted
    }

    /// The gap of `session` ended at `before`. A read is owed if it ends at
    /// another message now, which none has looked for.
    fn ask_for_the_end(&mut self, session: SessionId, before: Option<DeliveryId>) {
        if let Some(end) = self.stored_end(session).filter(|end| before != Some(*end)) {
            self.mark_session_dirty_from(session, end.publication);
        }
    }

    /// Whether the row of `session` at `place`, or one that comes after them all,
    /// has its place of the window of `generation` as soon as it is claimed: the
    /// window has room, and no row before it still waits for its own.
    fn takes_window(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        place: Option<WorkCursor>,
    ) -> bool {
        let room = self
            .pubsub
            .connection(generation)
            .is_some_and(|i| (self.pubsub).takes_message(&self.pubsub.connections.as_slice()[i]));
        let waits = |sd: &deliveries::SessionDeliveries| {
            sd.waiting_candidates(generation).iter().any(|index| {
                let earlier = self.pubsub.deliveries.row(index);
                earlier.window != Some(generation)
                    && place.is_none_or(|place| earlier.cursor() < place)
                    && earlier.waiting_to_send(generation, self.message_now)
            })
        };
        room && !self.pubsub.deliveries.session(session).is_some_and(waits)
    }

    /// Fast O(1) check whether `session` definitely has no ready outbound work
    /// right now (no control candidates, no rescan/after cursor, and all
    /// deliveries already sent, busy, or inline-pending).
    pub(super) fn session_provably_idle_work(&self, session: SessionId) -> bool {
        if !self.pubsub.deliveries.control_candidates().is_empty() {
            return false;
        }
        let Some(generation) = self.connection_of(session) else {
            return true;
        };
        let Some(index) = self.pubsub.connection(generation) else {
            return true;
        };
        let settings = self.pubsub.connections.as_slice()[index];
        if settings.rescan_needed
            || self.pubsub.connections.has_after(generation)
            || self.replay_step_due(session)
            || self.qos0_hold_ends(session, generation)
            || self.held_goes(session, generation).is_some()
        {
            return false;
        }
        let Some(sd) = self.pubsub.deliveries.session(session) else {
            return true;
        };
        if sd.all.is_empty() {
            return true;
        }
        let sent = sd.sent_on(generation, self.pubsub.deliveries.slab());
        sent + usize::from(sd.busy) + sd.inline_pending.len() == sd.all.len()
    }

    pub(super) fn apply_inline_claim_outcome(
        &mut self,
        outcome: super::InlineOutcome,
        has_non_inline: bool,
    ) -> Result<(), CoreFault> {
        let mut all_idle = !has_non_inline;
        let apply_one = |owner: &mut Owner,
                         slot_outcome: super::InlineSlotOutcome,
                         all_idle: &mut bool|
         -> Result<(), CoreFault> {
            match slot_outcome {
                super::InlineSlotOutcome::Remove(slot) => {
                    let Some(d) = owner.pubsub.deliveries.get(slot) else {
                        return Err(CoreFault::StalePlan);
                    };
                    let target = d.target;
                    owner.pubsub.deliveries.remove(slot);
                    if !owner.session_provably_idle_work(target) {
                        *all_idle = false;
                        owner.push_inline_ready_target(target);
                    }
                    Ok(())
                }
                super::InlineSlotOutcome::Committed { slot, emission } => {
                    let Some(d) = owner.pubsub.deliveries.get(slot) else {
                        return Err(CoreFault::StalePlan);
                    };
                    let target = d.target;
                    owner
                        .pubsub
                        .deliveries
                        .commit_inline_emitted(slot, emission);
                    if emission.is_none() {
                        owner.give_back_unsendable(target);
                    }
                    if emission.is_none() || !owner.session_provably_idle_work(target) {
                        *all_idle = false;
                        owner.push_inline_ready_target(target);
                    }
                    Ok(())
                }
            }
        };
        match outcome {
            super::InlineOutcome::One(single) => apply_one(self, single, &mut all_idle)?,
            super::InlineOutcome::Many(many) => {
                for slot_outcome in many {
                    apply_one(self, slot_outcome, &mut all_idle)?;
                }
            }
        }
        if all_idle {
            self.last_step_may_unblock_work = false;
        }
        Ok(())
    }

    /// Whether the input a change of the deliveries or of the retained
    /// values applied is a release of message references or payload bytes
    /// by the store: a stored delivery finished, expired or consumed, a
    /// retained value cleared or replaced at QoS 0, or the deliveries the
    /// expiry sweep removed.
    pub(super) fn returns_stored(input: &Input) -> bool {
        match input {
            Input::StoreResult {
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                ..
            } => matches!(
                facts,
                CommitFacts::DeliveryFinished { .. }
                    | CommitFacts::DeliveryExpired { .. }
                    | CommitFacts::DeliveryConsumed { .. }
                    | CommitFacts::RetainedQos0Stored { .. }
                    | CommitFacts::RetainedQos0Short { .. }
            ),
            Input::MessagesExpired { .. } => true,
            _ => false,
        }
    }

    pub(super) fn apply_pubsub(
        &mut self,
        change: Change,
        input: &mut Input,
    ) -> Result<(), CoreFault> {
        let stale = CoreFault::StalePlan;
        if matches!(input, Input::Continue { continuation, .. } if self.release_continuation == Some(*continuation))
        {
            self.release_continuation = None;
        }
        match change {
            Change::RetainedSubmit {
                connection,
                mut flight,
                live,
            } => {
                self.pubsub
                    .connections
                    .record_qos0_ingress(connection, flight.origin.ingress_order)?;
                self.passes_older(input, Some(flight.place));
                flight.loss_recorded |= self.apply_live(live)?;
                let wide = self.pubsub.retained.submitted(flight);
                self.message_went(wide);
            }
            Change::RetainedDone { finished, whole } => {
                let committed = finished.facts.is_some();
                let decided = self.retained_decided(finished.operation, committed);
                let flight = decided.ok_or(stale)?;
                let targets = || flight.targets.iter().map(|t| (t.session, t.revision));
                self.stored_qos0_answered(targets(), whole);
                if whole {
                    self.stored_targets_committed(flight.publication, targets());
                }
                self.remember_finished(finished)?;
            }
            Change::RetainedFenceKept { finished, deadline } => {
                if !self.pubsub.retained.keep(finished.operation, deadline) {
                    return Err(stale);
                }
                self.remember_finished(finished)?;
            }
            Change::RetainedReissued {
                token,
                mut flight,
                live,
            } => {
                // An older one, unknown until now, may still be fenced.
                if let Some(live) = &live
                    && let Some(topic) = flight.topic()
                {
                    let source = flight.origin.source.session;
                    let place = Some(flight.place);
                    (self.pubsub.retained)
                        .passed_by(source, topic, place, |session| live.reaches(session));
                }
                flight.loss_recorded |= self.apply_live(live)?;
                let kept = self.pubsub.retained.release(token).ok_or(stale)?;
                // No copy comes for the receivers it no longer has: their
                // lanes wait for none. The others are in the order they had.
                let mut stays = flight.targets.iter().map(|t| t.session).peekable();
                let gone: alloc::vec::Vec<_> = (kept.targets.iter())
                    .filter(|target| stays.next_if_eq(&target.session).is_none())
                    .map(|target| (target.session, target.revision))
                    .collect();
                let wide = self.pubsub.retained.submitted(flight);
                self.message_went(wide);
                self.stored_qos0_answered(gone.into_iter(), false);
            }
            Change::RetainedKept { token, deadline } => {
                if !self.pubsub.retained.keep_longer(token, deadline) {
                    return Err(stale);
                }
            }
            Change::RetainedDropped { token } => {
                let kept = self.pubsub.retained.release(token).ok_or(stale)?;
                let targets = kept.targets.iter().map(|t| (t.session, t.revision));
                self.stored_qos0_answered(targets, false);
            }
            Change::Qos0Admit {
                connection,
                ingress_order,
                live,
            } => {
                self.pubsub
                    .connections
                    .record_qos0_ingress(connection, ingress_order)?;
                self.passes_older(input, None);
                self.apply_live(live)?;
            }
            Change::Qos0Direct {
                connection,
                ingress_order,
                effect: _,
                publication: _,
                to,
                bytes,
                ids: _,
            } => {
                self.pubsub
                    .connections
                    .record_qos0_ingress(connection, ingress_order)?;
                self.passes_older(input, None);
                self.pubsub.volatile.give_whole(to, bytes)?;
                self.last_step_may_unblock_work = false;
            }
            Change::Qos0Send { continuation } => {
                self.pubsub.volatile.give_front_pending()?;
                self.pubsub.continuation = continuation;
            }
            Change::Qos0Drop { continuation } => {
                self.pubsub.volatile.drop_front_pending()?;
                self.pubsub.continuation = continuation;
            }
            Change::Qos0Park {
                generation,
                full,
                nearer,
                continuation,
            } => {
                if nearer.is_some() {
                    self.pubsub.volatile.lane(generation)?.asked = nearer;
                }
                if full {
                    self.pubsub.volatile.drop_oldest(generation)?;
                }
                self.pubsub.volatile.park_front_pending()?;
                self.pubsub.continuation = continuation;
            }
            Change::Qos0Told { continuation } => {
                self.pubsub.volatile.lost.pop_front();
                self.pubsub.continuation = continuation;
            }
            Change::Qos0Serve { sent, continuation } => {
                self.pubsub.volatile.serve_ready(sent)?;
                self.pubsub.continuation = continuation;
            }
            Change::Qos0Await {
                point,
                continuation,
            } => {
                self.pubsub.volatile.ask(point)?;
                self.pubsub.continuation = continuation;
            }
            Change::OutputGone {
                connection,
                gone,
                waited,
                continuation,
            } => {
                self.pubsub.volatile.output_gone(connection, gone, waited);
                self.pubsub.start_continuation(continuation);
            }
            Change::LiveRefused {
                connection,
                bytes,
                continuation,
            } => {
                self.pubsub.volatile.refused(connection, bytes);
                self.pubsub.start_continuation(continuation);
            }
            Change::Qos0Idle => self.pubsub.continuation = None,
            Change::Qos0Leaves { live, continuation } => {
                let lines = self.qos0_queues.leave();
                self.lines.wait_behind(&lines, false);
                self.pubsub.continuation = continuation;
                self.apply_live(live)?;
            }
            Change::Qos0HoldEnds {
                session,
                generation,
                continuation,
            } => {
                self.pubsub.qos0_holds.remove(&session);
                self.pubsub.volatile.release(generation);
                self.pubsub.start_continuation(continuation);
            }
            Change::Consume {
                slot,
                in_flight,
                connection,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.phase = Phase::ConsumePending(in_flight, connection);
                });
            }
            Change::Consumed {
                slot,
                finished,
                emission,
                held_for,
            } => {
                let (target, id) = {
                    let d = self.pubsub.deliveries.get(slot).ok_or(stale)?;
                    (d.target, d.id)
                };
                if let Some(connection) = held_for {
                    self.pubsub.deliveries.mutate(slot, |d| {
                        d.phase = Phase::Qos0Ready(alloc::boxed::Box::new(finished), connection);
                        d.frame = None;
                    });
                } else if emission.is_none() {
                    self.remember_finished(finished)?;
                    self.pubsub.deliveries.remove(slot);
                } else {
                    self.pubsub.deliveries.mutate(slot, |d| {
                        d.phase = Phase::Qos0Writing(alloc::boxed::Box::new(finished));
                        d.frame = emission;
                    });
                }
                self.ended_for(target, id);
            }
            Change::Settings { index, value } => {
                match index {
                    Some(i) => self.pubsub.connections.replace(i, value)?,
                    None => self.pubsub.connections.push(value)?,
                }
                if index.is_none()
                    && let Some(session) = self.session_for_connection(value.generation)
                {
                    self.hand_discovery_owed(session);
                }
            }
            Change::Control(control) => self.pubsub.changes.push(control)?,
            Change::ControlEnd {
                session,
                revision,
                replays,
                finished,
            } => {
                let control = self.pubsub.changes.take(session).ok_or(stale)?;
                if let Some(revision) = revision {
                    if matches!(control.packet, InboundPacket::Subscribe { .. }) {
                        self.note_subscriber(&control);
                    }
                    let changes = control.changes.as_slice();
                    self.note_broker_readers(control.session, changes);
                    let replaying = self.replaying(control.session);
                    self.replays_changed(control.session, changes, replays);
                    if let Some(replays) = replays {
                        (self.lines).holds(control.connection.generation, Some(replays.cutoff));
                    }
                    let mut replaces = false;
                    for (i, change) in changes.iter().enumerate() {
                        // The last change of a filter is the one that holds.
                        if changes[i + 1..]
                            .iter()
                            .any(|later| later.topic == change.topic)
                        {
                            continue;
                        }
                        let held = self
                            .route_by_key
                            .get(&(control.session, change.topic.clone()))
                            .copied();
                        replaces |= held.is_some();
                        let granted = change.granted.map(|max_qos| Route {
                            fully_covered: true,
                            topic: change.topic.clone(),
                            target: control.session,
                            target_revision: control.session_revision,
                            max_qos,
                            options: change.options,
                            identifier: change.identifier,
                        });
                        match (held, granted) {
                            (Some(index), Some(route)) => self.replace_route(index, route),
                            (None, Some(route)) => self.push_route(route)?,
                            (Some(index), None) => self.remove_route(index),
                            (None, None) => {}
                        }
                    }
                    self.route_revision = Some(revision);
                    // A route removed or replaced may bring a Will
                    // deferred for its fan-out within the limit.
                    if replaces {
                        self.will_routes_removed();
                    }
                    self.read_from_the_start(control.session);
                    // The messages that an ended replay hid are to be read.
                    if replaying && matches!(control.packet, InboundPacket::Unsubscribe { .. }) {
                        self.push_ready_target_once(control.session);
                    }
                }
                self.remember_finished(finished)?;
            }
            Change::Scan { connection, read } => {
                self.last_page_read = Some(read.effect);
                if let Some(hold) = self.pubsub.qos0_holds.get_mut(&read.session)
                    && read.after.is_none()
                {
                    hold.asked = true;
                }
                self.pubsub.connections.begin_scan(connection, read)?;
            }
            Change::Page {
                connection,
                discard,
                next,
                end,
            } => {
                let page_session = match input {
                    Input::WorkPage { session, .. } => Some(*session),
                    _ => None,
                };
                if !discard
                    && let Input::WorkPage {
                        session,
                        frontier,
                        read_rev,
                        ..
                    } = &*input
                    && let Some(hold) = self.pubsub.qos0_holds.get_mut(session)
                    && hold.asked
                    && !hold.passed
                {
                    // A page held back at a frontier passes nothing, and one
                    // that ends the gap not what is behind it.
                    let up_to = *hold.up_to.get_or_insert(*read_rev);
                    hold.passed = frontier.is_none()
                        && end.is_none()
                        && next.is_none_or(|next| next.order_rev > up_to);
                }
                let owed_retained = page_session.is_some_and(|s| self.pubsub.retained.owes(s));
                let changes = page_session.is_some_and(|s| self.pubsub.changes_of(s));
                let no_pending_non_inline = page_session
                    .is_some_and(|s| !self.pubsub.non_inline_by_session.contains_key(&s))
                    && !changes
                    && !owed_retained;
                let (page_items, left_out, frontier, read) = match input {
                    Input::WorkPage {
                        items,
                        left_out,
                        frontier,
                        read_rev,
                        next,
                        ..
                    } => {
                        let read = (*read_rev, *frontier, *next);
                        (items.as_slice(), *left_out, *frontier, Some(read))
                    }
                    _ => (&[][..], 0, None, None),
                };
                // Without the end of the gap, what it lacks is not known.
                let gap_ends = end.is_some()
                    || page_session.is_some_and(|s| self.pubsub.deliveries.end_of_gap(s).is_none());
                // The copies of a replay under way will stand at or before
                // the frontier, and more rows may wait behind it: such a
                // page has not read to the end, nor passed any row for good.
                let whole = frontier.is_none();
                let (generation, allow_advance, ended) = self.pubsub.connections.complete_page(
                    connection,
                    discard,
                    (next, end),
                    left_out,
                    page_items,
                    whole && no_pending_non_inline && gap_ends,
                )?;
                if discard {
                    self.pubsub.connections.page_entered(ended);
                } else {
                    let Input::WorkPage { items, .. } = input else {
                        return Err(stale);
                    };
                    let last = items.as_slice().last().map(WorkItem::cursor);
                    // The page is consumed, in its order: its bytes move
                    // into the delivery rows.
                    items.as_mut_slice().reverse();
                    while let Some(item) = items.pop() {
                        if ended.contains(&item.delivery) {
                            continue;
                        }
                        if let Some(i) = self.pubsub.delivery(item.delivery) {
                            // As `plan_work_page` charged it: an expired,
                            // unclaimed item stays without bytes.
                            if self.pubsub.deliveries.row(i).wants_content(generation)
                                && !self.expired_unclaimed_item(&item)
                            {
                                self.pubsub.deliveries.rewrite(i, |d| {
                                    d.cause = item.cause;
                                    d.retain = item.retain;
                                    d.properties = item.properties;
                                    d.topic = Some(item.topic);
                                    d.payload = Some(item.payload);
                                });
                            }
                        } else if !self.expired_unclaimed_item(&item) {
                            let mut d = Delivery::metadata(
                                item.cursor(),
                                item.target,
                                item.target_revision,
                                item.qos,
                                item.claim,
                            );
                            d.expiry = item.expiry.map(alloc::boxed::Box::new);
                            d.cause = item.cause;
                            d.retain = item.retain;
                            if d.wants_content(generation) {
                                d.properties = item.properties;
                                d.topic = Some(item.topic);
                                d.payload = Some(item.payload);
                            }
                            self.pubsub.deliveries.push(d)?;
                        }
                    }
                    self.pubsub.connections.page_entered(ended);
                    // The returned items are valid. Their high-water mark can
                    // advance whenever no dirty notification at or below `high`
                    // was missed and no lower non-inline admission is pending.
                    if allow_advance
                        && whole
                        && self.inline_claim_enabled
                        && !changes
                        && !owed_retained
                        && let Some(high) = next.or(last)
                        && self
                            .pubsub
                            .pending_non_inline_pubs
                            .first()
                            .is_none_or(|&min_p| min_p > high.delivery.publication)
                    {
                        self.pubsub
                            .connections
                            .advance_known_through(generation, high);
                    }
                    if let Some(session) = page_session {
                        if let Some(end) = end
                            && self.pubsub.deliveries.close_gap(session, end)
                        {
                            self.pubsub.connections.mark_dirty(generation, true);
                        }
                        if let Some(read) = read {
                            self.copies_read(session, generation, read);
                        }
                        self.give_back_unsendable(session);
                    }
                }
            }
            Change::Claim {
                slot,
                claim,
                in_flight,
                connection,
            } => {
                let generation = self
                    .pubsub
                    .connections
                    .as_slice()
                    .get(connection)
                    .ok_or(stale)?
                    .generation;
                let Some(d) = self.pubsub.deliveries.get(slot) else {
                    return Err(stale);
                };
                let window = self
                    .takes_window(d.target, generation, Some(d.cursor()))
                    .then_some(generation);
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.claim = Some(claim);
                    d.phase = Phase::ClaimPending(in_flight);
                    d.window = window;
                });
            }
            Change::Claimed {
                slot,
                finished,
                emission,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.claim_answers = ClaimAnswers::of(finished);
                    d.phase = Phase::AwaitPuback;
                    if let Some(sent) = emission {
                        d.window = Some(sent.connection.generation);
                        if d.frame.is_some() {
                            d.certain_never_started = false;
                        }
                        d.frame = Some((sent.effect, sent.connection));
                        d.may_have_started = true;
                        d.local_write_completed = false;
                    }
                });
                match emission {
                    Some(sent) => self.pubsub.deliveries.give(slot, sent),
                    None => self.operation_ended(slot),
                }
            }
            Change::Emit { slot, sent } => self.apply_emit(slot, sent)?,
            Change::EmitFirst {
                slot,
                sent,
                continuation,
            } => {
                self.apply_emit(slot, sent)?;
                self.pubsub.continuation = Some(continuation);
            }
            Change::Finish { slot, in_flight } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.start_finish(slot, in_flight);
                if matches!(input, Input::ObservedPuback { .. }) {
                    self.last_step_may_unblock_work = false;
                }
            }
            Change::Discard { slot, in_flight } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.phase = Phase::DiscardPending(in_flight);
                });
            }
            Change::PreparePubrel {
                slot,
                in_flight,
                rank,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                let mut advance_rank = false;
                self.pubsub.deliveries.mutate(slot, |d| {
                    if d.pubrec_rank.is_none() {
                        d.pubrec_rank = Some(rank);
                        advance_rank = true;
                    }
                    d.phase = Phase::PubrelPending(in_flight);
                });
                if advance_rank {
                    self.pubsub.next_pubrec_rank =
                        self.pubsub.next_pubrec_rank.max(rank.saturating_add(1));
                }
            }
            Change::PubrelReady { slot, finished } => {
                if self
                    .pubsub
                    .deliveries
                    .get(slot)
                    .is_none_or(|d| d.claim.is_none())
                {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    if let Some(claim) = d.claim.as_mut() {
                        claim.await_pubcomp = true;
                    }
                    d.phase = Phase::AwaitPuback;
                    d.frame = None;
                    d.certain_never_started = false;
                });
                self.pubsub.deliveries.drop_content(slot);
                self.remember_finished(finished)?;
            }
            Change::Finished { slot, finished } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                let (target, id) = {
                    let row = self.pubsub.deliveries.row(slot);
                    (row.target, row.id)
                };
                if let Some(claimed) = self.pubsub.deliveries.row(slot).claim_result() {
                    self.remember_finished(claimed)?;
                }
                self.remember_finished(finished)?;
                self.pubsub.deliveries.remove(slot);
                self.ended_for(target, id);
                if self.session_provably_idle_work(target) {
                    self.last_step_may_unblock_work = false;
                } else {
                    // The row may have held a slot of the window: the
                    // session is named, whatever the input named.
                    self.push_ready_target_once(target);
                }
            }
            Change::Refused {
                slot,
                finished,
                claiming,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                let target = self.pubsub.deliveries.row(slot).target;
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.window = None;
                    if claiming {
                        d.claim = None;
                        d.phase = Phase::Queued;
                    } else {
                        d.phase = Phase::AwaitPuback;
                    }
                });
                self.remember_finished(finished)?;
                if !self.session_provably_idle_work(target) {
                    self.push_ready_target_once(target);
                }
                self.operation_ended(slot);
            }
            Change::Await {
                operation,
                phase,
                resolution,
                armed,
            } => {
                if let Some(control) = self.pubsub.changes.by_operation_mut(operation) {
                    control.in_flight.still_unknown(phase, resolution, armed);
                } else if self.pubsub.retained.wait_on(operation, |in_flight| {
                    in_flight.still_unknown(phase, resolution, armed);
                }) {
                } else if let Some(mut page) = self.replays.take_page(operation) {
                    page.in_flight.still_unknown(phase, resolution, armed);
                    self.replays.put_page(page);
                } else {
                    let slot = self.pubsub.deliveries.slot_by_op(operation).ok_or(stale)?;
                    if self.pubsub.deliveries.row(slot).in_flight().is_none() {
                        return Err(stale);
                    }
                    self.pubsub.deliveries.mutate(slot, |d| {
                        if let Some(in_flight) = d.in_flight_mut() {
                            in_flight.still_unknown(phase, resolution, armed);
                        }
                    });
                }
            }
            Change::ReplayPage(page) => self.replays.put_page(*page),
            Change::ReplayPageDone { outcome, finished } => {
                self.replay_page_done(finished.operation, outcome)?;
                self.remember_finished(finished)?;
            }
            Change::Expire { slot, in_flight } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.phase = Phase::ExpirePending(in_flight);
                    // The transport has given it up with no byte sent: a
                    // close says nothing more of it.
                    d.frame = None;
                });
            }
            Change::FenceKept {
                slot,
                finished,
                deadline,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    if let Some(f) = d.in_flight_mut() {
                        f.phase = CommandPhase::RejectedCertain;
                        f.deadline = deadline;
                    }
                });
                self.remember_finished(finished)?;
            }
            Change::Requeued { slot } => {
                let Some(target) = self.pubsub.deliveries.get(slot).map(|d| d.target) else {
                    return Err(stale);
                };
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.window = None;
                    d.claim = None;
                    d.phase = Phase::Queued;
                });
                self.push_inline_ready_target(target);
                self.last_step_may_unblock_work = true;
                self.operation_ended(slot);
            }
            Change::Reissued { slot, in_flight } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    if let Some(f) = d.in_flight_mut() {
                        *f = in_flight;
                    }
                });
            }
            Change::RetryDeferred { slot, finished } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.phase = Phase::ExpireRetry;
                    d.frame = None;
                    d.window = None;
                });
                self.remember_finished(finished)?;
            }
            Change::NotStarted { slot } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.pubsub.deliveries.mutate(slot, |d| {
                    d.frame = None;
                    d.window = None;
                    if d.certain_never_started {
                        d.may_have_started = false;
                    }
                });
            }
            Change::MessagesExpired => {
                let Input::MessagesExpired { deliveries } = input else {
                    return Err(stale);
                };
                for expired in deliveries.as_slice() {
                    self.expired_removed(expired.target);
                    self.ended_for(expired.target, expired.delivery);
                    let Some(slot) = self.pubsub.delivery(expired.delivery) else {
                        continue;
                    };
                    let (target, skip, retire) = {
                        let d = self.pubsub.deliveries.row(slot);
                        let skip = d.target != expired.target
                            || (d.claim.is_some() && !matches!(d.phase, Phase::ClaimPending(_)));
                        (d.target, skip, d.in_flight().is_some())
                    };
                    if skip {
                        continue;
                    }
                    let end = self.stored_end(target);
                    if retire {
                        self.pubsub.deliveries.rewrite(slot, |d| {
                            d.retired = true;
                            d.window = None;
                            d.topic = None;
                            d.payload = None;
                        });
                    } else {
                        self.pubsub.deliveries.remove(slot);
                    }
                    self.ask_for_the_end(target, end);
                    // A removed or retired copy frees its slot of the window.
                    if !self.session_provably_idle_work(target) {
                        self.push_ready_target_once(target);
                    }
                }
            }
            Change::Written {
                slot,
                complete,
                effect,
                connection,
            } => {
                if self.pubsub.deliveries.get(slot).is_none() {
                    return Err(stale);
                }
                self.last_step_may_unblock_work = false;
                self.gives_back(connection.session, |deliveries| {
                    deliveries.mark_written(slot, complete);
                    deliveries.written_through(connection, effect);
                });
            }
        }
        Ok(())
    }
}

/// What `plan_qos0_consumed` planned for a consumed QoS 0 delivery: the
/// PUBLISH it emitted, or the connection on which it is held behind an
/// earlier unsent delivery; neither when the delivery was dropped.
type ConsumedPlan = (Option<(EffectId, ConnectionKey)>, Option<ConnectionKey>);

#[cfg(test)]
mod tests;

#[cfg(test)]
impl Owner {
    /// Seed an already claimed delivery and its first write for accounting tests.
    pub(super) fn seed_claim(
        &mut self,
        claim: super::PlannedClaim,
        topic: SharedBytes,
        payload: SharedBytes,
    ) {
        let bytes = carried_bytes(&topic, &payload, None);
        let taken = self.pubsub.taken_bytes();
        let held = self.pubsub.deliveries.session_bytes(claim.target);
        let room = !self.page_reads_wait
            && self.pubsub.has_room(taken, bytes)
            && self.connection_of(claim.target).is_some()
            && self.pubsub.takes_more(held, taken, bytes);
        let delivery_claim = DeliveryClaim {
            operation: claim.claim_operation,
            packet_id: claim.packet_id,
            await_pubcomp: false,
        };
        let mut delivery = Delivery::metadata(
            self.pubsub
                .deliveries
                .claim_place(claim.target, claim.delivery),
            claim.target,
            claim.target_revision,
            claim.qos,
            Some(delivery_claim),
        );
        delivery.phase = Phase::AwaitPuback;
        delivery.may_have_started = false;
        delivery.certain_never_started = true;
        delivery.retain = claim.retain;
        if room {
            delivery.topic = Some(topic);
            delivery.payload = Some(payload);
        }

        let mut draft = self.new_draft();

        let emission = match self.plan_delivery_emit(&delivery, false, &mut draft) {
            Ok(Emission::Frame(sent)) => Some(sent),
            Ok(_) => None,
            Err(_) => panic!("seed emission"),
        };
        if let Some(sent) = emission {
            delivery.window = Some(sent.connection.generation);
            delivery.frame = Some((sent.effect, sent.connection));
            delivery.may_have_started = true;
            delivery.local_write_completed = false;
        }
        let before = (!room).then(|| self.pubsub.deliveries.row_before(&delivery));

        self.pubsub.deliveries.push(delivery).unwrap();
        if let Some(sent) = emission
            && let Some(slot) = self.pubsub.delivery(claim.delivery)
        {
            self.pubsub.deliveries.give(slot, sent);
        }
        if let Some(before) = before
            && let Some(generation) = self.connection_of(claim.target)
        {
            self.pubsub.connections.read_again(generation, before);
        }
        self.counters = draft.counters;

        self.revision = self.revision.checked_next().unwrap();
        if let Some(count) = core::num::NonZeroUsize::new(draft.effects.count) {
            let key = self.outbox.reserve(count).unwrap();
            for effect in draft.effects.items[..draft.effects.count]
                .iter_mut()
                .filter_map(Option::take)
            {
                assert!(self.outbox.publish(key, effect).is_ok());
            }
        }
        self.return_scratch_effects(draft.effects);
    }
}
