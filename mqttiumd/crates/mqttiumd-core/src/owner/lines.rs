//! The messages at QoS 1 and 2 of the sessions that end with their connection.
//!
//! Nobody can come back to such a session, neither on another connection nor
//! after a restart. So its messages stay in memory, and nothing asks the store
//! for them. Its connection runs their exchanges: it gives the identifiers,
//! waits for the acknowledgements and frees each message once it is written.
//!
//! Here is what the owner keeps: which sessions these are (`Session::in_memory`),
//! the messages that wait for each of their connections, and the memory that all
//! of them take. A connection is given a few messages ahead (`AHEAD`), and says
//! how far it has got when the owner asks (`LivePlace::tell`). It is asked when
//! it may have half of them left, and when it has them all: nothing waits here
//! without a point that the connection was asked for.
//!
//! A message counts from the step that accepts it: its content once, and a part
//! for each receiver. What waits for the answer of the store is in the queue of
//! its publisher and topic (`qos0_queue`), counted here all the same.
//!
//! The copies that a SUBSCRIBE makes of retained messages are rows all the same.
//! They leave the store one by one, for the same connection, and what is
//! published after that SUBSCRIBE waits behind them (`MemoryLine::held`,
//! `models/held-live`).
//!
//! A publisher whose message finds no memory waits (`shortage`).
use alloc::collections::{BTreeMap, VecDeque};
use alloc::sync::Arc;
use alloc::vec::Vec;

use super::deliveries::Consumes;
use super::pubsub::LiveMessage;
use super::*;
use crate::contract::live::{Held, LiveContent, LivePlace, OutputMark};
use crate::contract::properties::PublishProperties;
use crate::contract::pubsub::{DeliveryDiscardReason, LiveOrigin, WorkCursor};
use crate::contract::subscription_id::GroupCopy;

/// How many messages a connection is given before it has written some, and the
/// bytes that end them before their number does. Below these one more goes,
/// whatever its length.
pub(super) const AHEAD: u16 = 100;
const AHEAD_BYTES: u64 = 128 * 1024;

mod shortage;

/// The topic of a message, its payload, whether it expires, the properties of
/// its copies.
type Message<'a> = (&'a SharedBytes, &'a SharedBytes, bool, &'a CopyProperties);

/// A receiver at QoS 1 or 2 whose connection runs the exchanges of its session.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct LineTarget {
    connection: ConnectionKey,
    qos: Qos,
    retain: bool,
    group: Option<GroupCopy>,
}

/// Why a receiver loses a message kept in memory.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LineLoss {
    /// As many wait for it as `max_queued_messages` allows, or it takes nothing
    /// while the memory of these messages is full. It is told with those of the
    /// store (`Owner::take_queue_dropped`).
    QueueFull,
    Discarded(DeliveryDiscardReason),
}

const REVOKED: LineLoss = LineLoss::Discarded(DeliveryDiscardReason::AccessRevoked);

/// A message that waits for a connection.
#[derive(Debug)]
struct Place {
    content: Arc<LiveContent>,
    qos: Qos,
    retain: bool,
    group: Option<GroupCopy>,
}

/// The messages of a connection: all that it was given since it began, how far
/// it had got when it last said so, and what waits.
#[derive(Debug)]
struct MemoryLine {
    session: SessionId,
    given: OutputMark,
    gone: OutputMark,
    /// The point that it was asked for last, until it answers.
    asked: Option<OutputMark>,
    waiting: VecDeque<Place>,
    /// What comes behind copies that the store may still have for its client,
    /// each with `copies` as it was then.
    held: VecDeque<(Revision, Place)>,
    /// Whether the next message is held too.
    holds: bool,
    /// The commit of the last SUBSCRIBE that made copies.
    copies: Revision,
    /// The copies of the commits up to this one are in memory, or gone.
    read: Revision,
    /// How many more wait for the store first, or behind one that does
    /// (`qos0_queue`).
    behind: usize,
    /// How many may be on their way to its client (`Owner::queue_cap`), and how
    /// many of them ahead: `AHEAD`, half of the former at most.
    most: usize,
    own: u16,
    maximum_packet_size: usize,
    /// Its client no longer reads (`Lines::client_leaves`).
    left: bool,
}

impl MemoryLine {
    /// Whether it may be given one more once it has got to `gone`.
    fn opens_at(&self, gone: OutputMark) -> bool {
        let (messages, bytes) = self.given.since(gone);
        messages < self.own && bytes < AHEAD_BYTES
    }

    /// How many wait for its client, wherever they are.
    fn count(&self) -> usize {
        let (ahead, _) = self.given.since(self.gone);
        usize::from(ahead) + self.waiting.len() + self.held.len() + self.behind
    }

    /// Whether as many wait as may, once `more` do.
    fn is_full_with(&self, more: usize) -> bool {
        self.count() + more >= self.most
    }

    /// Gives what waits, as far as there is room.
    fn gives(&mut self, connection: ConnectionGeneration) -> Vec<LivePlace> {
        let mut places = Vec::new();
        while self.opens_at(self.gone)
            && let Some(place) = self.waiting.pop_front()
        {
            places.push(self.give(connection, place));
        }
        places
    }

    fn give(&mut self, connection: ConnectionGeneration, place: Place) -> LivePlace {
        self.given = self.given.plus(1, place.content.carried());
        let tell = self.point();
        self.asked = tell.or(self.asked);
        LivePlace {
            content: place.content,
            connection: ConnectionKey {
                session: self.session,
                generation: connection,
            },
            qos: place.qos,
            retain: place.retain,
            group: place.group,
            tell,
        }
    }

    /// The point that it is asked for with the message that it was just given.
    /// With no room for another one, it is where half of the room is free, and
    /// takes the place of an earlier point: the answer always finds some. Before
    /// that, it is where half of what it has has gone, so that a connection that
    /// keeps up never comes to have no room.
    fn point(&self) -> Option<OutputMark> {
        let (messages, bytes) = self.given.since(self.gone);
        let (half, half_bytes) = (self.own / 2, AHEAD_BYTES / 2);
        if !self.opens_at(self.gone) {
            let (messages, bytes) = (
                messages.saturating_sub(half),
                bytes.saturating_sub(half_bytes),
            );
            return Some(self.gone.plus(messages, bytes));
        }
        (self.asked.is_none() && (messages >= half || bytes >= half_bytes))
            .then(|| self.gone.half_way(self.given))
    }
}

/// The memory of these messages. One enters when at most half of it is taken,
/// or when it fits: so the longest one always does in the end. The copy of a
/// retained message enters without room: a connection has `AHEAD` of them at
/// most.
#[derive(Debug, Default)]
struct MemoryRoom {
    limit: u64,
    /// The messages and their payloads are counted once they have left for their
    /// receivers.
    taken: Held,
    /// All that the connections have given back, as they last said it.
    freed: Held,
}

impl MemoryRoom {
    fn has_room(&self, bytes: u64) -> bool {
        self.has_beside(self.taken.bytes, bytes)
    }

    /// Whether `bytes` have room once only `taken` are.
    fn has_beside(&self, taken: u64, bytes: u64) -> bool {
        taken <= self.limit / 2 || taken.saturating_add(bytes) <= self.limit
    }

    fn comes_back(&mut self, held: Held) {
        let Held {
            bytes,
            messages,
            payload,
        } = &mut self.taken;
        debug_assert!(
            held.bytes <= *bytes && held.messages <= *messages && held.payload <= *payload,
            "more comes back than was taken"
        );
        *bytes = bytes.saturating_sub(held.bytes);
        *messages = messages.saturating_sub(held.messages);
        *payload = payload.saturating_sub(held.payload);
    }
}

/// The lines of an owner.
#[derive(Debug)]
pub(super) struct Lines {
    /// One for each connection whose session is in memory.
    of: SeqMap<ConnectionGeneration, MemoryLine>,
    room: MemoryRoom,
    waits: shortage::Waits,
    /// How many were lost since they were last told (`Owner::take_lines_lost`).
    lost: BTreeMap<(SessionId, DeliveryDiscardReason), u64>,
}

/// A message that leaves for its receivers: `effect` has a place for it if one
/// of them may be sent it now.
#[derive(Debug)]
struct Leaves {
    message: LiveMessage,
    targets: Vec<LineTarget>,
    from: LeavesFrom,
    effect: Option<EffectId>,
}

/// Where a message that leaves comes from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum LeavesFrom {
    /// Its publisher. No store has it.
    Publisher,
    /// A command that has stored it, for others or as a retained message.
    Command,
    /// It is a copy that has left the store. It has not been counted.
    Copy,
}

/// What a step does here.
#[derive(Debug, Default)]
pub(super) struct Step {
    lost: Vec<(SessionId, LineLoss)>,
    leaves: Option<Leaves>,
    /// A connection has got so far, and what follows has its place if there is
    /// something.
    gone: Option<(ConnectionGeneration, OutputMark, Option<EffectId>)>,
    /// The copies of the commits up to this one have left for a connection:
    /// what was held behind them follows.
    released: Option<(ConnectionGeneration, Revision, Option<EffectId>)>,
}

/// A PUBLISH whose exchange stays in this process.
#[derive(Debug)]
pub(super) struct Given {
    pub(super) opening: Opening,
    /// Its answer left in this step, or waits for its turn.
    state: SlotState,
    /// Those who get it at QoS 0, or its place in a queue for all.
    live: Option<pubsub::Live>,
    /// What it takes of the memory of the lines, if it does not wait in a queue.
    bytes: u64,
}

impl Lines {
    pub(super) fn new(max_sessions: usize) -> Self {
        Self {
            of: SeqMap::with_limit(max_sessions),
            room: MemoryRoom {
                limit: u64::MAX,
                ..MemoryRoom::default()
            },
            waits: shortage::Waits::default(),
            lost: BTreeMap::new(),
        }
    }

    /// A message of `bytes` is accepted.
    pub(super) fn enters(&mut self, bytes: u64) {
        self.room.taken.bytes = self.room.taken.bytes.saturating_add(bytes);
    }

    /// It goes to nobody.
    pub(super) fn is_refused(&mut self, bytes: u64) {
        self.room.comes_back(Held {
            bytes,
            ..Held::default()
        });
    }

    /// A message for `targets` begins to wait behind the store, or ends.
    pub(super) fn wait_behind(&mut self, targets: &[LineTarget], begins: bool) {
        for to in targets {
            if let Some(line) = self.of.get_mut(&to.connection.generation) {
                line.behind = if begins {
                    line.behind + 1
                } else {
                    line.behind.saturating_sub(1)
                };
            }
        }
    }

    /// The connections have given back `freed` since the start.
    pub(super) fn freed(&mut self, freed: Held) {
        let before = core::mem::replace(&mut self.room.freed, freed);
        self.room.comes_back(freed.since(before));
    }

    pub(super) fn know(&self, freed: Held) -> bool {
        self.room.freed == freed
    }

    /// A connection is over. If its session is in memory it ends too.
    pub(super) fn end(&mut self, generation: ConnectionGeneration) {
        self.client_leaves(generation);
        self.of.remove(&generation);
        self.waits.ends(generation);
    }

    /// The client on `generation` no longer reads: what waits for it gives its
    /// memory back at once, and nothing more comes. Its connection ends only once
    /// the messages that it sent before are taken, and one of them may wait for
    /// that memory. The line stays for what the connection has in its output.
    pub(super) fn client_leaves(&mut self, generation: ConnectionGeneration) {
        if let Some(line) = self.of.get_mut(&generation) {
            line.left = true;
            let held = line.held.drain(..).map(|(_, place)| place);
            for place in line.waiting.drain(..).chain(held) {
                self.room.comes_back(place.content.leave_exchanges());
            }
            self.waits.look();
        }
    }

    /// The line of `generation`, if its client still reads.
    fn reads(&self, generation: ConnectionGeneration) -> Option<&MemoryLine> {
        self.of.get(&generation).filter(|line| !line.left)
    }

    /// Whether the connection of one of `targets` may be sent a message now, a
    /// `copy` or another one.
    fn any_open(&self, targets: &[LineTarget], copy: bool) -> bool {
        let line = |to: &LineTarget| self.reads(to.connection.generation);
        let mut lines = targets.iter().filter_map(line);
        lines.any(|line| (copy || !line.holds) && line.opens_at(line.gone))
    }

    /// What may leave the store for `generation`, if there is `room` for what
    /// does. The memory of the lines has no say: what is held there may wait for
    /// a copy.
    pub(super) fn consumes(&self, generation: ConnectionGeneration, room: bool) -> Consumes {
        let line = self.of.get(&generation);
        let held = line.and_then(|line| line.held.front());
        Consumes {
            room: room
                && line.is_none_or(|line| {
                    !line.left && line.waiting.is_empty() && line.opens_at(line.gone)
                }),
            all: line.is_some(),
            last: held.map_or(Revision::new(u64::MAX), |&(copies, _)| copies),
        }
    }

    /// What comes for `generation` waits, behind the copies of the commit
    /// `copies` if there is one.
    pub(super) fn holds(&mut self, generation: ConnectionGeneration, copies: Option<Revision>) {
        if let Some(line) = self.of.get_mut(&generation) {
            line.holds = true;
            line.copies = copies.map_or(line.copies, |copies| line.copies.max(copies));
        }
    }

    /// Gives `content` to each of its receivers: at once, or behind those that
    /// wait for it. A receiver that has left gives its part back.
    fn gives(
        &mut self,
        content: &Arc<LiveContent>,
        targets: &[LineTarget],
        copy: bool,
    ) -> Vec<LivePlace> {
        let mut places = Vec::with_capacity(targets.len());
        for to in targets {
            let place = Place {
                content: Arc::clone(content),
                qos: to.qos,
                retain: to.retain,
                group: to.group,
            };
            let generation = to.connection.generation;
            match self.of.get_mut(&generation).filter(|line| !line.left) {
                Some(line) if line.holds && !copy => line.held.push_back((line.copies, place)),
                Some(line) if line.opens_at(line.gone) => places.push(line.give(generation, place)),
                Some(line) => line.waiting.push_back(place),
                None => self.room.comes_back(place.content.leave_exchanges()),
            }
        }
        places
    }

    /// Whether something that waits for `generation` goes, once it has got to
    /// `gone`.
    fn wakes(&self, generation: ConnectionGeneration, gone: OutputMark) -> bool {
        (self.of.get(&generation))
            .is_some_and(|line| !line.waiting.is_empty() && line.opens_at(gone))
    }

    /// The connection `generation` has got to `gone`. Returns what goes to it.
    fn has_gone(&mut self, generation: ConnectionGeneration, gone: OutputMark) -> Vec<LivePlace> {
        self.of.get_mut(&generation).map_or_else(Vec::new, |line| {
            line.gone = gone;
            line.asked = line.asked.filter(|&point| !gone.reaches(point));
            line.gives(generation)
        })
    }

    /// The copies of the commits up to `last` have left for `generation`. Returns
    /// what goes to it.
    fn releases(&mut self, generation: ConnectionGeneration, last: Revision) -> Vec<LivePlace> {
        self.of.get_mut(&generation).map_or_else(Vec::new, |line| {
            while let Some((_, place)) = line.held.pop_front_if(|(copies, _)| *copies <= last) {
                line.waiting.push_back(place);
            }
            line.holds = !line.held.is_empty() || line.copies > last;
            line.gives(generation)
        })
    }
}

impl Owner {
    /// The messages of the sessions that end with their connection take `limit`
    /// bytes at most. There is no limit until this is said.
    pub fn set_memory_lines(&mut self, limit: u64) {
        self.lines.room.limit = limit;
    }

    /// What the messages of these sessions take.
    #[must_use]
    pub const fn memory_lines_taken(&self) -> Held {
        self.lines.room.taken
    }

    /// The connection of `session` gave up `count` messages that it had been
    /// given: its client may no longer read their topics.
    pub fn lines_refused(&mut self, session: SessionId, count: u64) {
        if count != 0 {
            self.line_loses(session, REVOKED, count);
        }
    }

    /// Whether a receiver lost a message since `take_lines_lost`.
    #[inline]
    #[must_use]
    pub fn has_lines_lost(&self) -> bool {
        !self.lines.lost.is_empty()
    }

    /// Moves out the receivers that lost a message since the last call.
    #[must_use]
    pub fn take_lines_lost(&mut self) -> BTreeMap<(SessionId, DeliveryDiscardReason), u64> {
        core::mem::take(&mut self.lines.lost)
    }

    fn line_loses(&mut self, session: SessionId, reason: LineLoss, count: u64) {
        let lost = match reason {
            LineLoss::QueueFull => self.queue_drops(session),
            LineLoss::Discarded(reason) => self.lines.lost.entry((session, reason)).or_default(),
        };
        *lost = lost.saturating_add(count);
    }

    /// How many messages the client on `connection` takes at a time, if that
    /// connection runs their exchanges: its session ends with it.
    #[must_use]
    pub fn runs_exchanges(&self, connection: ConnectionGeneration) -> Option<u16> {
        self.lines.of.get(&connection)?;
        let at = self.pubsub.connection(connection)?;
        Some(self.pubsub.connections.as_slice()[at].receive_maximum)
    }

    /// `session` has just been opened in memory on `generation`.
    pub(super) fn begin_line(&mut self, session: SessionId, generation: ConnectionGeneration) {
        let Some(&index) = self.session_by_id.get(&session) else {
            return;
        };
        let maximum_packet_size = self.pubsub.connection(generation).map_or(u32::MAX, |at| {
            self.pubsub.connections.as_slice()[at].maximum_packet_size
        });
        let most = self.queue_cap(index).unwrap_or(u32::MAX);
        let line = MemoryLine {
            session,
            given: OutputMark::default(),
            gone: OutputMark::default(),
            asked: None,
            waiting: VecDeque::new(),
            held: VecDeque::new(),
            holds: false,
            copies: Revision::new(0),
            read: Revision::new(0),
            behind: 0,
            most: most as usize,
            own: (most / 2).clamp(1, u32::from(AHEAD)) as u16,
            maximum_packet_size: maximum_packet_size as usize,
            left: self.pubsub.connections.leaves(generation),
        };
        self.lines.of.insert(generation, line);
    }

    /// How many messages wait for the client on `generation`, whose session is in
    /// memory, and how many may, if there is a bound. None without a line.
    pub(super) fn line_fill(&self, generation: ConnectionGeneration) -> Option<(u32, Option<u32>)> {
        let line = self.lines.of.get(&generation)?;
        let [held, most] =
            [line.count(), line.most].map(|of| u32::try_from(of).unwrap_or(u32::MAX));
        Some((held, (most != u32::MAX).then_some(most)))
    }

    /// `session`, in memory, loses the message that its group had for it: as many
    /// wait for it as may.
    pub(super) fn lose_for_group(draft: &mut Draft, session: SessionId) {
        lose(draft, session, LineLoss::QueueFull);
    }

    /// Takes out of `selected` the receivers at QoS 1 and 2 whose session is in
    /// memory. One whose client has left loses the message with its session.
    /// One that has too many, or too short a Maximum Packet Size, loses it too.
    pub(super) fn take_lines(
        &self,
        selected: &mut routing::Selection,
        retain: bool,
        (topic, payload, expires, properties): Message<'_>,
        draft: &mut Draft,
    ) -> Vec<LineTarget> {
        let mut targets = Vec::new();
        let size = |to: &routing::Selected| {
            let properties = properties.wire_len_of(to.session, to.group);
            pubsub::publish_packet_size(topic.len(), payload.len(), true, expires, properties)
        };
        selected.retain(|target| {
            let session = target.session;
            if target.qos == Qos::AtMostOnce {
                return true;
            }
            let Some((_, row)) = self.chosen(target).filter(|(_, row)| row.in_memory) else {
                return true;
            };
            let line = |generation| Some((generation, self.lines.reads(generation)?));
            let Some((generation, line)) = row.connection.and_then(line) else {
                return false;
            };
            if size(target).is_none_or(|size| size > line.maximum_packet_size) {
                let reason = DeliveryDiscardReason::PacketTooLarge;
                lose(draft, session, LineLoss::Discarded(reason));
            } else if line.is_full_with(copies_of(&targets, session)) {
                lose(draft, session, LineLoss::QueueFull);
            } else {
                targets.push(LineTarget {
                    connection: ConnectionKey {
                        session,
                        generation,
                    },
                    qos: target.qos,
                    retain: retain && target.rap,
                    group: target.group,
                });
            }
            false
        });
        targets
    }

    /// `message` leaves for `targets`: an effect takes it to those that may be
    /// sent it now.
    pub(super) fn plan_leave(
        &self,
        message: LiveMessage,
        targets: Vec<LineTarget>,
        from: LeavesFrom,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        let effect = if self.lines.any_open(&targets, from == LeavesFrom::Copy) {
            Some(draft.reserve()?)
        } else {
            None
        };
        draft.lines.get_or_insert_default().leaves = Some(Leaves {
            message,
            targets,
            from,
            effect,
        });
        Ok(())
    }

    /// The copy `d` has left the store, by `operation`, for `connection`.
    pub(super) fn plan_leave_copy(
        &self,
        d: &pubsub::Delivery,
        (topic, payload): (&SharedBytes, &SharedBytes),
        operation: OperationId,
        connection: ConnectionKey,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        let size = pubsub::publish_packet_size(
            topic.len(),
            payload.len(),
            true,
            d.expiry().is_some(),
            (d.properties.as_deref()).map_or(0, PublishProperties::wire_len),
        );
        let line = self.lines.of.get(&connection.generation);
        if line.is_none_or(|line| size.is_none_or(|size| size > line.maximum_packet_size)) {
            let reason = DeliveryDiscardReason::PacketTooLarge;
            lose(draft, d.target, LineLoss::Discarded(reason));
            return Ok(());
        }
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin: LiveOrigin::Copy {
                consumed: operation,
            },
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: d.expiry(),
            // Its identifiers are among them.
            properties: CopyProperties {
                message: d.properties.clone(),
                ..CopyProperties::default()
            },
        };
        let target = LineTarget {
            connection,
            qos: d.qos,
            retain: d.retain,
            group: None,
        };
        self.plan_leave(message, alloc::vec![target], LeavesFrom::Copy, draft)
    }

    /// The commit up to which the copies made for `session` have left for its
    /// connection, if something is held behind no other.
    pub(super) fn held_goes(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
    ) -> Option<Revision> {
        let line = self.lines.of.get(&generation)?;
        if !line.holds || self.pubsub.connections.suback_owed(generation) {
            return None;
        }
        let first = (self.pubsub).next_send(session, generation, self.message_now, true);
        let last = first.map_or(line.read, |(_, copy)| {
            line.read.min(before(copy.cursor().order_rev))
        });
        let held = line.held.front().map_or(line.copies, |&(copies, _)| copies);
        (held <= last).then_some(last)
    }

    /// What was held goes on, before the next copy leaves the store.
    pub(super) fn plan_held(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Option<Change>, Stop> {
        let Some(last) = self.held_goes(session, generation) else {
            return Ok(None);
        };
        let goes = (self.lines.of.get(&generation))
            .is_some_and(|line| !line.held.is_empty() && line.opens_at(line.gone));
        let effect = if goes { Some(draft.reserve()?) } else { None };
        draft.lines.get_or_insert_default().released = Some((generation, last, effect));
        Ok(Some(Change::Lines))
    }

    /// A page of the copies made for `session` is in memory. It showed all those
    /// of the commits before `frontier` that the store had at `read`, or those up
    /// to `more`.
    pub(super) fn copies_read(
        &mut self,
        session: SessionId,
        generation: ConnectionGeneration,
        (read, frontier, more): (Revision, Option<Revision>, Option<WorkCursor>),
    ) {
        let Some(line) = self.lines.of.get_mut(&generation) else {
            return;
        };
        // Others of the commit where it ends may follow.
        let ends = [frontier, more.map(|more| more.order_rev)];
        let ends = ends.into_iter().flatten().map(before);
        line.read = line.read.max(ends.fold(read, Ord::min));
        if self.held_goes(session, generation).is_some() {
            self.push_ready_target_once(session);
        }
    }

    /// A PUBLISH of the session at `session` that nothing asks the store for:
    /// its receivers get it from memory, `lines` at QoS 1 and 2 and `connected`
    /// at QoS 0, behind an earlier message of its topic that still waits for the
    /// store. It is answered at once, in the order of its connection.
    pub(super) fn plan_given(
        &self,
        session: usize,
        publish_origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        matched: usize,
        (lines, connected, properties): (Vec<LineTarget>, Vec<LiveQos0Target>, CopyProperties),
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let InboundPacket::Publish {
            qos,
            topic,
            packet_id: Some(packet_id),
            payload,
            expiry,
            ..
        } = packet
        else {
            return Err(IMPOSSIBLE);
        };
        let unmatched = matched == 0;
        let source = &self.sessions.as_slice()[session];
        let (generation, ingress_order) = publish_origin;
        let publisher = ConnectionKey {
            session: source.id,
            generation,
        };
        let exchange = ExchangeId {
            session: source.id,
            generation: draw(&mut draft.counters.generation, next_generation)?,
        };
        let publication = PublicationId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(
                &mut draft.counters.publication,
                PublicationSeq::checked_next,
            )?,
        );
        let packet_id = *packet_id;
        let frame = if *qos == Qos::AtLeastOnce {
            let reason = if unmatched {
                PubackReason::NoMatchingSubscribers
            } else {
                PubackReason::Success
            };
            OutboundFrame::Puback { packet_id, reason }
        } else {
            let reason = AckReason::Success;
            OutboundFrame::Pubrec { packet_id, reason }
        };
        let state = if self.answer_owed_before(source.id, ingress_order) {
            SlotState::AnswerHeld {
                frame,
                resent: false,
            }
        } else {
            let effect = draft.publish_frame(publisher, frame, Some(ingress_order))?;
            (Next::after(&frame, Some((effect, publisher))).state()).ok_or(IMPOSSIBLE)?
        };
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin: qos0_queue::origin(publisher, ingress_order),
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: *expiry,
            properties,
        };
        let mut bytes = 0;
        let live = if lines.is_empty() && connected.is_empty() {
            None
        } else if self.waits_in_queue(&source.client_id, topic, false) {
            let batch = LiveQos0Batch {
                message,
                targets: connected,
            };
            let ahead = (Vec::new(), None);
            let waits = self.plan_queue_wait(&source.client_id, (batch, lines), ahead, draft)?;
            Some(pubsub::Live::Behind(alloc::boxed::Box::new(waits)))
        } else {
            let count = connected.len();
            let rest = if lines.is_empty() {
                Some(message)
            } else {
                bytes = message.bytes(lines.len());
                let rest = (count > 0).then(|| message.clone());
                self.plan_leave(message, lines, LeavesFrom::Publisher, draft)?;
                rest
            };
            match rest {
                Some(message) => self.plan_live(message, connected.into_iter(), count, draft)?,
                None => None,
            }
        };
        Ok(Change::Given(alloc::boxed::Box::new(Given {
            opening: Opening {
                packet_id,
                exchange,
                publication,
                qos: *qos,
                publish_origin,
                unmatched,
                retain: false,
            },
            state,
            live,
            bytes,
        })))
    }

    pub(super) fn apply_given(
        &mut self,
        given: Given,
        digest: Option<MessageDigest>,
    ) -> Result<(), CoreFault> {
        let opening = given.opening;
        self.slots
            .replaces(opening.exchange.session, opening.packet_id)?;
        self.slots.open(exchange::KEPT, |lease| {
            Slot::given(opening, given.state, digest, lease)
        })?;
        self.lines.enters(given.bytes);
        self.apply_live(given.live)?;
        Ok(())
    }

    pub(super) fn apply_lines(&mut self, step: Step, draft: &mut Draft) -> Result<(), CoreFault> {
        for (session, reason) in step.lost {
            self.line_loses(session, reason, 1);
        }
        if let Some(leaves) = step.leaves {
            self.apply_leave(leaves, draft)?;
        }
        if let Some((generation, gone, effect)) = step.gone {
            fill(draft, effect, self.lines.has_gone(generation, gone))?;
            // A copy may have waited for this.
            if let Some(line) = self.lines.of.get(&generation).filter(|line| line.holds) {
                self.push_ready_target_once(line.session);
            }
        }
        if let Some((generation, last, effect)) = step.released {
            fill(draft, effect, self.lines.releases(generation, last))?;
        }
        Ok(())
    }

    /// The rights may have changed since the receivers were chosen.
    fn apply_leave(&mut self, leaves: Leaves, draft: &mut Draft) -> Result<(), CoreFault> {
        let Leaves {
            message,
            mut targets,
            from,
            effect,
        } = leaves;
        if from == LeavesFrom::Copy {
            self.lines.enters(message.bytes(targets.len()));
        }
        let judged = message.access_revision == self.access_revision();
        let content = Arc::new(LiveContent::of_exchanges(
            message,
            from == LeavesFrom::Command,
        ));
        self.lines.room.taken += content.once(0);
        if !judged {
            targets.retain(|to| {
                let session = to.connection.session;
                let reads = self.may_read(session, content.message().topic.as_slice());
                if !reads {
                    let part = Arc::clone(&content).leave_exchanges();
                    self.lines.room.comes_back(part);
                    self.line_loses(session, REVOKED, 1);
                }
                reads
            });
        }
        let places = self
            .lines
            .gives(&content, &targets, from == LeavesFrom::Copy);
        // The content was counted with its receivers. It comes back with the
        // last of them, or here if there is none left.
        if let Some(alone) = Arc::into_inner(content) {
            let payload = alone.message().payload.len() as u64;
            self.lines.room.comes_back(alone.once(payload));
        }
        fill(draft, effect, places)
    }

    /// The connection has got to `gone`, the point that it was asked for: what
    /// waits follows.
    pub(super) fn plan_exchanges_gone(
        &self,
        connection: ConnectionKey,
        gone: OutputMark,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let generation = connection.generation;
        let effect = if self.lines.wakes(generation, gone) {
            Some(draft.reserve()?)
        } else {
            None
        };
        draft.lines.get_or_insert_default().gone = Some((generation, gone, effect));
        Ok(Change::Lines)
    }

    /// The rights to read have changed: what waits for a client that has lost
    /// the right to its topic goes to nobody. What its connection was given is
    /// judged there, in the same turn.
    pub(super) fn judge_lines(&mut self) {
        self.lines.waits.look();
        for index in 0..self.sessions.as_slice().len() {
            let row = &self.sessions.as_slice()[index];
            let (session, Some(generation)) = (row.id, row.connection) else {
                continue;
            };
            let Some(line) = self.lines.of.get_mut(&generation) else {
                continue;
            };
            let waiting = core::mem::take(&mut line.waiting).into_iter();
            let held = core::mem::take(&mut line.held).into_iter();
            let waiting = waiting.filter_map(|place| self.judged(session, place));
            let waiting = waiting.collect();
            let held = held.filter_map(|(copies, place)| {
                let place = self.judged(session, place)?;
                Some((copies, place))
            });
            let held = held.collect();
            if let Some(line) = self.lines.of.get_mut(&generation) {
                (line.waiting, line.held) = (waiting, held);
            }
        }
    }

    /// `place`, if the client of `session` may still read its topic.
    fn judged(&mut self, session: SessionId, place: Place) -> Option<Place> {
        if self.may_read(session, place.content.message().topic.as_slice()) {
            return Some(place);
        }
        self.lines.room.comes_back(place.content.leave_exchanges());
        self.line_loses(session, REVOKED, 1);
        None
    }
}

/// The commit before `revision`.
fn before(revision: Revision) -> Revision {
    Revision::new(revision.get().saturating_sub(1))
}

#[cfg(test)]
impl Owner {
    /// The client on `generation` has `count` messages that wait for it.
    pub(super) fn fill_line(&mut self, generation: ConnectionGeneration, count: u32) {
        let line = self.lines.of.get_mut(&generation).expect("a line");
        line.behind = count as usize;
    }
}

/// How many copies `session` has at the end of `targets`: those of a session are
/// together.
fn copies_of(targets: &[LineTarget], session: SessionId) -> usize {
    let last = targets.iter().rev();
    last.take_while(|to| to.connection.session == session)
        .count()
}

/// The plan of `draft` gives `session` nothing.
fn lose(draft: &mut Draft, session: SessionId, reason: LineLoss) {
    let step = draft.lines.get_or_insert_default();
    step.lost.push((session, reason));
}

/// Writes `places` in the place that the plan reserved for `effect`.
fn fill(
    draft: &mut Draft,
    effect: Option<EffectId>,
    places: Vec<LivePlace>,
) -> Result<(), CoreFault> {
    let Some(effect) = effect else {
        return if places.is_empty() {
            Ok(())
        } else {
            Err(CoreFault::StalePlan)
        };
    };
    let reserved = draft.effects.items[..draft.effects.count]
        .iter_mut()
        .find(|place| place.is_none())
        .ok_or(CoreFault::StalePlan)?;
    *reserved = Some(OwnedEffect::new(effect, Effect::GiveLive { places }));
    Ok(())
}
