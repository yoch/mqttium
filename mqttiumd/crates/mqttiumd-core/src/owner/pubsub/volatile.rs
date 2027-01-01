//! The live messages at QoS 0 on their way to the clients that are connected: those
//! that wait, the lane of each connection, and what they count in memory.
use super::*;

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
pub(in crate::owner) type LaneMarks = (ConnectionGeneration, OutputMark, OutputMark, bool);

#[derive(Debug)]
pub(in crate::owner) struct VolatileQueue {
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
    pub(super) fn new(capacity: usize, max_sessions: usize) -> Self {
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

    /// Whether a lane is to be served.
    pub(in crate::owner) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// Those lost that are told first, and whether others were.
    pub(in crate::owner) fn first_lost(&self) -> Option<(&Lost, bool)> {
        self.lost.front().map(|lost| (lost, self.lost.len() > 1))
    }

    pub(in crate::owner) fn first_lost_is_told(&mut self) {
        self.lost.pop_front();
    }

    /// The oldest that waits in the lane of `generation`.
    pub(in crate::owner) fn oldest_parked(
        &self,
        generation: ConnectionGeneration,
    ) -> Option<&Volatile> {
        self.lanes.get(&generation)?.parked.front()
    }

    /// Whether one of those that wait has an expiry.
    pub(in crate::owner) fn has_expiring(&self) -> bool {
        self.expiring_count > 0
    }

    /// The lane of `generation` has asked its output for `nearer`.
    pub(in crate::owner) fn asks_nearer(
        &mut self,
        generation: ConnectionGeneration,
        nearer: Option<OutputMark>,
    ) -> Result<(), CoreFault> {
        self.lane(generation)?.asked = nearer;
        Ok(())
    }

    /// Those that wait.
    pub(in crate::owner) fn len(&self) -> usize {
        self.pending.len() + self.parked_len
    }

    pub(in crate::owner) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Of the `count` receivers of one more message, how many the queue has
    /// room for within `limit` bytes: its `payload` once and a `part` each.
    /// With no message in memory, it takes one whatever it counts: nothing that
    /// leaves would ever make room for a message longer than the limit.
    pub(super) fn room(&self, count: usize, payload: u64, part: u64, limit: u64) -> usize {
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
    pub(super) fn freed(&mut self, freed: Freed) {
        let before = core::mem::replace(&mut self.freed, freed);
        let left = |bytes: u64, now: u64, before| bytes.saturating_sub(now.wrapping_sub(before));
        self.bytes = left(self.bytes, freed.memory, before.memory);
        self.writing = left(self.writing, freed.writing, before.writing);
    }

    /// What the connections may still have in flight beyond `QOS0_BYTES` each:
    /// half of `limit` for them all, so that the other half stays for what
    /// waits, which gives way. One gets no more than what it leaves: a quarter
    /// if it is alone.
    pub(super) fn free(&self, limit: u64) -> u64 {
        (limit / 2).saturating_sub(self.writing)
    }

    /// Whether `places` more deliveries of `bytes` have room.
    pub(super) fn fits(&self, places: usize, bytes: u64, limit: u64) -> bool {
        self.len().saturating_add(places) <= self.capacity
            && self.taken_bytes().saturating_add(bytes) <= limit
    }

    /// What a message of `payload`, with a part of `part` for each of `count`
    /// receivers, may ask the others to leave: half of the queue, or its place
    /// for one receiver if that is more.
    pub(super) fn asked(&self, count: usize, payload: u64, part: u64, limit: u64) -> (usize, u64) {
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
    pub(super) fn give_way(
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
                origin: Qos0Origin::Live(origin),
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
    /// one record for each waits. It names the session while it is one session's.
    pub(in crate::owner) fn lose(&mut self, lost: Lost) {
        let mut waiting = self.lost.iter_mut();
        if let Some(first) = waiting.find(|first| first.reason == lost.reason) {
            if first.target != lost.target {
                first.target = None;
            }
            first.receivers = first.receivers.saturating_add(lost.receivers);
        } else {
            self.lost.push_back(lost);
        }
    }

    /// What `places` more deliveries of `bytes` lack, with a sixteenth more so
    /// that the next message does not ask again.
    pub(super) fn lack(&self, places: usize, bytes: u64, limit: u64) -> Room {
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
    pub(super) fn holders(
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
    pub(in crate::owner) fn admit(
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
    pub(super) fn looks(&self, generation: ConnectionGeneration) -> bool {
        (self.lanes.get(&generation)).is_none_or(|lane| !lane.held && lane.asked.is_none())
    }

    pub(super) fn front_pending(&self) -> Option<&Volatile> {
        self.pending.front()
    }

    pub(super) fn has_more_pending(&self) -> bool {
        self.pending.len() > 1
    }

    pub(super) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Whether a continuation has nothing to serve here.
    pub(in crate::owner) fn is_served(&self) -> bool {
        self.lost.is_empty() && self.ready.is_empty() && !self.has_pending()
    }

    /// Whether a message of `generation` may leave without waiting. What it was
    /// given since its output last answered may have left already: one that
    /// nothing waits for has the window of a client at rest.
    pub(super) fn open(&self, generation: ConnectionGeneration) -> bool {
        (self.lanes.get(&generation)).is_none_or(|lane| !lane.held && lane.parked.is_empty())
            && (self.sent.get(&generation)).is_none_or(|sent| sent.has_window(QOS0_BYTES))
    }

    /// The bytes that `lane` may have in flight now.
    fn window(&self, lane: &Lane, limit: u64) -> u64 {
        lane.grown.min(self.free(limit)).max(QOS0_BYTES)
    }

    /// The point of its output that the lane of `generation` waits for before
    /// its oldest delivery leaves, or None if its window takes it now.
    pub(super) fn awaits(
        &self,
        generation: ConnectionGeneration,
        limit: u64,
    ) -> Option<OutputMark> {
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
    pub(super) fn presses(
        &self,
        generation: ConnectionGeneration,
        limit: u64,
    ) -> Option<OutputMark> {
        let (lane, sent) = (self.lanes.get(&generation)?, self.sent.get(&generation)?);
        let asked = (lane.asked).filter(|_| lane.parked.len() + 1 == QOS0_PRESSED)?;
        let point = sent.first_place(self.window(lane, limit));
        asked.reaches(point).then_some(point)
    }

    /// What the lane of `generation` asks of its output once it has nothing that
    /// waits, `bytes` given with that and the output at `gone`: to say when all
    /// has left, if it may have more in flight than a client at rest. Else a
    /// client that stops later would keep that much.
    pub(super) fn rests_at(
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
    pub(super) fn hold(&mut self, generation: ConnectionGeneration) {
        if let Ok(lane) = self.lane(generation) {
            lane.held = true;
            if core::mem::take(&mut lane.ready) {
                self.ready.retain(|ready| *ready != generation);
            }
        }
    }

    /// Whether the lane of `generation` joins those to serve once what it waits
    /// for is out of the way: its hold, its output, or both.
    pub(super) fn wakes(&self, generation: ConnectionGeneration, held: bool) -> bool {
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
    pub(super) fn release(&mut self, generation: ConnectionGeneration) {
        if let Some(lane) = self.lanes.get_mut(&generation) {
            lane.held = false;
        }
        self.settle(generation);
    }

    /// The connection of `generation` has ended. Its output is over: what waits
    /// is dropped, with no answer to wait for.
    pub(super) fn end(&mut self, generation: ConnectionGeneration) {
        self.sent.remove(&generation);
        if let Some(lane) = self.lanes.get_mut(&generation) {
            (lane.held, lane.asked, lane.grown) = (false, None, 0);
        }
        self.settle(generation);
    }

    /// The lane served next has asked its output for `point` (`awaits`).
    pub(super) fn ask(&mut self, point: OutputMark) -> Result<(), CoreFault> {
        let generation = self.ready.pop_front().ok_or(CoreFault::StalePlan)?;
        let lane = self.lanes.get_mut(&generation);
        let lane = lane.ok_or(CoreFault::StalePlan)?;
        (lane.ready, lane.asked) = (false, Some(point));
        Ok(())
    }

    /// The output of `generation` has got to `gone`. `waited`: it was not at
    /// the point that the lane asked for yet when it did.
    pub(super) fn output_gone(
        &mut self,
        generation: ConnectionGeneration,
        gone: OutputMark,
        waited: bool,
    ) {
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
    pub(super) fn refused(&mut self, generation: ConnectionGeneration, bytes: u64) {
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
    pub(super) fn parked(&self, generation: ConnectionGeneration) -> usize {
        self.lanes
            .get(&generation)
            .map_or(0, |lane| lane.parked.len())
    }

    /// The lane to serve next and its oldest waiting delivery.
    pub(super) fn front_ready(&self) -> Option<(ConnectionGeneration, &Volatile)> {
        let generation = *self.ready.front()?;
        let item = self.lanes.get(&generation)?.parked.front()?;
        Some((generation, item))
    }

    pub(super) fn other_ready(&self) -> bool {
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
    pub(super) fn give_whole(
        &mut self,
        connection: ConnectionKey,
        bytes: u64,
    ) -> Result<(), CoreFault> {
        self.bytes = self.bytes.checked_add(bytes).ok_or(CoreFault::StalePlan)?;
        self.writing = self.writing.saturating_add(bytes);
        self.adds(connection, bytes - RECEIVER_BYTES);
        Ok(())
    }

    pub(super) fn give_front_pending(&mut self) -> Result<(), CoreFault> {
        let item = self.pending.pop_front().ok_or(CoreFault::StalePlan)?;
        self.give(&item)
    }

    pub(super) fn drop_front_pending(&mut self) -> Result<(), CoreFault> {
        let item = self.pending.pop_front().ok_or(CoreFault::StalePlan)?;
        self.forget(item);
        Ok(())
    }

    /// The oldest pending delivery waits behind the window of its
    /// connection.
    pub(super) fn park_front_pending(&mut self) -> Result<(), CoreFault> {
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
    pub(super) fn drop_oldest(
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
    pub(super) fn serve_ready(&mut self, sent: bool) -> Result<(), CoreFault> {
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

/// Used by the tests only.
#[cfg(test)]
impl VolatileQueue {
    pub(in crate::owner) fn to_vec(
        &self,
    ) -> (alloc::vec::Vec<LaneMarks>, alloc::vec::Vec<Volatile>) {
        let marks = self.sent.iter().map(|(generation, sent)| {
            let lane = self.lanes.get(generation);
            let asked = lane.is_some_and(|lane| lane.asked.is_some());
            (*generation, sent.given, sent.gone, asked)
        });
        let marks = marks.collect();
        let mut queued = alloc::vec::Vec::with_capacity(self.parked_len + self.pending.len());
        queued.extend(
            self.lanes
                .values()
                .flat_map(|lane| lane.parked.iter().cloned()),
        );
        queued.extend(self.pending.iter().cloned());
        (marks, queued)
    }

    /// What its messages count.
    pub(in crate::owner) fn counted(&self) -> u64 {
        self.taken_bytes()
    }
}

#[cfg(test)]
mod tests;
