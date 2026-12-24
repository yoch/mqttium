//! The order of what one client publishes on one topic, for the receivers
//! that get it at QoS 0 (`models/qos0-queue`).
//!
//! A message published at QoS 1 or 2, or a Will, goes to them from memory, as
//! one published at QoS 0 does, once its commit is known. Until then it has its
//! place in the queue of its client and topic, and what this client publishes
//! there at QoS 0 waits behind it. A queue lasts as long as there is a message
//! in it. Without one, a message at QoS 0 leaves at once.
//!
//! A receiver has its copy here if it is connected in the step that gives the
//! message to the store (`Owner::take_connected`), and a row there if it is
//! not. The copy belongs to the connection of that step, and ends with it.
//!
//! What waits counts in the room of the messages being accepted: a message at
//! QoS 1 or 2 by the lease of its exchange until its answer comes, and by the
//! same number afterwards, if an earlier one still keeps it here; one at QoS 0
//! as it does in its lane (`LiveMessage::bytes`). Without room the oldest one at
//! QoS 0 gives way, in the queue that holds the most of them. A Will has no
//! exchange: it counts from its answer on, as one at QoS 0. There is one at
//! most before its answer.
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BinaryHeap, VecDeque};
use alloc::vec::Vec;

use super::pubsub::{LiveMessage, Lost};
use super::*;
use crate::contract::pubsub::{Qos0DropReason, Qos0Origin, VolatilePublicationId};

/// Whose messages a queue keeps in order.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) struct Source {
    client_id: SharedBytes,
    topic: SharedBytes,
}

impl Source {
    fn new(client_id: &SharedBytes, topic: &SharedBytes) -> Self {
        Self {
            client_id: client_id.clone(),
            topic: topic.clone(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    /// A command, whose answer is not known.
    Submitted(OperationId),
    /// Published at QoS 1 or 2, and committed.
    Committed,
    /// Published at QoS 0, or the Will of its client.
    Live,
}

/// A message and its connected receivers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Entry {
    batch: DelegatedQos0Batch,
    state: State,
    /// What the message counts, for a command from its answer on. For one at
    /// QoS 1 or 2 it is what its lease held, which it returns then.
    bytes: u64,
    /// Its place among those of its queue, which it gives.
    place: u64,
}

impl Entry {
    fn new(batch: DelegatedQos0Batch, state: State, bytes: u64) -> Self {
        Self {
            batch,
            state,
            bytes,
            place: 0,
        }
    }

    fn leaves(&self) -> bool {
        !matches!(self.state, State::Submitted(_))
    }
}

#[derive(Debug, Default)]
struct Queue {
    entries: VecDeque<Entry>,
    /// The place of the next one.
    next: u64,
    /// What those at QoS 0 count, but for the first: it is leaving.
    waiting: u64,
}

/// A queue whose oldest messages at QoS 0 give way. Those that stay before the
/// next one are put aside once, however many go.
struct Giving<'a> {
    queue: &'a mut Queue,
    stay: Vec<Entry>,
}

impl Giving<'_> {
    /// The oldest message that may give way, which is then the first here. The
    /// first of the queue is leaving.
    fn oldest(&mut self) -> Option<&Entry> {
        while let Some(first) = self.queue.entries.front()
            && (self.stay.is_empty() || first.state != State::Live)
        {
            self.stay.extend(self.queue.entries.pop_front());
        }
        self.queue.entries.front()
    }
}

impl Drop for Giving<'_> {
    fn drop(&mut self) {
        while let Some(entry) = self.stay.pop() {
            self.queue.entries.push_front(entry);
        }
    }
}

/// The queues of an owner.
#[derive(Debug)]
pub(super) struct Qos0Queues {
    queues: BTreeMap<Source, Queue>,
    /// Where the message of each command without an answer is.
    submitted: SegmentedMap<OperationId, (Source, u64)>,
    /// The queues whose first message can leave, in the order they became so.
    ready: VecDeque<Source>,
    /// What all the messages count here.
    taken: u64,
    /// The part of it that may give way (`Queue::waiting`).
    waiting: u64,
}

impl Qos0Queues {
    pub(super) fn new(max_exchanges: usize) -> Self {
        Self {
            queues: BTreeMap::new(),
            // One for each exchange, and the Will.
            submitted: SegmentedMap::with_limit(max_exchanges + 1),
            ready: VecDeque::new(),
            taken: 0,
            waiting: 0,
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.queues.is_empty()
    }

    #[cold]
    fn has(&self, client_id: &SharedBytes, topic: &SharedBytes) -> bool {
        self.queues.contains_key(&Source::new(client_id, topic))
    }

    /// Whether a message can leave.
    pub(super) fn is_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The next message that leaves.
    fn first(&self) -> Option<&DelegatedQos0Batch> {
        let queue = self.queues.get(self.ready.front()?)?;
        queue.entries.front().map(|entry| &entry.batch)
    }

    /// Whether another one can leave after it.
    fn more(&self) -> bool {
        let second = (self.ready.front())
            .and_then(|source| self.queues.get(source))
            .and_then(|queue| queue.entries.get(1));
        self.ready.len() > 1 || second.is_some_and(Entry::leaves)
    }

    fn enter(&mut self, source: Source, mut entry: Entry) {
        let queue = self.queues.entry(source.clone()).or_default();
        entry.place = queue.next;
        queue.next += 1;
        if let State::Submitted(operation) = entry.state {
            self.submitted.insert(operation, (source, entry.place));
        } else {
            self.taken += entry.bytes;
            self.waiting += entry.bytes;
            queue.waiting += entry.bytes;
        }
        queue.entries.push_back(entry);
    }

    /// Where the message of `operation` is.
    fn find(&self, operation: OperationId) -> Option<(&Source, &Queue, usize)> {
        let (source, place) = self.submitted.get(&operation)?;
        let queue = self.queues.get(source)?;
        let at = queue
            .entries
            .binary_search_by_key(place, |entry| entry.place);
        Some((source, queue, at.ok()?))
    }

    /// Whether the answer to `operation` lets a message leave.
    fn wakes(&self, operation: OperationId, committed: bool) -> bool {
        self.find(operation).is_some_and(|(_, queue, at)| {
            at == 0 && (committed || queue.entries.get(1).is_some_and(Entry::leaves))
        })
    }

    /// The answer to `operation` is known: what its message is from now on, or
    /// nothing if nobody gets it.
    fn answer(&mut self, operation: OperationId, becomes: Option<State>) {
        let Some((source, _, at)) = self.find(operation) else {
            return;
        };
        let source = source.clone();
        self.submitted.remove(&operation);
        let Some(queue) = self.queues.get_mut(&source) else {
            return;
        };
        if let Some(state) = becomes {
            let entry = &mut queue.entries[at];
            entry.state = state;
            self.taken += entry.bytes;
            if state == State::Live {
                self.waiting += entry.bytes;
                queue.waiting += entry.bytes;
            }
        } else {
            queue.entries.remove(at);
        }
        if at == 0 {
            self.first_changed(source);
        }
    }

    /// The queue of `source` has another first message, or none.
    fn first_changed(&mut self, source: Source) {
        let Some(queue) = self.queues.get_mut(&source) else {
            return;
        };
        let Some(first) = queue.entries.front() else {
            self.queues.remove(&source);
            return;
        };
        if first.state == State::Live {
            let bytes = first.bytes;
            queue.waiting -= bytes;
            self.waiting -= bytes;
        }
        if first.leaves() {
            self.ready.push_back(source);
        }
    }

    /// The message that `first` named leaves.
    pub(super) fn leave(&mut self) {
        let Some(source) = self.ready.pop_front() else {
            return;
        };
        if let Some(queue) = self.queues.get_mut(&source)
            && let Some(entry) = queue.entries.pop_front()
        {
            self.taken -= entry.bytes;
        }
        self.first_changed(source);
    }

    /// The messages count more than `room`: some at QoS 0 leave, the oldest of
    /// the queue that holds the most first. As in the lanes
    /// (`VolatileQueue::give_way`), up to a sixteenth of the room goes with
    /// them, so that the next message does not ask again. Returns the origin of
    /// the first, and how many receivers lose one.
    fn give_way(&mut self, room: u64) -> Option<(Qos0Origin, u32)> {
        if self.taken <= room {
            return None;
        }
        let more = room / 16;
        let mut queues: Vec<_> = (self.queues.values_mut())
            .filter(|queue| queue.waiting > 0)
            .map(|queue| Giving {
                queue,
                stay: Vec::new(),
            })
            .collect();
        let mut most: BinaryHeap<_> = (queues.iter().enumerate())
            .map(|(index, giving)| (giving.queue.waiting, index))
            .collect();
        let mut lost: Option<(Qos0Origin, u32)> = None;
        while let Some((_, index)) = most.pop() {
            let giving = &mut queues[index];
            let Some(bytes) = giving.oldest().map(|entry| entry.bytes) else {
                continue;
            };
            if self.taken <= room && (bytes > more || self.taken <= room - more) {
                break;
            }
            let queue = &mut *giving.queue;
            if let Some(entry) = queue.entries.pop_front() {
                let receivers = pubsub::number(entry.batch.targets.len());
                let (_, count) = lost.get_or_insert((entry.batch.message.origin, 0));
                *count = count.saturating_add(receivers);
            }
            queue.waiting -= bytes;
            self.waiting -= bytes;
            self.taken -= bytes;
            if queue.waiting > 0 {
                most.push((queue.waiting, index));
            }
        }
        lost
    }

    #[cfg(test)]
    pub(super) fn to_vec(&self) -> Vec<(Source, Vec<Entry>)> {
        (self.queues.iter())
            .map(|(source, queue)| (source.clone(), queue.entries.iter().cloned().collect()))
            .collect()
    }
}

/// A message at QoS 0 that takes its place in a queue.
#[derive(Debug)]
pub(super) struct Behind {
    source: Source,
    entry: Entry,
    /// Tells what is lost for want of room.
    continuation: Option<ContinuationId>,
}

impl Behind {
    pub(super) fn batch(&self) -> &DelegatedQos0Batch {
        &self.entry.batch
    }
}

/// The answer to the command of a message.
#[derive(Clone, Copy, Debug)]
struct Answered {
    /// The message is a Will.
    will: bool,
    operation: OperationId,
    committed: bool,
}

/// What a command, or its answer, does to the queues.
#[derive(Debug, Default)]
pub(super) struct Step {
    enters: Option<(Source, Entry)>,
    answered: Option<Answered>,
    /// Serves what can leave, and tells what is lost.
    continuation: Option<ContinuationId>,
}

impl Owner {
    /// The room of the messages being accepted that no exchange holds.
    fn accepting_room(&self) -> u64 {
        let account = self.leases.account();
        (account.limit().bytes.get()).saturating_sub(account.used().bytes.get())
    }

    /// What it leaves to a message once all that may give way has.
    fn most_room(&self) -> u64 {
        let queues = &self.qos0_queues;
        self.accepting_room()
            .saturating_sub(queues.taken - queues.waiting)
    }

    /// Takes out of `selected` the receivers that get the message at QoS 0 and
    /// are connected: they get a copy of it, and the others a row.
    pub(super) fn take_connected(
        &self,
        selected: &mut routing::Selection,
        retain: bool,
    ) -> Vec<DelegatedQos0Target> {
        let mut connected = Vec::new();
        if selected.iter().all(|target| target.qos != Qos::AtMostOnce) {
            return connected;
        }
        selected.retain(|target| {
            if target.qos != Qos::AtMostOnce {
                return true;
            }
            let Some(generation) = self.settled_connection(target.session) else {
                return true;
            };
            connected.push(DelegatedQos0Target {
                target: target.session,
                connection: Some(ConnectionKey {
                    session: target.session,
                    generation,
                }),
                retain: retain && target.rap,
            });
            false
        });
        connected
    }

    /// Room for the `bytes` of the lease of a message at QoS 1 or 2, before it
    /// is given to the store. What waits at QoS 0 makes it, if it can. What
    /// is `lacking` otherwise comes back with the messages that leave.
    #[cold]
    pub(super) fn plan_queue_room(
        &self,
        bytes: u64,
        lacking: impl FnOnce(u64) -> Stop,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        let room = self.most_room();
        if bytes > room {
            return Err(lacking(bytes - room));
        }
        if bytes > room - self.qos0_queues.waiting.min(room) {
            draft.qos0_queues = Some(Box::new(Step {
                continuation: self.qos0_continuation_unless_running(draft)?,
                ..Step::default()
            }));
        }
        Ok(())
    }

    /// `message`, given to the store by `operation`, takes its place for its
    /// `connected` receivers. It is to count `bytes` (`Entry::bytes`).
    pub(super) fn plan_queue_admission(
        client_id: &SharedBytes,
        message: LiveMessage,
        connected: Vec<DelegatedQos0Target>,
        operation: OperationId,
        bytes: u64,
        draft: &mut Draft,
    ) {
        let source = Source::new(client_id, &message.topic);
        let batch = DelegatedQos0Batch {
            message,
            targets: connected,
        };
        let step = draft.qos0_queues.get_or_insert_default();
        step.enters = Some((
            source,
            Entry::new(batch, State::Submitted(operation), bytes),
        ));
    }

    /// Whether a message at QoS 0 of `client_id` on `topic` waits in a queue.
    #[inline]
    pub(super) fn waits_in_queue(&self, client_id: &SharedBytes, topic: &SharedBytes) -> bool {
        !self.qos0_queues.is_empty() && self.qos0_queues.has(client_id, topic)
    }

    /// The message of `batch`, that `client_id` published at QoS 0, waits in its
    /// queue. Without room for it, a continuation tells what is lost.
    pub(super) fn plan_queue_wait(
        &self,
        client_id: &SharedBytes,
        batch: DelegatedQos0Batch,
        draft: &mut Draft,
    ) -> Result<Behind, Stop> {
        let source = Source::new(client_id, &batch.message.topic);
        let bytes = batch.message.bytes(batch.targets.len());
        let entry = Entry::new(batch, State::Live, bytes);
        let free = (self.most_room()).saturating_sub(self.qos0_queues.waiting);
        let continuation = if bytes > free {
            self.qos0_continuation_unless_running(draft)?
        } else {
            None
        };
        Ok(Behind {
            source,
            entry,
            continuation,
        })
    }

    /// The message of `waits` takes its place, once the others have made room
    /// for it: it is the last value. One that has none even then is lost
    /// alone; returns whether it is.
    pub(super) fn wait_behind(&mut self, waits: Behind) -> bool {
        let Behind {
            source,
            entry,
            continuation,
        } = waits;
        let receivers = pubsub::number(entry.batch.targets.len());
        let has_room = self.takes_room(entry.bytes, entry.batch.message.origin, receivers);
        if has_room {
            self.qos0_queues.enter(source, entry);
        }
        self.pubsub.start_continuation(continuation);
        !has_room
    }

    /// Whether the message `origin` has room for its `bytes`, once the others
    /// have made it. Its `receivers` lose it otherwise.
    fn takes_room(&mut self, bytes: u64, origin: Qos0Origin, receivers: u32) -> bool {
        let has_room = bytes <= self.most_room();
        if has_room {
            self.make_queue_room(bytes);
        } else {
            self.lose_behind(origin, receivers);
        }
        has_room
    }

    /// Those that wait at QoS 0 give way until there is room for `bytes` more.
    fn make_queue_room(&mut self, bytes: u64) {
        let room = self.accepting_room().saturating_sub(bytes);
        if let Some((origin, receivers)) = self.qos0_queues.give_way(room) {
            self.lose_behind(origin, receivers);
        }
    }

    fn lose_behind(&mut self, origin: Qos0Origin, receivers: u32) {
        self.pubsub.volatile.lose(Lost {
            origin,
            target: None,
            receivers,
            reason: Qos0DropReason::CapacityExceeded,
        });
    }

    /// The command `operation`, of a PUBLISH or of a Will, has its answer.
    #[inline]
    pub(super) fn queue_answered(
        &self,
        will: bool,
        operation: OperationId,
        committed: bool,
        draft: &mut Draft,
    ) {
        if !self.qos0_queues.is_empty() {
            let answered = Answered {
                will,
                operation,
                committed,
            };
            self.note_answer(answered, draft);
        }
    }

    #[cold]
    fn note_answer(&self, answered: Answered, draft: &mut Draft) {
        if (self.qos0_queues.submitted).contains_key(&answered.operation) {
            let step = draft.qos0_queues.get_or_insert_default();
            step.answered = Some(answered);
        }
    }

    /// Serves what the answer `queue_answered` noted lets leave, and tells what
    /// a Will takes the room of. Its effect comes after all the others of the
    /// answer: it has the place that a step keeps beside them (`Effects`).
    pub(super) fn plan_queue_answer(&self, draft: &mut Draft) -> Result<(), Stop> {
        let answered = draft.qos0_queues.as_ref().and_then(|step| step.answered);
        if let Some(to) = answered
            && (to.will || self.qos0_queues.wakes(to.operation, to.committed))
        {
            let continuation = self.qos0_continuation_unless_running(draft)?;
            if let Some(step) = &mut draft.qos0_queues {
                step.continuation = continuation;
            }
        }
        Ok(())
    }

    /// Whether a message can leave its queue. It goes out before the next answer
    /// of the store is handled, which may send a later message of its client.
    #[must_use]
    pub fn queued_qos0_ready(&self) -> bool {
        self.qos0_queues.is_ready()
    }

    /// Whether the next step of the continuation takes a message out of its
    /// queue. It gives back a room that one at QoS 1 or 2 may wait for.
    #[must_use]
    pub fn queued_qos0_leaves(&self) -> bool {
        self.qos0_queues.is_ready() && self.pubsub.volatile.is_served()
    }

    /// The first message that can leave a queue goes to the lanes of its
    /// receivers, once these have nothing before it.
    pub(super) fn plan_queue_leave(&self, draft: &mut Draft) -> Result<pubsub::Change, Stop> {
        let Some(batch) = self.qos0_queues.first() else {
            return Ok(pubsub::Change::Qos0Idle);
        };
        let targets = batch.targets.iter().copied();
        let live = self.plan_live(batch.message.clone(), targets, batch.targets.len(), draft)?;
        // This owner has its lanes to serve; the shards serve theirs.
        let continuation = if !self.delegated_deliveries || self.qos0_queues.more() {
            Some(self.qos0_continuation(draft)?)
        } else {
            None
        };
        Ok(pubsub::Change::Qos0Leaves { live, continuation })
    }

    pub(super) fn apply_queues(&mut self, step: Step) {
        if let Some(answered) = step.answered {
            let becomes = if answered.committed {
                self.queue_committed(answered)
            } else {
                None
            };
            self.qos0_queues.answer(answered.operation, becomes);
        } else {
            self.make_queue_room(0);
            if let Some((source, entry)) = step.enters {
                self.qos0_queues.enter(source, entry);
            }
        }
        self.pubsub.start_continuation(step.continuation);
    }

    /// What the message of a command is once it is committed.
    fn queue_committed(&mut self, answered: Answered) -> Option<State> {
        if !answered.will {
            return Some(State::Committed);
        }
        let (_, queue, at) = self.qos0_queues.find(answered.operation)?;
        // Nothing is before it: it leaves now, and needs no room.
        if at == 0 {
            return Some(State::Live);
        }
        let Entry { batch, bytes, .. } = &queue.entries[at];
        let (bytes, origin) = (*bytes, batch.message.origin);
        let receivers = pubsub::number(batch.targets.len());
        let has_room = self.takes_room(bytes, origin, receivers);
        has_room.then_some(State::Live)
    }
}

/// The origin of a message that `connection` published.
pub(super) fn origin(connection: ConnectionKey, ingress_order: u64) -> Qos0Origin {
    Qos0Origin::Volatile {
        publication: VolatilePublicationId {
            source: connection,
            ingress_order,
        },
    }
}
