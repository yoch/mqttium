//! The order of what one client publishes on one topic, for the receivers
//! that get it at QoS 0 (`models/qos0-queue`).
//!
//! A message published at QoS 1 or 2, or a Will, goes to them from memory, as
//! one published at QoS 0 does, once its commit is known. Until then it has its
//! place in the queue of its client and topic, and what this client publishes
//! there at QoS 0 waits behind it. A queue lasts as long as there is a message
//! in it. Without one, a message at QoS 0 leaves at once.
//!
//! A message at QoS 1 or 2 that no receiver gets from here, and is not retained,
//! has no place until a message at QoS 0 comes behind it: its receivers get it
//! from their sessions, and before that one too (`models/qos0-queue`,
//! `MStoredFirst`). This holds for a receiver that keeps up. A message at QoS 0
//! may pass a stored one before it, or be passed by one after it, when:
//! - the window of the receiver is full: the stored one waits for its
//!   acknowledgements;
//! - its connection takes no more: the one at QoS 0 waits in its lane, and does
//!   not hold the stored ones;
//! - its session is still read for, after a CONNECT or a SUBSCRIBE;
//! - the store or the memory is near its limit: the command makes no claim, and
//!   the stored one is read again;
//! - an answer of the store is lost: the commands behind that one do not wait.
//!
//! What is published with RETAIN has an order for each topic as well, whoever
//! publishes it: the receivers end on the value that the store holds. A retained
//! message is open until its answer comes, and until its copies have left. They
//! leave once no older one of its topic is open. So a retained command has its
//! place here even if nobody gets a copy.
//!
//! A receiver has its copy here if it is connected in the step that gives the
//! message to the store (`Owner::take_connected`), and a row there if it is
//! not. The copy belongs to the connection of that step, and ends with it.
//!
//! What waits counts in the room of the messages being accepted, as it does in
//! its lane: each of its receivers (`LiveMessage::bytes`). Without room the
//! oldest one gives way, in the queue that holds the most of them. A command
//! counts so from its answer on, whatever its QoS, and does not give way before:
//! until then a message at QoS 1 or 2 counts by the lease of its exchange, and a
//! Will does not. There are `MAX_UNANSWERED` Wills at most before their answers.
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BinaryHeap, VecDeque};
use alloc::vec::Vec;

use super::lines::{LeavesFrom, LineTarget};
use super::pubsub::{LiveMessage, Lost};
use super::*;
use crate::contract::pubsub::{LiveOrigin, Qos0DropReason, VolatilePublicationId};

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
    /// Published at QoS 0, or committed.
    Live,
}

/// A message and its connected receivers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Entry {
    batch: LiveQos0Batch,
    /// Its receivers at QoS 1 and 2 whose sessions are in memory. With them it
    /// never gives way: they have their room elsewhere (`lines`), and lose
    /// nothing that they were chosen for.
    lines: Vec<LineTarget>,
    /// Whence `lines` get it.
    from: LeavesFrom,
    state: State,
    /// What the message counts, for a command from its answer on.
    bytes: u64,
    /// The command that stores its value, if it is retained.
    retained: Option<OperationId>,
    /// Its place among those of its queue, which it gives.
    place: u64,
}

impl Entry {
    fn answered(&self) -> bool {
        !matches!(self.state, State::Submitted(_))
    }

    fn has_receivers(&self) -> bool {
        !self.batch.targets.is_empty() || !self.lines.is_empty()
    }

    /// What it counts among those that may give way.
    fn may_give(&self) -> u64 {
        if self.lines.is_empty() { self.bytes } else { 0 }
    }

    /// What its receivers of `lines` count.
    fn line_bytes(&self) -> u64 {
        if self.lines.is_empty() {
            0
        } else {
            self.batch.message.bytes(self.lines.len())
        }
    }
}

/// What a message counts here for its receivers at QoS 0.
fn queue_bytes(batch: &LiveQos0Batch, lines: &[LineTarget]) -> u64 {
    if batch.targets.is_empty() && !lines.is_empty() {
        0
    } else {
        batch.message.bytes(batch.targets.len())
    }
}

/// A retained message that is open: where it is.
#[derive(Debug)]
struct Open {
    operation: OperationId,
    client_id: SharedBytes,
    place: u64,
}

/// The open retained messages of each topic, in the order of reception, which
/// is that of their commands.
type OpenRetained = BTreeMap<SharedBytes, VecDeque<Open>>;

/// Whether no older retained message of `topic` is open, if `entry` is one.
fn has_turn(open: &OpenRetained, topic: &SharedBytes, entry: &Entry) -> bool {
    entry.retained.is_none_or(|operation| {
        let first = open.get(topic).and_then(VecDeque::front);
        first.is_some_and(|first| first.operation == operation)
    })
}

#[derive(Debug, Default)]
struct Queue {
    entries: VecDeque<Entry>,
    /// The place of the next one.
    next: u64,
    /// What those that may give way count: not a command without its answer,
    /// nor the first if it is leaving.
    waiting: u64,
}

/// A queue whose oldest messages give way. Those that stay before the next one
/// are put aside once, however many go.
struct Giving<'a> {
    source: &'a Source,
    queue: &'a mut Queue,
    stay: Vec<Entry>,
    /// The first of the queue is leaving.
    leaving: bool,
    /// It was not, and gave way.
    first_gone: bool,
}

impl Giving<'_> {
    /// The oldest message that may give way, which is then the first here.
    fn oldest(&mut self) -> Option<&Entry> {
        while let Some(first) = self.queue.entries.front()
            && (core::mem::take(&mut self.leaving)
                || first.state != State::Live
                || !first.lines.is_empty())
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
    open: OpenRetained,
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
            // One for each exchange, and the Wills.
            submitted: SegmentedMap::with_limit(max_exchanges + will::MAX_UNANSWERED),
            open: OpenRetained::new(),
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
    fn holds(&self, client_id: &SharedBytes, topic: &SharedBytes, retain: bool) -> bool {
        retain && self.open.contains_key(topic)
            || self.queues.contains_key(&Source::new(client_id, topic))
    }

    /// Whether the command `operation` has its place, and no answer.
    #[inline]
    fn has(&self, operation: OperationId) -> bool {
        self.submitted.contains_key(&operation)
    }

    /// Whether a message can leave.
    pub(super) fn is_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The next message that leaves.
    fn first(&self) -> Option<&Entry> {
        let queue = self.queues.get(self.ready.front()?)?;
        queue.entries.front()
    }

    /// Whether another message can leave once the one at `at` of the queue of
    /// `source` is gone: the next of the queue, or of the topic.
    fn frees(&self, source: &Source, queue: &Queue, at: usize) -> bool {
        let next = queue.entries.get(1).filter(|_| at == 0);
        if next.is_some_and(|next| next.answered() && has_turn(&self.open, &source.topic, next)) {
            return true;
        }
        let gone = &queue.entries[at];
        if gone.retained.is_none() || !has_turn(&self.open, &source.topic, gone) {
            return false;
        }
        let open = self.open.get(&source.topic);
        let Some(second) = open.and_then(|open| open.get(1)) else {
            return false;
        };
        let its = Source::new(&second.client_id, &source.topic);
        // Behind the one that goes, it is the first then.
        let first = usize::from(at == 0 && its == *source);
        let entries = self.queues.get(&its).map(|queue| &queue.entries);
        let entry = entries.and_then(|entries| entries.get(first));
        entry.is_some_and(|entry| entry.place == second.place && entry.answered())
    }

    /// `entry` takes its place. It may have dropped all that it would wait for:
    /// it can leave then, and what was dropped has asked for a continuation.
    fn enter(&mut self, source: Source, mut entry: Entry) {
        let queue = self.queues.entry(source.clone()).or_default();
        entry.place = queue.next;
        queue.next += 1;
        if let Some(operation) = entry.retained {
            let open = self.open.entry(source.topic.clone()).or_default();
            open.push_back(Open {
                operation,
                client_id: source.client_id.clone(),
                place: entry.place,
            });
        }
        if let State::Submitted(operation) = entry.state {
            self.submitted
                .insert(operation, (source.clone(), entry.place));
        } else {
            self.taken += entry.bytes;
            self.waiting += entry.may_give();
            queue.waiting += entry.may_give();
        }
        queue.entries.push_back(entry);
        if queue.entries.len() == 1 {
            self.first_changed(source);
        }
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

    /// Whether the answer to `operation` lets a message leave, or may drop one:
    /// that of the command counts from now on.
    fn wakes(&self, operation: OperationId, committed: bool) -> bool {
        self.find(operation).is_some_and(|(source, queue, at)| {
            committed && queue.entries[at].has_receivers() || self.frees(source, queue, at)
        })
    }

    /// The message of `operation` has no room for its receivers at QoS 0: they
    /// lose it. Returns whether it has others.
    #[cold]
    fn keeps_lines(&mut self, operation: OperationId) -> bool {
        let Some((source, _, at)) = self.find(operation) else {
            return false;
        };
        let source = source.clone();
        let entry = (self.queues.get_mut(&source)).map(|queue| &mut queue.entries[at]);
        entry.is_some_and(|entry| {
            entry.batch.targets.clear();
            entry.bytes = 0;
            entry.has_receivers()
        })
    }

    /// The answer to `operation` is known: its message is `live` from now on, or
    /// nobody gets it. Returns it then.
    fn answer(&mut self, operation: OperationId, live: bool) -> Option<Entry> {
        let (source, _, at) = self.find(operation)?;
        let source = source.clone();
        self.submitted.remove(&operation);
        let queue = self.queues.get_mut(&source)?;
        let mut gone = None;
        if live {
            let entry = &mut queue.entries[at];
            entry.state = State::Live;
            self.taken += entry.bytes;
            self.waiting += entry.may_give();
            queue.waiting += entry.may_give();
        } else {
            gone = queue.entries.remove(at);
        }
        if at == 0 {
            self.first_changed(source.clone());
        }
        if !live {
            self.close(&source.topic, operation);
        }
        gone
    }

    /// The queue of `source` has another first message, or none, or it is the
    /// turn of the first: it leaves if it can.
    fn first_changed(&mut self, source: Source) {
        let Some(queue) = self.queues.get_mut(&source) else {
            return;
        };
        let Some(first) = queue.entries.front() else {
            self.queues.remove(&source);
            return;
        };
        if !first.answered() || !has_turn(&self.open, &source.topic, first) {
            return;
        }
        let bytes = first.may_give();
        queue.waiting -= bytes;
        self.waiting -= bytes;
        self.ready.push_back(source);
    }

    /// The message of `operation` is gone from its queue. If it is an open
    /// retained one of `topic`, it is the turn of the next.
    fn close(&mut self, topic: &SharedBytes, operation: OperationId) {
        let Some(open) = self.open.get_mut(topic) else {
            return;
        };
        let Ok(at) = open.binary_search_by_key(&operation, |open| open.operation) else {
            return;
        };
        open.remove(at);
        if at > 0 {
            return;
        }
        let Some(next) = open.front() else {
            self.open.remove(topic);
            return;
        };
        let (source, place) = (Source::new(&next.client_id, topic), next.place);
        let queue = self.queues.get(&source);
        let first = queue.and_then(|queue| queue.entries.front());
        if first.is_some_and(|first| first.place == place) {
            self.first_changed(source);
        }
    }

    /// The message that `first` named leaves. Returns those of its receivers that
    /// have a line.
    pub(super) fn leave(&mut self) -> Vec<LineTarget> {
        let Some(source) = self.ready.pop_front() else {
            return Vec::new();
        };
        let queue = self.queues.get_mut(&source);
        let Some(entry) = queue.and_then(|queue| queue.entries.pop_front()) else {
            return Vec::new();
        };
        self.taken -= entry.bytes;
        let topic = source.topic.clone();
        self.first_changed(source);
        if let Some(operation) = entry.retained {
            self.close(&topic, operation);
        }
        entry.lines
    }

    /// The messages count more than `room`: some that wait leave, the oldest of
    /// the queue that holds the most first. As in the lanes
    /// (`VolatileQueue::give_way`), up to a sixteenth of the room goes with
    /// them, so that the next message does not ask again. Returns the origin of
    /// the first, and how many receivers lose one.
    fn give_way(&mut self, room: u64) -> Option<(LiveOrigin, u32)> {
        if self.taken <= room {
            return None;
        }
        let more = room / 16;
        let open = &self.open;
        let mut queues: Vec<_> = (self.queues.iter_mut())
            .filter(|(_, queue)| queue.waiting > 0)
            .map(|(source, queue)| Giving {
                leaving: (queue.entries.front())
                    .is_some_and(|first| first.answered() && has_turn(open, &source.topic, first)),
                source,
                queue,
                stay: Vec::new(),
                first_gone: false,
            })
            .collect();
        let mut most: BinaryHeap<_> = (queues.iter().enumerate())
            .map(|(index, giving)| (giving.queue.waiting, index))
            .collect();
        let mut lost: Option<(LiveOrigin, u32)> = None;
        let mut closed = Vec::new();
        while let Some((_, index)) = most.pop() {
            let giving = &mut queues[index];
            let Some(bytes) = giving.oldest().map(|entry| entry.bytes) else {
                continue;
            };
            if self.taken <= room && (bytes > more || self.taken <= room - more) {
                break;
            }
            giving.first_gone |= giving.stay.is_empty();
            let queue = &mut *giving.queue;
            if let Some(entry) = queue.entries.pop_front() {
                if let Some(operation) = entry.retained {
                    closed.push((giving.source.topic.clone(), operation));
                }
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
        let changed = queues.iter().filter(|giving| giving.first_gone);
        let changed: Vec<_> = changed.map(|giving| giving.source.clone()).collect();
        drop(queues);
        // No answer lets those behind them leave: it is done here.
        for source in changed {
            self.first_changed(source);
        }
        for (topic, operation) in closed {
            self.close(&topic, operation);
        }
        lost
    }

    /// Nothing is left, and nothing is counted.
    #[cfg(test)]
    pub(super) fn is_settled(&self) -> bool {
        self.queues.is_empty()
            && self.submitted.is_empty()
            && self.open.is_empty()
            && self.ready.is_empty()
            && (self.taken, self.waiting) == (0, 0)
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
    /// The commands before it that had no place.
    ahead: Vec<OperationId>,
    entry: Entry,
    /// Tells what is lost for want of room.
    continuation: Option<ContinuationId>,
}

impl Behind {
    pub(super) fn batch(&self) -> &LiveQos0Batch {
        &self.entry.batch
    }
}

/// The answer to the command of a message.
#[derive(Clone, Copy, Debug)]
struct Answered {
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
    ) -> Vec<LiveQos0Target> {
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
            connected.push(LiveQos0Target {
                target: target.session,
                connection: Some(ConnectionKey {
                    session: target.session,
                    generation,
                }),
                retain: retain && target.rap,
                group: target.group,
            });
            false
        });
        connected
    }

    /// Room for the `bytes` of the lease of a message at QoS 1 or 2, before it
    /// is given to the store. What waits makes it, if it can. What is `lacking`
    /// otherwise comes back with the messages that leave.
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
    /// receivers that get it from memory: those `connected` at QoS 0, and those
    /// of `lines`. One published with `retain` has it without any.
    pub(super) fn plan_queue_admission(
        client_id: &SharedBytes,
        message: LiveMessage,
        (connected, lines): (Vec<LiveQos0Target>, Vec<LineTarget>),
        (operation, retain): (OperationId, bool),
        draft: &mut Draft,
    ) {
        let source = Source::new(client_id, &message.topic);
        let batch = LiveQos0Batch {
            message,
            targets: connected,
        };
        let bytes = queue_bytes(&batch, &lines);
        let entry = Entry {
            batch,
            lines,
            from: LeavesFrom::Command,
            state: State::Submitted(operation),
            bytes,
            retained: retain.then_some(operation),
            place: 0,
        };
        let step = draft.qos0_queues.get_or_insert_default();
        step.enters = Some((source, entry));
    }

    /// Whether a message at QoS 0 of `client_id` on `topic` waits in a queue,
    /// behind those of its client or, with `retain`, of its topic.
    #[inline]
    pub(super) fn waits_in_queue(
        &self,
        client_id: &SharedBytes,
        topic: &SharedBytes,
        retain: bool,
    ) -> bool {
        !self.qos0_queues.is_empty() && self.qos0_queues.holds(client_id, topic, retain)
    }

    /// The commands of `session` on `topic` that have no answer and no place in
    /// a queue, in the order of their reception.
    #[inline]
    pub(super) fn commands_ahead(
        &self,
        session: SessionId,
        topic: &SharedBytes,
    ) -> Vec<OperationId> {
        let Some(slots) = self.slots_by_session.get(&session) else {
            return Vec::new();
        };
        let mut ahead: Vec<_> = (slots.iter())
            .filter_map(|index| match &self.slots[index].state {
                SlotState::AdmissionPending(command, on) if on == topic => Some(command.operation),
                _ => None,
            })
            .filter(|&operation| !self.qos0_queues.has(operation))
            .collect();
        ahead.sort_unstable();
        ahead
    }

    /// The message of `batch`, that `client_id` published at QoS 0, waits in its
    /// queue, behind the commands `ahead`. The command `retained` stores its
    /// value, if it is retained. Without room for it, a continuation tells what
    /// is lost.
    pub(super) fn plan_queue_wait(
        &self,
        client_id: &SharedBytes,
        (batch, lines): (LiveQos0Batch, Vec<LineTarget>),
        (ahead, retained): (Vec<OperationId>, Option<OperationId>),
        draft: &mut Draft,
    ) -> Result<Behind, Stop> {
        let source = Source::new(client_id, &batch.message.topic);
        let bytes = queue_bytes(&batch, &lines);
        let entry = Entry {
            batch,
            lines,
            from: LeavesFrom::Publisher,
            state: State::Live,
            bytes,
            retained,
            place: 0,
        };
        let free = (self.most_room()).saturating_sub(self.qos0_queues.waiting);
        let continuation = if bytes > free {
            self.qos0_continuation_unless_running(draft)?
        } else {
            None
        };
        Ok(Behind {
            source,
            ahead,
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
            ahead,
            mut entry,
            continuation,
        } = waits;
        let has_room = entry.bytes <= self.most_room();
        if !has_room {
            let receivers = pubsub::number(entry.batch.targets.len());
            self.lose_behind(entry.batch.message.origin, receivers);
            entry.batch.targets.clear();
            entry.bytes = 0;
        }
        if has_room || entry.has_receivers() {
            self.make_queue_room(entry.bytes);
            // Nobody gets anything from their places. These hold nothing of the
            // message, which may give way before the answers come.
            let place = LiveMessage {
                payload: source.topic.clone(),
                properties: CopyProperties::default(),
                ..entry.batch.message.clone()
            };
            for operation in ahead {
                let command = Entry {
                    batch: LiveQos0Batch {
                        message: place.clone(),
                        targets: Vec::new(),
                    },
                    lines: Vec::new(),
                    from: LeavesFrom::Command,
                    state: State::Submitted(operation),
                    bytes: 0,
                    retained: None,
                    place: 0,
                };
                self.qos0_queues.enter(source.clone(), command);
            }
            self.enter_queue(source, entry);
        }
        self.pubsub.start_continuation(continuation);
        !has_room
    }

    fn enter_queue(&mut self, source: Source, entry: Entry) {
        self.lines.enters(entry.line_bytes());
        self.lines.wait_behind(&entry.lines, true);
        self.qos0_queues.enter(source, entry);
    }

    /// Those that wait give way until there is room for `bytes` more.
    fn make_queue_room(&mut self, bytes: u64) {
        let room = self.accepting_room().saturating_sub(bytes);
        if let Some((origin, receivers)) = self.qos0_queues.give_way(room) {
            self.lose_behind(origin, receivers);
        }
    }

    fn lose_behind(&mut self, origin: LiveOrigin, receivers: u32) {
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
        operation: OperationId,
        committed: bool,
        draft: &mut Draft,
    ) {
        if !self.qos0_queues.is_empty() {
            let answered = Answered {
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
    /// its message takes the room of. Its effect comes after all the others of
    /// the answer: it has the place that a step keeps beside them (`Effects`).
    pub(super) fn plan_queue_answer(&self, draft: &mut Draft) -> Result<(), Stop> {
        let answered = draft.qos0_queues.as_ref().and_then(|step| step.answered);
        if let Some(to) = answered
            && self.qos0_queues.wakes(to.operation, to.committed)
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

    /// Whether no message at QoS 0 that may leave its lane, or has yet to reach it,
    /// waits for a step of the continuation.
    #[must_use]
    pub fn live_qos0_is_served(&self) -> bool {
        self.pubsub.volatile.is_served()
    }

    /// Whether the next step of the continuation takes a message out of its
    /// queue. It gives back a room that one at QoS 1 or 2 may wait for.
    #[must_use]
    pub fn queued_qos0_leaves(&self) -> bool {
        self.qos0_queues.is_ready() && self.live_qos0_is_served()
    }

    /// The first message that can leave a queue goes to the lanes of its
    /// receivers, once these have nothing before it.
    pub(super) fn plan_queue_leave(&self, draft: &mut Draft) -> Result<pubsub::Change, Stop> {
        let Some(Entry {
            batch, lines, from, ..
        }) = self.qos0_queues.first()
        else {
            return Ok(pubsub::Change::Qos0Idle);
        };
        let targets = batch.targets.iter().copied();
        let live = self.plan_live(batch.message.clone(), targets, batch.targets.len(), draft)?;
        if !lines.is_empty() {
            self.plan_leave(batch.message.clone(), lines.clone(), *from, draft)?;
        }
        let continuation = Some(self.qos0_continuation(draft)?);
        Ok(pubsub::Change::Qos0Leaves { live, continuation })
    }

    pub(super) fn apply_queues(&mut self, step: Step) {
        if let Some(answered) = step.answered {
            self.apply_answer(answered);
        } else {
            self.make_queue_room(0);
            if let Some((source, entry)) = step.enters {
                self.enter_queue(source, entry);
            }
        }
        self.pubsub.start_continuation(step.continuation);
    }

    /// A command has its answer. Its message leaves now if nothing is before it,
    /// and needs no room. Else it waits, and is one of those that give way from
    /// now on. One that is refused is for nobody, as one that has no room even
    /// once the others have made it.
    fn apply_answer(&mut self, answered: Answered) {
        let Some((source, queue, at)) = self.qos0_queues.find(answered.operation) else {
            return;
        };
        let entry = &queue.entries[at];
        let (bytes, origin) = (entry.bytes, entry.batch.message.origin);
        let receivers = entry.batch.targets.len();
        let waits = at > 0 || !has_turn(&self.qos0_queues.open, &source.topic, entry);
        let mut live = answered.committed && entry.has_receivers();
        if live && waits && bytes > self.most_room() {
            self.lose_behind(origin, pubsub::number(receivers));
            live = self.qos0_queues.keeps_lines(answered.operation);
        }
        if let Some(gone) = self.qos0_queues.answer(answered.operation, live) {
            self.lines.is_refused(gone.line_bytes());
            self.lines.wait_behind(&gone.lines, false);
        }
        if live && waits {
            self.make_queue_room(0);
        }
    }
}

/// The origin of a message that `connection` published.
pub(super) fn origin(connection: ConnectionKey, ingress_order: u64) -> LiveOrigin {
    LiveOrigin::Volatile {
        publication: VolatilePublicationId {
            source: connection,
            ingress_order,
        },
    }
}
