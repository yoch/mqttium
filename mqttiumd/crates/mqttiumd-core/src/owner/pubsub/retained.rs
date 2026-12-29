//! The retained messages published at QoS 0 whose store commands have no
//! last answer, in the order they were admitted (record 0071).
//!
//! A message enters at the end and waits for no other. A fenced command never
//! executed and is still owed: it is kept, holds nobody, and is issued again
//! before the later ones of its topic, which have their answer by then. A newer
//! value of its topic committed meanwhile ends it instead. Topics have no order
//! between them.
use super::*;
use crate::contract::wide::MIN_WIDE_TARGETS;
use alloc::boxed::Box;

/// The most commands at once, the fenced ones included.
pub(super) const MAX_RETAINED: usize = 256;

/// A command submitted and not answered, or whose outcome is unknown.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Entry {
    operation: OperationId,
    /// Armed when it was submitted; a resolution arms another.
    deadline: DeadlineToken,
    what: Mutation,
}

#[derive(Clone, PartialEq, Eq, Debug)]
enum Mutation {
    Qos0(Box<RetainedFlight>),
    /// A retained admission at QoS 1 or 2, or a retained Will, on this topic,
    /// behind a command at QoS 0: committed, its value is the newer one. It is
    /// never issued again in its place.
    Admission(SharedBytes),
}

/// 1 when the command of `targets` is wide, or 0.
fn is_wide(targets: &[super::routing::Selected]) -> usize {
    usize::from(targets.len() >= MIN_WIDE_TARGETS)
}

impl Entry {
    fn flight(&self) -> Option<&RetainedFlight> {
        match &self.what {
            Mutation::Qos0(flight) => Some(flight),
            Mutation::Admission(_) => None,
        }
    }

    fn place(&self) -> OperationId {
        self.flight().map_or(self.operation, |flight| flight.place)
    }

    fn topic(&self) -> Option<&SharedBytes> {
        match &self.what {
            Mutation::Qos0(flight) => flight.topic(),
            Mutation::Admission(topic) => Some(topic),
        }
    }
}

impl Note {
    fn of(session: SessionId) -> Self {
        Self {
            session,
            had: None,
            awaited: alloc::vec::Vec::new(),
        }
    }
}

impl RetainedFlight {
    /// What it counts in the list: what its packet carries.
    fn bytes(&self) -> u64 {
        match &self.packet {
            InboundPacket::Publish {
                topic,
                payload,
                properties,
                ..
            } => carried_bytes(topic, payload, properties.as_deref()),
            _ => 0,
        }
    }

    pub(super) fn topic(&self) -> Option<&SharedBytes> {
        match &self.packet {
            InboundPacket::Publish { topic, .. } => Some(topic),
            _ => None,
        }
    }

    fn unsure(&self) -> bool {
        self.in_flight.phase != CommandPhase::Submitted
    }
}

#[derive(Debug, Default)]
pub(in crate::owner) struct RetainedList {
    /// The most that are with the store or on their way to it, and what all of
    /// them may count (`Owner::set_retained_in_flight`).
    most: usize,
    room: u64,
    /// By operation, which is also their order in the store.
    waiting: VecDeque<Entry>,
    /// Fenced, kept until their second issue: by the operation of their
    /// first one, `RetainedFlight::place`.
    fenced: VecDeque<Box<RetainedFlight>>,
    /// The commands at QoS 0 of both, and what they count.
    commands: usize,
    bytes: u64,
    /// Those of `waiting` whose outcome is unknown.
    unknown: usize,
    /// Those of `commands` with too many receivers for the listed kinds
    /// (`Owner::wide_commands_full`).
    wide: usize,
    /// The clients noted, of all the commands (`RetainedFlight::noted`).
    notes: usize,
    /// The commands that may still store a copy, by session, for the
    /// question of `Owner::stored_qos0_open`. A session that ended leaves
    /// with the last of its commands: its identifier is not used again.
    owed: SegmentedMap<SessionId, u32>,
}

impl Owner {
    /// Sets how many retained messages published at QoS 0 are with the store
    /// at once, 256 at most: less than the adapter submits, so that a flow of
    /// them does not fill the box, where all the clients wait. Those, and the
    /// fenced ones, count `bytes` at most, with their topic and their
    /// properties: apart from the publications (`OwnerConfig::payload_bytes`),
    /// which one that is fenced would hold back until its second issue.
    pub fn set_retained_in_flight(&mut self, most: usize, bytes: u64) {
        self.pubsub.retained.most = most.min(MAX_RETAINED);
        self.pubsub.retained.room = bytes;
    }

    /// Sets how many messages of the clients may be without an answer of the
    /// store at once, those at every QoS: fewer than the commands that the
    /// adapter submits. The others, such as an acknowledgement or the end of a
    /// session, have the rest of the places, whatever comes in. One message
    /// more waits with its packet.
    pub fn set_messages_in_flight(&mut self, most: usize) {
        self.messages_most = most;
    }

    /// Whether the store may be given one more message now. A message that
    /// waits for its second issue keeps its place.
    pub(in crate::owner) fn message_goes(&self) -> bool {
        let messages = self.slots.unanswered() - self.slots.held_answers();
        messages + self.pubsub.retained.commands < self.messages_most
    }
}

impl RetainedList {
    pub(super) fn new(max_sessions: usize, room: u64) -> Self {
        Self {
            most: MAX_RETAINED,
            room,
            owed: SegmentedMap::with_limit(max_sessions),
            ..Self::default()
        }
    }

    /// Whether no message published at QoS 0 is in it.
    pub(in crate::owner) fn is_empty(&self) -> bool {
        self.commands == 0
    }

    /// Whether the store has said nothing yet of a command.
    pub(in crate::owner) fn any_unanswered(&self) -> bool {
        self.unanswered().next().is_some()
    }

    /// Whether the store has said nothing yet of a message of `session`.
    pub(in crate::owner) fn any_unanswered_of(&self, session: SessionId) -> bool {
        self.unanswered()
            .any(|flight| flight.origin.source.session == session)
    }

    fn unanswered(&self) -> impl Iterator<Item = &RetainedFlight> {
        (self.waiting.iter())
            .filter_map(Entry::flight)
            .filter(|flight| !flight.in_flight.store_answered)
    }

    /// How many commands have too many receivers for the listed kinds, the
    /// fenced ones included: each keeps the list of its receivers.
    pub(in crate::owner) fn wide(&self) -> usize {
        self.wide
    }

    /// Whether a message that counts `bytes` is within the bounds.
    pub(super) fn admits(&self, bytes: u64) -> bool {
        self.commands < MAX_RETAINED
            && self.commands - self.fenced.len() < self.most
            && has_room(self.room, self.bytes, bytes)
    }

    /// Whether a command may still store a copy for `session`.
    pub(in crate::owner) fn owes(&self, session: SessionId) -> bool {
        self.owed.contains_key(&session)
    }

    pub(super) fn retired(&self) -> usize {
        self.flights().filter(|flight| flight.retired).count()
    }

    pub(super) fn retire_session(&mut self, session: SessionId) {
        for flight in self.flights_mut() {
            if flight.origin.source.session == session {
                flight.retired = true;
            }
        }
    }

    pub(in crate::owner) fn flights(&self) -> impl Iterator<Item = &RetainedFlight> {
        self.waiting
            .iter()
            .filter_map(Entry::flight)
            .chain(self.fenced.iter().map(|flight| &**flight))
    }

    fn flights_mut(&mut self) -> impl Iterator<Item = &mut Box<RetainedFlight>> {
        self.waiting
            .iter_mut()
            .filter_map(|entry| match &mut entry.what {
                Mutation::Qos0(flight) => Some(flight),
                Mutation::Admission(_) => None,
            })
            .chain(&mut self.fenced)
    }

    fn at(&self, operation: OperationId) -> Option<usize> {
        self.waiting
            .binary_search_by_key(&operation, |entry| entry.operation)
            .ok()
    }

    /// The command `operation`, if it has no last answer.
    pub(in crate::owner) fn get(&self, operation: OperationId) -> Option<&RetainedFlight> {
        self.waiting[self.at(operation)?].flight()
    }

    /// The command whose answer is late once `token` fires.
    pub(super) fn late_at(&self, token: DeadlineToken) -> Option<&RetainedFlight> {
        let at = self.waiting.partition_point(|entry| entry.deadline < token);
        let named = |entry: &Entry| {
            entry
                .flight()
                .is_some_and(|flight| flight.in_flight.deadline() == Some(token))
        };
        let found = self.waiting.get(at).filter(|entry| named(entry));
        // Only an unknown one has another deadline than its first.
        if found.is_none() && self.unknown > 0 {
            return self.waiting.iter().find(|entry| named(entry))?.flight();
        }
        found?.flight()
    }

    /// The fenced command kept until `token`.
    pub(super) fn kept_until(&self, token: DeadlineToken) -> Option<&RetainedFlight> {
        self.fenced
            .iter()
            .find(|flight| flight.in_flight.deadline() == Some(token))
            .map(|flight| &**flight)
    }

    /// Whether `kept` may be issued again: of its topic, it is the oldest
    /// fenced one, and every command behind it has its answer. A newer value
    /// may not be overwritten, nor two change places. An older one without an
    /// answer is before it in the store, if it goes there at all.
    pub(super) fn goes_next(&self, kept: &RetainedFlight) -> bool {
        let topic = kept.topic();
        (self.fenced.iter()).all(|other| other.place >= kept.place || other.topic() != topic)
            && (self.waiting.iter())
                .all(|other| other.place() < kept.place || other.topic() != topic)
    }

    /// The SUBSCRIBE of `session`, stored, asked for the messages `asked`
    /// says, by the session of their publisher and their topic. A second issue
    /// serves `most` clients: one more is noted, for the record of the loss.
    pub(super) fn note(
        &mut self,
        session: SessionId,
        most: usize,
        asked: impl Fn(SessionId, &[u8]) -> bool,
    ) {
        let mut added = 0;
        for flight in self.flights_mut() {
            let source = flight.origin.source.session;
            // Without a second issue, or with enough clients for it.
            if flight.outdated || flight.retired || flight.noted.len() > most {
                continue;
            }
            if (flight.topic()).is_some_and(|topic| asked(source, topic.as_slice())) {
                match flight
                    .noted
                    .binary_search_by_key(&session, |note| note.session)
                {
                    // It has the previous value again.
                    Ok(at) => flight.noted[at] = Note::of(session),
                    Err(at) => {
                        flight.noted.insert(at, Note::of(session));
                        added += 1;
                    }
                }
            }
        }
        self.notes += added;
    }

    /// Whether a client is noted: rare, and asked for each message.
    pub(in crate::owner) fn has_notes(&self) -> bool {
        self.notes > 0
    }

    /// A message of `source` on `topic`, or its second issue, is for the
    /// clients `had` says. The older ones of `source` would come after it: they
    /// are not for them any more. Nor are those of the others, if it is
    /// retained and it, or one after it, is stored in the end: `place` is its
    /// place in the list.
    pub(super) fn passed_by(
        &mut self,
        source: SessionId,
        topic: &SharedBytes,
        place: Option<OperationId>,
        had: impl Fn(SessionId) -> bool,
    ) {
        let mut gone = 0;
        for flight in self.flights_mut() {
            let older = place.is_none_or(|place| flight.place < place);
            if !older || flight.topic() != Some(topic) {
                continue;
            }
            if flight.origin.source.session == source {
                gone += flight.noted.len();
                flight.noted.retain(|note| !had(note.session));
                gone -= flight.noted.len();
            } else if place.is_some() {
                for note in &mut flight.noted {
                    if note.had.is_none() && had(note.session) {
                        note.had = place;
                    }
                }
            }
        }
        self.notes -= gone;
    }

    /// `operation` publishes a later message of `source` on `topic`, that the
    /// clients noted get once it is stored.
    pub(in crate::owner) fn awaits_later(
        &mut self,
        source: SessionId,
        topic: &SharedBytes,
        operation: OperationId,
    ) {
        if self.has_notes() {
            for flight in self.flights_mut() {
                if flight.origin.source.session == source && flight.topic() == Some(topic) {
                    for note in &mut flight.noted {
                        note.awaited.push(operation);
                    }
                }
            }
        }
    }

    /// `operation` has its last answer. Stored, the older messages would come
    /// after its own for the clients that awaited it. Refused, they are still
    /// for them.
    pub(super) fn later_answered(&mut self, operation: OperationId, stored: bool) {
        if self.has_notes() {
            let mut gone = 0;
            for flight in self.flights_mut() {
                gone += flight.noted.len();
                flight.noted.retain_mut(|note| {
                    let at = note.awaited.iter().position(|later| *later == operation);
                    at.is_none_or(|at| {
                        note.awaited.remove(at);
                        !stored
                    })
                });
                gone -= flight.noted.len();
            }
            self.notes -= gone;
        }
    }

    /// The place of the last message of `topic` that is fenced and will go
    /// again.
    pub(super) fn last_to_go_again(&self, topic: &SharedBytes) -> Option<OperationId> {
        let mut last_first = self.fenced.iter().rev();
        last_first
            .find(|flight| !flight.retired && flight.topic() == Some(topic))
            .map(|flight| flight.place)
    }

    /// The receivers the answer of `operation` visits: its own, and those of
    /// the older messages it ends (`decided`), counted as those of one message
    /// at most: a step charged more than a turn grants would never run.
    pub(super) fn receivers_of(&self, operation: OperationId) -> usize {
        let Some(at) = self.at(operation) else {
            return 0;
        };
        let entry = &self.waiting[at];
        let ended = (self.fenced.iter())
            .filter(|older| older.place < entry.place() && older.topic() == entry.topic())
            .map(|older| older.targets.len())
            .sum::<usize>();
        entry.flight().map_or(0, |flight| flight.targets.len())
            + ended.min(super::routing::DEFAULT_TARGETS)
    }

    /// `flight` was submitted, for the first time or again in its place.
    /// Whether its command is wide.
    pub(super) fn submitted(&mut self, flight: Box<RetainedFlight>) -> bool {
        self.commands += 1;
        self.bytes += flight.bytes();
        let wide = is_wide(&flight.targets);
        self.wide += wide;
        for target in &flight.targets {
            *self.owed.get_or_insert_with(target.session, || 0) += 1;
        }
        self.waiting.push_back(Entry {
            operation: flight.in_flight.operation,
            deadline: flight.in_flight.deadline,
            what: Mutation::Qos0(flight),
        });
        wide == 1
    }

    /// A retained message on `topic` was admitted at QoS 1 or 2, or is a Will.
    pub(in crate::owner) fn admitted_behind(&mut self, by: &InFlight, topic: &SharedBytes) {
        if !self.is_empty() {
            self.waiting.push_back(Entry {
                operation: by.operation,
                deadline: by.deadline,
                what: Mutation::Admission(topic.clone()),
            });
        }
    }

    /// The outcome of `operation` is still unknown: `change` says until
    /// when. `false`: it is not in the list.
    pub(super) fn wait_on(
        &mut self,
        operation: OperationId,
        change: impl FnOnce(&mut InFlight),
    ) -> bool {
        let Some(at) = self.at(operation) else {
            return false;
        };
        let Mutation::Qos0(flight) = &mut self.waiting[at].what else {
            return false;
        };
        self.unknown -= usize::from(flight.unsure());
        change(&mut flight.in_flight);
        self.unknown += usize::from(flight.unsure());
        true
    }

    /// `operation` has its last answer and leaves the list. Committed, its
    /// value ends the older ones of its topic that are not. A fenced one owes
    /// no copy any more: `spared` gets those it owed.
    pub(super) fn decided(
        &mut self,
        operation: OperationId,
        committed: bool,
        spared: &mut alloc::vec::Vec<super::routing::Selected>,
    ) -> Option<Box<RetainedFlight>> {
        let at = self.at(operation)?;
        let entry = self.waiting.remove(at)?;
        if committed {
            let place = entry.place();
            // Behind it, none is older on its topic (`goes_next`).
            for older in self.waiting.iter_mut().take(at) {
                if let Mutation::Qos0(older) = &mut older.what
                    && older.topic() == entry.topic()
                {
                    older.outdated = true;
                }
            }
            for older in &mut self.fenced {
                if older.place < place && older.topic() == entry.topic() {
                    older.outdated = true;
                    let targets = core::mem::take(&mut older.targets);
                    older.spared += targets.len();
                    self.wide -= is_wide(&targets);
                    Self::owes_no_more(&mut self.owed, &targets);
                    spared.extend_from_slice(&targets);
                }
            }
        }
        let Mutation::Qos0(flight) = entry.what else {
            return None;
        };
        self.unknown -= usize::from(flight.unsure());
        self.leaves(&flight);
        Some(flight)
    }

    /// `operation` was fenced: its command is kept until `deadline`. The
    /// copies it owes are still owed.
    pub(super) fn keep(&mut self, operation: OperationId, deadline: DeadlineToken) -> bool {
        let Some(at) = self.at(operation) else {
            return false;
        };
        let Some(Entry {
            what: Mutation::Qos0(mut flight),
            ..
        }) = self.waiting.remove(at)
        else {
            return false;
        };
        self.unknown -= usize::from(flight.unsure());
        flight.in_flight.phase = CommandPhase::RejectedCertain;
        flight.in_flight.deadline = deadline;
        let at = self.fenced.partition_point(|f| f.place < flight.place);
        self.fenced.insert(at, flight);
        true
    }

    /// The command kept until `token` is kept until `deadline`.
    pub(super) fn keep_longer(&mut self, token: DeadlineToken, deadline: DeadlineToken) -> bool {
        let kept = self
            .fenced
            .iter_mut()
            .find(|flight| flight.in_flight.deadline() == Some(token));
        let found = kept.is_some();
        if let Some(flight) = kept {
            flight.in_flight.deadline = deadline;
        }
        found
    }

    /// The command kept until `token` leaves the list, for good or for its
    /// second issue (`submitted`).
    pub(super) fn release(&mut self, token: DeadlineToken) -> Option<Box<RetainedFlight>> {
        let at = self
            .fenced
            .iter()
            .position(|flight| flight.in_flight.deadline() == Some(token))?;
        let flight = self.fenced.remove(at)?;
        self.leaves(&flight);
        Some(flight)
    }

    fn leaves(&mut self, flight: &RetainedFlight) {
        self.commands -= 1;
        self.bytes -= flight.bytes();
        self.wide -= is_wide(&flight.targets);
        self.notes -= flight.noted.len();
        Self::owes_no_more(&mut self.owed, &flight.targets);
    }

    fn owes_no_more(owed: &mut SegmentedMap<SessionId, u32>, targets: &[super::routing::Selected]) {
        for target in targets {
            if let Some(count) = owed.get_mut(&target.session) {
                *count -= 1;
                if *count == 0 {
                    owed.remove(&target.session);
                }
            }
        }
    }

    /// The counts are those a walk of the commands finds, and both parts
    /// are in order.
    #[cfg(test)]
    pub(super) fn check(&self) {
        let mut owed = BTreeMap::new();
        for target in self.flights().flat_map(|flight| &flight.targets) {
            *owed.entry(target.session).or_insert(0) += 1;
        }
        assert_eq!(self.owed.len(), owed.len(), "sessions owed a copy");
        for (session, count) in &owed {
            assert_eq!(self.owed.get(session), Some(count), "{session:?}");
        }
        assert_eq!(self.commands, self.flights().count());
        let bytes = self.flights().map(RetainedFlight::bytes).sum();
        assert_eq!(self.bytes, bytes);
        let wide = self.flights().map(|flight| is_wide(&flight.targets)).sum();
        assert_eq!(self.wide, wide);
        let notes = self.flights().map(|flight| flight.noted.len()).sum();
        assert_eq!(self.notes, notes);
        let waiting = self.waiting.iter().filter_map(Entry::flight);
        assert_eq!(self.unknown, waiting.filter(|f| f.unsure()).count());
        assert!(
            self.waiting
                .iter()
                .is_sorted_by_key(|entry| entry.operation)
        );
        assert!(self.waiting.iter().is_sorted_by_key(|entry| entry.deadline));
        assert!(self.fenced.iter().is_sorted_by_key(|flight| flight.place));
    }

    /// Its only command owes a copy to each of `targets` instead.
    #[cfg(test)]
    pub(super) fn set_targets(&mut self, targets: Box<[super::routing::Selected]>) {
        let mut flight = self.waiting.pop_front().unwrap();
        let Mutation::Qos0(only) = &mut flight.what else {
            panic!("a retained admission")
        };
        self.leaves(only);
        only.targets = targets;
        let Mutation::Qos0(only) = flight.what else {
            unreachable!()
        };
        self.submitted(only);
    }
}
