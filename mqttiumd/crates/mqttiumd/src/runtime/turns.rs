//! Sessions that wait for a turn, each once, the oldest first. One that
//! ends while it waits leaves at the cost of its own place, however many
//! wait with it.

use super::SessionId;
use mqttiumd_contract::flat_map::SegmentedMap;
use mqttiumd_contract::ids::{ConnectionGeneration, EffectId};
use std::collections::BTreeMap;
use std::time::Instant;

pub(crate) struct Turns {
    /// The sessions that wait, by the place each took.
    order: BTreeMap<u64, SessionId>,
    /// The place of each session that waits.
    places: SegmentedMap<SessionId, u64>,
    next: u64,
}

impl Turns {
    pub(crate) fn new(sessions: usize) -> Self {
        Self {
            order: BTreeMap::new(),
            places: SegmentedMap::with_limit(sessions),
            next: 0,
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.order.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// Whether `session` waits. Tests.
    #[cfg(test)]
    pub(crate) fn contains(&self, session: &SessionId) -> bool {
        self.places.contains_key(session)
    }

    /// The session that has waited longest, and its place.
    fn first(&self) -> Option<(u64, SessionId)> {
        self.order
            .first_key_value()
            .map(|(&place, &session)| (place, session))
    }

    /// A place behind the others.
    fn take_place(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// `session` waits behind the others, unless it waits already.
    pub(crate) fn push_back(&mut self, session: SessionId) {
        if self.places.contains_key(&session) {
            return;
        }
        let place = self.take_place();
        self.insert(session, place);
    }

    fn insert(&mut self, session: SessionId, place: u64) {
        self.places.insert(session, place);
        self.order.insert(place, session);
    }

    /// The session that has waited longest, which waits no more.
    pub(crate) fn pop_front(&mut self) -> Option<SessionId> {
        let (_, session) = self.order.pop_first()?;
        self.places.remove(&session);
        Some(session)
    }

    /// `session`, if it waits, waits no more. Returns its place.
    pub(crate) fn remove(&mut self, session: &SessionId) -> Option<u64> {
        let place = self.places.remove(session)?;
        self.order.remove(&place);
        Some(place)
    }
}

/// The sessions that wait to read stored work, in the order they asked. Only
/// the first may read: it waits for a permit, then for room for its page. A
/// session keeps its place until its page has come: one that was empty for
/// want of bytes is asked for again before the reads of those behind it. One
/// that has no connection when it comes first has no turn either: it goes out
/// (`Runtime::offer_first_reader`).
#[derive(Debug)]
pub(crate) struct ReadLine {
    waiting: Turns,
    /// The last read of each session whose page is to come, or came empty.
    reading: BTreeMap<SessionId, Reading>,
    /// The bytes that the first did not find, on its connection of then.
    refused: Option<(Option<ConnectionGeneration>, u64)>,
    /// Since when the first waits for room, whoever it is, and no read was
    /// asked for nor came.
    unserved: Option<Instant>,
}

#[derive(Debug)]
struct Reading {
    read: EffectId,
    connection: Option<ConnectionGeneration>,
    place: u64,
}

impl ReadLine {
    pub(crate) fn new(sessions: usize) -> Self {
        Self {
            waiting: Turns::new(sessions),
            reading: BTreeMap::new(),
            refused: None,
            unserved: None,
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Whether `session` waits, and how many do. Tests.
    #[cfg(test)]
    pub(crate) fn contains(&self, session: &SessionId) -> bool {
        self.waiting.contains(session)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.waiting.len()
    }

    /// The place `session` kept on its `connection`.
    fn kept(&self, session: SessionId, connection: Option<ConnectionGeneration>) -> Option<u64> {
        self.reading
            .get(&session)
            .filter(|kept| kept.connection == connection)
            .map(|kept| kept.place)
    }

    /// Whether `session` may read stored work now on its `connection`: none
    /// waits before it.
    pub(crate) fn may_read(
        &self,
        session: SessionId,
        connection: impl FnOnce() -> Option<ConnectionGeneration>,
    ) -> bool {
        self.waiting.first().is_none_or(|(place, first)| {
            first == session
                || self
                    .kept(session, connection())
                    .is_some_and(|kept| kept < place)
        })
    }

    /// The session that waits first.
    pub(crate) fn first(&self) -> Option<SessionId> {
        self.waiting.first().map(|(_, first)| first)
    }

    /// Whether `session` is the one that waits first.
    pub(crate) fn is_first(&self, session: SessionId) -> bool {
        self.first() == Some(session)
    }

    /// The session to offer its work to. One that found no room is offered it
    /// again once its bytes `fit`, or if its connection is another: it may
    /// have nothing to read any more.
    pub(crate) fn to_offer(
        &self,
        connection_of: impl FnOnce(SessionId) -> Option<ConnectionGeneration>,
        fit: impl FnOnce(u64) -> bool,
    ) -> Option<SessionId> {
        let (_, first) = self.waiting.first()?;
        self.refused
            .is_none_or(|(connection, bytes)| fit(bytes) || connection_of(first) != connection)
            .then_some(first)
    }

    /// The read of `session` is refused on its `connection`: it waits, at the
    /// place it kept or behind the others.
    pub(crate) fn wait(&mut self, session: SessionId, connection: Option<ConnectionGeneration>) {
        match self.kept(session, connection) {
            Some(place) if !self.waiting.places.contains_key(&session) => {
                self.waiting.insert(session, place);
            }
            _ => self.waiting.push_back(session),
        }
        self.reading.remove(&session);
        if self.is_first(session) {
            self.refused = None;
        }
    }

    /// The first, on its `connection`, found no room for `bytes`.
    pub(crate) fn refused(&mut self, connection: Option<ConnectionGeneration>, bytes: u64) {
        self.refused = Some((connection, bytes));
        self.unserved.get_or_insert_with(crate::mono::now);
    }

    /// Whether the first waits for room.
    pub(crate) fn waits_for_room(&self) -> bool {
        self.refused.is_some()
    }

    /// The bytes that the first waits for, if it waits for room.
    #[inline]
    pub(crate) fn lacks_room(&self) -> Option<u64> {
        self.refused.map(|(_, bytes)| bytes)
    }

    /// Since when the first waits for room: one that leaves changes nothing
    /// for those behind it. None while a read that `holds_room` is under way,
    /// however long the store takes.
    pub(crate) fn unserved(&self, holds_room: bool) -> Option<Instant> {
        self.unserved.filter(|_| !holds_room)
    }

    /// The `read` of `session` is asked for on its `connection`.
    pub(crate) fn begin(
        &mut self,
        session: SessionId,
        connection: Option<ConnectionGeneration>,
        read: EffectId,
    ) {
        let place = self
            .waiting
            .remove(&session)
            .or_else(|| self.kept(session, connection))
            .unwrap_or_else(|| self.waiting.take_place());
        self.refused = None;
        self.unserved = None;
        self.reading.insert(
            session,
            Reading {
                read,
                connection,
                place,
            },
        );
    }

    /// The page of the `read` of `session` came, `again` if it is to be read
    /// again for want of bytes: its place is kept then.
    pub(crate) fn end(&mut self, session: SessionId, read: EffectId, again: bool) {
        if let Some(since) = &mut self.unserved {
            *since = crate::mono::now();
        }
        if !again
            && self
                .reading
                .get(&session)
                .is_some_and(|last| last.read == read)
        {
            self.reading.remove(&session);
        }
    }

    /// `session` does not wait any more.
    pub(crate) fn leave(&mut self, session: SessionId) {
        if self.is_first(session) {
            self.refused = None;
        }
        self.waiting.remove(&session);
        self.reading.remove(&session);
        if self.waiting.is_empty() {
            self.unserved = None;
        }
    }
}

impl std::fmt::Debug for Turns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.order.values()).finish()
    }
}

#[cfg(test)]
impl<const N: usize> PartialEq<[SessionId; N]> for Turns {
    fn eq(&self, other: &[SessionId; N]) -> bool {
        self.order.values().eq(other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId, RunEpoch};

    /// Against a plain list searched from end to end: the same sessions
    /// wait, in the same order, whatever joins, takes its turn, leaves or
    /// comes back.
    #[test]
    fn the_turns_are_those_of_a_plain_list() {
        let mut turns = Turns::new(16);
        let mut list: Vec<SessionId> = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..20_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let session = SessionId::new(state >> 32 & 31);
            match state % 5 {
                0 | 1 => {
                    turns.push_back(session);
                    if !list.contains(&session) {
                        list.push(session);
                    }
                }
                2 => {
                    let first = (!list.is_empty()).then(|| list.remove(0));
                    assert_eq!(turns.pop_front(), first);
                }
                _ => {
                    list.retain(|s| *s != session);
                    turns.remove(&session);
                }
            }
            assert!(turns.order.values().eq(&list), "{turns:?} for {list:?}");
            assert_eq!((turns.len(), turns.places.len()), (list.len(), list.len()));
            assert_eq!(turns.is_empty(), list.is_empty());
            assert_eq!(turns.contains(&session), list.contains(&session));
        }
    }

    const ON: Option<ConnectionGeneration> = Some(ConnectionGeneration::new(1));
    const NEXT: Option<ConnectionGeneration> = Some(ConnectionGeneration::new(2));

    /// The read `n`.
    fn read(n: u64) -> EffectId {
        EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(1),
            sequence: EffectSeq::new(n),
        }
    }

    /// Only the first reads, and one whose page was empty for want of bytes
    /// goes back before those that asked after it.
    #[test]
    fn a_page_empty_for_want_of_bytes_keeps_the_place_of_its_session() {
        let [a, b, c] = [1, 2, 3].map(SessionId::new);
        let mut line = ReadLine::new(8);
        assert!(line.may_read(a, || ON));
        line.begin(a, ON, read(1));
        assert!(line.may_read(b, || ON), "nobody waits");
        line.wait(b, ON);
        line.wait(c, ON);
        assert!(line.may_read(b, || ON) && !line.may_read(c, || ON));
        // Its page was empty: `a` goes before `b`, which waited already.
        line.end(a, read(1), true);
        assert!(line.may_read(a, || ON));
        line.wait(a, ON);
        assert!(!line.may_read(b, || ON));
        line.refused(ON, 7);
        assert_eq!(line.to_offer(|_| ON, |bytes| bytes < 7), None, "no room");
        assert_eq!(line.to_offer(|_| ON, |bytes| bytes == 7), Some(a));
        assert_eq!(line.to_offer(|_| None, |_| false), Some(a), "it is gone");
        line.begin(a, ON, read(2));
        assert_eq!(line.to_offer(|_| ON, |_| false), Some(b), "the next one");
        line.end(a, read(2), false);
        assert!(!line.may_read(a, || ON), "it asks after the others now");
        line.refused(ON, 8);
        line.leave(b);
        assert_eq!(line.to_offer(|_| ON, |_| false), Some(c));
        line.leave(c);
        assert!(line.is_empty() && line.may_read(a, || ON) && !line.waits_for_room());
    }

    /// Of two sessions whose pages were empty, the one that began to wait first
    /// goes first, whichever page came last.
    #[test]
    fn two_empty_pages_leave_their_sessions_in_order() {
        let [a, b] = [1, 2].map(SessionId::new);
        let mut line = ReadLine::new(8);
        line.wait(a, ON);
        line.wait(b, ON);
        line.begin(a, ON, read(1));
        line.begin(b, ON, read(2));
        line.end(a, read(1), true);
        line.wait(a, ON);
        line.refused(ON, 7);
        line.end(b, read(2), true);
        assert!(!line.may_read(b, || ON));
        line.wait(b, ON);
        assert!(line.is_first(a), "{line:?}");
    }

    /// The place of a session whose page was empty ends with its connection,
    /// and the page of an earlier connection does not end that of the next.
    #[test]
    fn a_place_is_that_of_one_connection() {
        let [a, b] = [1, 2].map(SessionId::new);
        let mut line = ReadLine::new(8);
        line.begin(a, ON, read(1));
        line.wait(b, ON);
        line.end(a, read(1), true);
        assert!(line.may_read(a, || ON));
        assert!(!line.may_read(a, || NEXT), "it came back, and goes first");

        line.begin(b, ON, read(2));
        line.begin(a, NEXT, read(3));
        line.end(b, read(2), false);
        line.wait(b, ON);
        line.end(a, read(1), false);
        line.end(a, read(3), true);
        assert!(line.may_read(a, || NEXT), "an earlier page took its place");
    }
}
