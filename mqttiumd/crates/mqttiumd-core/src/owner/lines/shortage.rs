//! The memory of the messages kept here is full: who waits, and who gives some
//! back (model `MMemoryRoom`).
//!
//! A message without room waits, unanswered, at the connection of its publisher.
//! These stand in one line, and nobody passes the first one: else a long message
//! could wait for ever behind short ones. The core names a publisher once its
//! message may find room; the message is then tried again.
//!
//! A receiver that takes nothing for some time is silent, as its connection
//! shows (`Runtime` looks while somebody waits). Nobody waits for it, and it
//! gives up what it was not sent. If what it was given fills the memory, its
//! connection is to be closed. Its client may be one that reads only after its
//! own send, held here: so its message passes meanwhile, one at a time past the
//! limit.
use alloc::collections::BTreeSet;

use super::*;
use crate::contract::capacity::WakeCondition;

#[derive(Debug, Default)]
pub(super) struct Waits {
    /// The publishers, the first one first, with the bytes that their message
    /// takes.
    line: VecDeque<(ConnectionGeneration, u64)>,
    /// The first one is to be tried again without more room: it has just come
    /// first, or its receivers have changed.
    look: bool,
    /// The first one was named, and its message has not come back yet.
    named: bool,
    /// The one that passes, and whether it was named.
    passes: Option<(ConnectionGeneration, bool)>,
    /// How many have found room.
    served: u64,
    /// The silent receivers.
    silent: BTreeSet<ConnectionGeneration>,
}

impl Waits {
    fn is_first(&self, publisher: ConnectionGeneration) -> bool {
        self.line.front().is_some_and(|first| first.0 == publisher)
    }

    fn passes(&self, publisher: ConnectionGeneration) -> bool {
        self.passes.is_some_and(|(one, _)| one == publisher)
    }

    /// The first one is to be tried again, if there is one.
    pub(super) fn look(&mut self) {
        self.look = true;
    }

    /// The message of `publisher`, tried, waits for `bytes`: in its place if it
    /// has one.
    fn waits(&mut self, publisher: ConnectionGeneration, bytes: u64) {
        let passes = self.passes.take_if(|(one, _)| *one == publisher).is_some();
        if !passes && !self.is_first(publisher) {
            self.line.push_back((publisher, bytes));
        }
        if let Some(first) = self.line.front_mut().filter(|first| first.0 == publisher) {
            first.1 = bytes;
            (self.look, self.named) = (false, false);
        }
    }

    /// The message of `publisher` waits here no more.
    fn leaves(&mut self, publisher: ConnectionGeneration) {
        let passes = self.passes.take_if(|(one, _)| *one == publisher).is_some();
        if self.is_first(publisher) {
            self.line.pop_front();
            self.served += u64::from(!passes);
            (self.look, self.named) = (true, false);
        } else {
            self.line.retain(|(one, _)| *one != publisher);
        }
        if self.line.is_empty() {
            self.silent.clear();
        }
    }

    /// A connection is over: nobody publishes there, nor receives.
    pub(super) fn ends(&mut self, generation: ConnectionGeneration) {
        if !self.line.is_empty() {
            self.leaves(generation);
            self.silent.remove(&generation);
            self.look = true;
        }
    }
}

impl Lines {
    /// The publisher of `input`, if it is a message that was named.
    pub(in crate::owner) fn waited(&self, input: Option<&Input>) -> Option<ConnectionGeneration> {
        match input {
            Some(&Input::Packet {
                connection,
                packet: InboundPacket::Publish { .. },
                ..
            }) if self.waits.is_first(connection) || self.waits.passes(connection) => {
                Some(connection)
            }
            _ => None,
        }
    }

    /// A step has ended with `result`, and has left `input` if it was refused.
    /// One that lacks something else than room holds nobody here meanwhile.
    pub(in crate::owner) fn stepped(
        &mut self,
        waited: Option<ConnectionGeneration>,
        input: Option<&Input>,
        result: &StepResult,
    ) {
        if let StepResult::NeedCapacity { need, .. } = result
            && need.wake == WakeCondition::ReceiversReady
            && let Some(Input::Packet { connection, .. }) = input
        {
            self.waits.waits(*connection, need.amount);
        } else if let Some(publisher) = waited {
            self.waits.leaves(publisher);
        }
    }

    /// Whether the first one is to be named.
    fn first_is_woken(&self) -> bool {
        let Waits {
            line, look, named, ..
        } = &self.waits;
        let first = line.front().filter(|_| !named);
        first.is_some_and(|&(_, bytes)| *look || self.room.has_room(bytes))
    }

    /// The bytes that the message of the first one takes, if it was tried since
    /// anything changed and has no room.
    fn lacks(&self) -> Option<u64> {
        let first = self.waits.line.front().filter(|_| !self.waits.named);
        first
            .filter(|_| !self.first_is_woken())
            .map(|&(_, bytes)| bytes)
    }

    /// What has to come back before `bytes` have room.
    fn missing(&self, bytes: u64) -> u64 {
        let MemoryRoom { limit, taken, .. } = self.room;
        let above = taken.bytes.saturating_sub(limit / 2);
        above.min(taken.bytes.saturating_add(bytes).saturating_sub(limit))
    }
}

impl MemoryLine {
    /// What it keeps in memory, once its connection has got to `gone`. A content
    /// counts for each connection that has it.
    fn keeps(&self, gone: OutputMark) -> u64 {
        let (messages, bytes) = self.given.since(gone);
        let held = self.held.iter().map(|(_, place)| place);
        let places = self.waiting.iter().chain(held);
        places.fold(
            u64::from(messages) * RECEIVER_BYTES + bytes,
            |bytes, place| bytes + RECEIVER_BYTES + place.content.carried(),
        )
    }
}

impl Owner {
    /// The message of `publisher` has room for its receivers `targets`, or it
    /// waits. If all of them are silent they lose it instead. So do those of a
    /// Will, whose `publisher` is gone.
    pub(in crate::owner) fn find_line_room(
        &self,
        publisher: Option<ConnectionGeneration>,
        targets: &mut Vec<LineTarget>,
        (topic, payload, _, properties): Message<'_>,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        if targets.is_empty() {
            return Ok(());
        }
        let Lines { room, waits, .. } = &self.lines;
        let part = RECEIVER_BYTES + (topic.len() + properties.most()) as u64;
        let bytes = payload.len() as u64 + targets.len() as u64 * part;
        let has_room = room.has_room(bytes);
        if let Some(publisher) = publisher {
            if waits.passes(publisher) && room.taken.bytes <= room.limit {
                return Ok(());
            }
            let has_turn = waits.line.is_empty() || waits.is_first(publisher);
            let silent = |to: &LineTarget| waits.silent.contains(&to.connection.generation);
            if !has_turn || !has_room && !targets.iter().all(silent) {
                return Err(Stop::Need(CapacityNeed {
                    resource: Resource::PayloadBytes,
                    amount: bytes,
                    wake: WakeCondition::ReceiversReady,
                }));
            }
        }
        if !has_room {
            for to in targets.drain(..) {
                lose(draft, to.connection.session, LineLoss::QueueFull);
            }
        }
        Ok(())
    }

    /// Whether `next_woken_publisher` names one.
    #[inline]
    #[must_use]
    pub fn publishers_are_woken(&self) -> bool {
        let passes = self.lines.waits.passes;
        self.lines.first_is_woken() || passes.is_some_and(|(_, named)| !named)
    }

    /// A connection whose PUBLISH is to be tried again. It was handed back for
    /// `WakeCondition::ReceiversReady`, and may be once more.
    pub fn next_woken_publisher(&mut self) -> Option<ConnectionGeneration> {
        let woken = self.lines.first_is_woken();
        let waits = &mut self.lines.waits;
        if woken {
            waits.named = true;
            return waits.line.front().map(|first| first.0);
        }
        let (publisher, named) = waits.passes.as_mut().filter(|(_, named)| !named)?;
        *named = true;
        Some(*publisher)
    }

    /// How many messages have waited and found room, and the bytes that the next
    /// one lacks. None if nobody waits, or if one is named.
    #[inline]
    #[must_use]
    pub fn lines_lack_room(&self) -> Option<(u64, u64)> {
        let bytes = self.lines.lacks()?;
        Some((self.lines.waits.served, self.lines.missing(bytes)))
    }

    /// The connections that have a line, and what each keeps in memory, by how
    /// far it says that it has `gone`.
    pub fn line_holders(
        &self,
        gone: impl Fn(ConnectionKey) -> Option<OutputMark>,
    ) -> impl Iterator<Item = Holder> {
        self.sessions.as_slice().iter().filter_map(move |row| {
            let connection = ConnectionKey {
                session: row.id,
                generation: row.connection?,
            };
            let line = self.lines.of.get(&connection.generation)?;
            let bytes = line.keeps(gone(connection).unwrap_or(line.gone));
            let room = Room { bytes, places: 0 };
            Some(Holder { connection, room })
        })
    }

    /// While a message lacks room: the clients that take nothing are those of
    /// `silent`, no others. They give up all that they were not sent; `empties`
    /// does it at their connection, and says how many. Returns whether there was
    /// something.
    pub fn lines_are_silent(
        &mut self,
        silent: BTreeSet<ConnectionGeneration>,
        mut empties: impl FnMut(ConnectionGeneration) -> u64,
    ) -> bool {
        let mut some = false;
        for &generation in &silent {
            let Some(line) = self.lines.of.get_mut(&generation) else {
                continue;
            };
            let session = line.session;
            let held = line.held.drain(..).map(|(_, place)| place);
            let mut count = empties(generation);
            for place in line.waiting.drain(..).chain(held) {
                self.lines.room.comes_back(place.content.leave_exchanges());
                count += 1;
            }
            if count != 0 {
                self.line_loses(session, LineLoss::QueueFull, count);
                some = true;
            }
        }
        let waits = &mut self.lines.waits;
        waits.look |= !silent.is_subset(&waits.silent);
        waits.silent = silent;
        some
    }

    /// The first message would lack room even with all that the clients that take
    /// something give back: what is missing, and the silent ones that keep the
    /// rest. If one of these publishes, its message may pass.
    pub fn line_shortage(
        &mut self,
        gone: impl Fn(ConnectionKey) -> Option<OutputMark>,
    ) -> Option<(Room, Vec<Holder>)> {
        let bytes = self.lines.lacks()?;
        let silent = &self.lines.waits.silent;
        let keeps =
            |one: &Holder| one.room.bytes != 0 && silent.contains(&one.connection.generation);
        let holders: Vec<_> = self.line_holders(gone).filter(keeps).collect();
        let kept = holders.iter().map(|holder| holder.room.bytes).sum::<u64>();
        let Lines { room, waits, .. } = &mut self.lines;
        if room.has_beside(kept.min(room.taken.bytes), bytes) {
            return None;
        }
        if waits.passes.is_none() && room.taken.bytes <= room.limit {
            let of = |holder: &Holder| holder.connection.generation;
            let holders: BTreeSet<_> = holders.iter().map(of).collect();
            let mut line = waits.line.iter().map(|(publisher, _)| *publisher);
            let one = line.find(|publisher| holders.contains(publisher));
            waits.passes = one.map(|one| (one, false));
        }
        let bytes = self.lines.missing(bytes);
        Some((Room { bytes, places: 0 }, holders))
    }
}
