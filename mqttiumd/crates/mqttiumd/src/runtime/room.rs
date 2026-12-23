//! The room of the outgoing messages comes back as the clients take what
//! they are given. While some is missing, a note says who holds it and how
//! far each had got. Those that hardly advance after it are asked to try once
//! more, then closed.

use super::turns::ReadLine;
use crate::net::OutputProgress;
use mqttiumd_contract::ids::{ConnectionGeneration, ConnectionKey};
use mqttiumd_core::owner::{Holder, Owner, Room};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// How long the clients have to give room back.
pub(crate) const ROOM_WAIT: Duration = Duration::from_secs(2);

/// How long a connection that was asked to try its write again has for it.
const TRY_WAIT: Duration = Duration::from_millis(100);

/// A look that comes later than that after its instant: the broker itself was
/// stopped, and gave its clients nothing to take.
const STOPPED: Duration = Duration::from_secs(1);

/// A client that takes less in that time is silent: it is not even a segment.
const SILENT_BYTES: u64 = 1024;

/// What the owner of a part asks of its connections.
pub(crate) trait Outputs {
    /// How far `connection` has got. None if it is gone.
    fn progress(&self, connection: ConnectionKey) -> Option<OutputProgress>;
    /// `connection` tries its write again. The system says that a socket takes
    /// bytes again only once a third of its buffer has left: a client that
    /// reads can be seen for seconds without one taken.
    fn try_again(&self, connection: ConnectionKey);
    /// `connection` ends, unless its first `queued` frames have left.
    fn end(&self, connection: ConnectionKey, queued: u64);
}

/// The two parts, and when the read that waits for room looks again.
#[derive(Debug, Default)]
pub(crate) struct RoomWatch {
    pages: RoomNote,
    qos0: RoomNote,
    next: Option<Instant>,
}

impl RoomWatch {
    /// A read of stored work found no room: the next look is now.
    pub(crate) fn read_refused(&mut self) {
        self.next = None;
    }

    /// The next look, if the first read of `line` waits for room.
    pub(crate) fn due(&self, line: &ReadLine) -> Option<Instant> {
        line.lacks_room().and(self.next)
    }

    /// The next look is at `at`. Tests.
    #[cfg(test)]
    pub(crate) fn look_at(&mut self, at: Instant) {
        self.next = Some(at);
    }

    /// Looks for the room that a QoS 0 message lacked, or that the first read
    /// of `line` waits for.
    #[inline]
    pub(crate) fn look(&mut self, owner: &mut Owner, line: &ReadLine, outputs: &impl Outputs) {
        if let Some(missing) = owner.take_qos0_lack() {
            let holders = || owner.qos0_holders();
            (self.qos0).look(crate::mono::now(), missing, false, holders, outputs);
        }
        if let Some(bytes) = line.lacks_room() {
            self.look_for_page(owner, line, bytes, outputs);
        }
    }

    /// Whether the read that waits looks `now`. If the broker was stopped, it
    /// judges nobody: it takes another note.
    fn is_due(&mut self, now: Instant) -> bool {
        if self.next.is_some_and(|next| now > next + STOPPED) {
            self.pages = RoomNote::default();
        }
        self.next.is_none_or(|next| now >= next)
    }

    #[cold]
    fn look_for_page(
        &mut self,
        owner: &Owner,
        line: &ReadLine,
        bytes: u64,
        outputs: &impl Outputs,
    ) {
        let now = crate::mono::now();
        if !self.is_due(now) {
            return;
        }
        let next = owner.page_lack(bytes).map(|missing| {
            let unserved = line.unserved(owner.reads_hold_room());
            let everyone = unserved.is_some_and(|since| now >= since + ROOM_WAIT);
            let holders = || owner.page_holders();
            (self.pages).look(now, missing, everyone, holders, outputs)
        });
        self.next = Some(next.unwrap_or(now + ROOM_WAIT));
    }
}

/// Who held the room of a part when some was missing, and how far each had
/// got.
#[derive(Debug, Default)]
struct RoomNote {
    /// When it can serve.
    serves: Option<Instant>,
    /// Whether those that hardly advanced were asked to try again.
    asked: bool,
    held: BTreeMap<ConnectionGeneration, Noted>,
}

#[derive(Debug)]
struct Noted {
    output: OutputProgress,
    /// Whether it was closed for its room.
    closed: bool,
}

impl RoomNote {
    /// Room is `missing`. A note that is old enough serves, once the silent
    /// ones had one more try, until those it names cannot give the room; then
    /// another is taken. Returns when to look again.
    fn look(
        &mut self,
        now: Instant,
        missing: Room,
        everyone: bool,
        holders: impl FnOnce() -> Vec<Holder>,
        outputs: &impl Outputs,
    ) -> Instant {
        if let Some(serves) = self.serves
            && now < serves
        {
            return serves;
        }
        let holders: Vec<_> = (holders().into_iter())
            .filter_map(|holder| Some((holder, outputs.progress(holder.connection)?)))
            .collect();
        let late = self.late(&holders);
        if !std::mem::replace(&mut self.asked, true) {
            let mut silent = (late.iter())
                .filter(|(advanced, _)| advanced.is_some_and(|bytes| bytes < SILENT_BYTES))
                .peekable();
            if silent.peek().is_some() {
                silent.for_each(|(_, holder)| outputs.try_again(holder.connection));
                self.serves = Some(now + TRY_WAIT);
                return now + TRY_WAIT;
            }
        }
        if !self.close(missing, everyone, late, outputs) {
            self.serves = Some(now + ROOM_WAIT);
            self.asked = false;
            self.held = (holders.iter())
                .filter(|(_, output)| output.written < output.queued)
                .map(|&(holder, output)| {
                    let closed = false;
                    (holder.connection.generation, Noted { output, closed })
                })
                .collect();
        }
        now + ROOM_WAIT
    }

    /// Those of the note that have not written yet all they had then, and the
    /// bytes each has taken since, the least first: none for one that was
    /// closed and is not gone yet.
    fn late<'a>(&self, holders: &'a [(Holder, OutputProgress)]) -> Vec<(Option<u64>, &'a Holder)> {
        let mut late: Vec<_> = (holders.iter())
            .filter_map(|(holder, output)| {
                let noted = self.held.get(&holder.connection.generation)?;
                let advanced = output.taken.saturating_sub(noted.output.taken);
                (output.written < noted.output.queued)
                    .then_some(((!noted.closed).then_some(advanced), holder))
            })
            .collect();
        late.sort_by_key(|(advanced, _)| *advanced);
        late
    }

    /// Closes the first ones of `late` until they make the room that is
    /// `missing`: the silent ones, or `everyone`. One closed before counts.
    /// Returns whether they make it.
    fn close(
        &mut self,
        mut missing: Room,
        everyone: bool,
        late: Vec<(Option<u64>, &Holder)>,
        outputs: &impl Outputs,
    ) -> bool {
        for (advanced, holder) in late {
            if let Some(advanced) = advanced {
                if advanced >= SILENT_BYTES && !everyone {
                    return false;
                }
                if let Some(noted) = self.held.get_mut(&holder.connection.generation) {
                    outputs.end(holder.connection, noted.output.queued);
                    noted.closed = true;
                }
            }
            missing.bytes = missing.bytes.saturating_sub(holder.room.bytes);
            missing.places = missing.places.saturating_sub(holder.room.places);
            if missing == Room::default() {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::ids::SessionId;
    use std::cell::{Cell, RefCell};

    /// Connections that hold room, by the number of their session.
    #[derive(Default)]
    struct Clients {
        held: RefCell<BTreeMap<u64, (u64, OutputProgress)>>,
        /// The bytes a client takes if it is asked to try again.
        pending: RefCell<BTreeMap<u64, u64>>,
        tried: RefCell<Vec<u64>>,
        ended: RefCell<Vec<u64>>,
        /// Whether one that is closed is gone at once.
        gone: Cell<bool>,
    }

    impl Clients {
        /// `client` holds `bytes` more, that it has to write.
        fn given(&self, client: u64, bytes: u64) {
            let mut held = self.held.borrow_mut();
            let (room, output) = held.entry(client).or_default();
            *room += bytes;
            output.queued += 1;
        }

        fn takes(&self, client: u64, bytes: u64) {
            self.held.borrow_mut().get_mut(&client).unwrap().1.taken += bytes;
        }

        /// It has written all it was given, but for `bytes` given since.
        fn wrote(&self, client: u64, bytes: u64) {
            let mut held = self.held.borrow_mut();
            let (room, output) = held.get_mut(&client).unwrap();
            output.written = output.queued;
            *room = bytes;
            output.queued += u64::from(bytes > 0);
        }

        fn holders(&self) -> Vec<Holder> {
            let held = self.held.borrow();
            let holder = |(&client, &(bytes, _)): (&u64, &(u64, _))| Holder {
                connection: ConnectionKey {
                    session: SessionId::new(client),
                    generation: ConnectionGeneration::new(client),
                },
                room: Room { bytes, places: 0 },
            };
            held.iter().map(holder).collect()
        }

        fn bytes(&self) -> u64 {
            self.held.borrow().values().map(|(bytes, _)| bytes).sum()
        }

        /// Those that were closed since this was last asked.
        fn ended(&self) -> Vec<u64> {
            self.ended.take()
        }
    }

    impl Outputs for Clients {
        fn progress(&self, connection: ConnectionKey) -> Option<OutputProgress> {
            let held = self.held.borrow();
            held.get(&connection.session.get())
                .map(|(_, output)| *output)
        }

        fn try_again(&self, connection: ConnectionKey) {
            let client = connection.session.get();
            self.tried.borrow_mut().push(client);
            let bytes = self.pending.borrow_mut().remove(&client);
            self.takes(client, bytes.unwrap_or(0));
        }

        fn end(&self, connection: ConnectionKey, queued: u64) {
            let client = connection.session.get();
            let output = self.held.borrow()[&client].1;
            assert!(output.written < queued && queued <= output.queued);
            self.ended.borrow_mut().push(client);
            if self.gone.get() {
                self.held.borrow_mut().remove(&client);
            }
        }
    }

    const KIB: u64 = 1024;
    const MS: Duration = Duration::from_millis(1);

    /// A note, its clients, and the instant it is looked at.
    struct World {
        note: RoomNote,
        clients: Clients,
        now: Instant,
    }

    impl World {
        fn new(held: &[u64]) -> Self {
            let clients = Clients::default();
            for (client, &bytes) in (1..).zip(held) {
                clients.given(client, bytes);
            }
            Self {
                note: RoomNote::default(),
                clients,
                now: Instant::now(),
            }
        }

        /// `missing` bytes lack `later`. Returns those closed, once those that
        /// are asked to try again did, and how long after it the next look is.
        fn look(&mut self, later: Duration, missing: u64, everyone: bool) -> (Vec<u64>, Duration) {
            let asked = self.clients.tried.borrow().len();
            let (closed, next) = self.look_once(later, missing, everyone);
            if self.clients.tried.borrow().len() == asked {
                return (closed, next);
            }
            assert_eq!((closed, next), (vec![], TRY_WAIT));
            self.look_once(TRY_WAIT, missing, everyone)
        }

        fn look_once(
            &mut self,
            later: Duration,
            missing: u64,
            everyone: bool,
        ) -> (Vec<u64>, Duration) {
            self.now += later;
            let missing = Room {
                bytes: missing,
                places: 0,
            };
            let clients = &self.clients;
            let holders = || clients.holders();
            let next = (self.note).look(self.now, missing, everyone, holders, clients);
            (self.clients.ended(), next - self.now)
        }
    }

    /// Once the note is 2 s old, those that took nothing are closed, then one
    /// that takes a byte from time to time, no more than it takes. One that
    /// reads slowly is not.
    #[test]
    fn those_that_hardly_advance_are_closed_first() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB, 64 * KIB]);
        assert_eq!(world.look(MS, 100 * KIB, false), (vec![], ROOM_WAIT));
        let early = ROOM_WAIT - MS;
        world.clients.takes(1, 40 * KIB);
        world.clients.takes(2, 1);
        assert_eq!(world.look(early, 100 * KIB, false), (vec![], MS));
        assert_eq!(world.look(MS, 100 * KIB, false).0, [3, 4]);

        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.look(MS, 100 * KIB, false);
        world.clients.takes(1, SILENT_BYTES);
        world.clients.takes(2, SILENT_BYTES - 1);
        assert_eq!(world.look(ROOM_WAIT, 192 * KIB, false).0, [3, 2]);
    }

    /// One that reads without a stop is seen without a byte taken, beside one
    /// that takes a byte from time to time: it takes some once it is asked to
    /// try again, and only the other is closed. A note asks once.
    #[test]
    fn one_that_takes_bytes_when_it_tries_again_is_not_silent() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.look(MS, 60 * KIB, false);
        world.clients.pending.borrow_mut().insert(1, SILENT_BYTES);
        world.clients.takes(2, 2);
        world.clients.takes(3, 3);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, false).0, [2]);
        world.clients.held.borrow_mut().remove(&2);
        assert_eq!(world.look(MS, 60 * KIB, false).0, [3]);
        assert_eq!(world.clients.tried.take(), [1, 2, 3]);
    }

    /// Those that advance are closed when no read is served any more, the
    /// least advanced first.
    #[test]
    fn those_that_advance_are_closed_when_nothing_else_does_it() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.look(MS, 100 * KIB, true);
        world.clients.takes(1, 50 * KIB);
        world.clients.takes(2, 9 * KIB);
        world.clients.takes(3, 20 * KIB);
        assert_eq!(world.look(ROOM_WAIT, 100 * KIB, true).0, [2, 3]);
    }

    /// One that was closed counts until it is gone: nobody else is closed for
    /// the same need, nor is it closed twice.
    #[test]
    fn a_closed_connection_counts_until_it_is_gone() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        world.look(MS, 60 * KIB, false);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, false).0, [1]);
        assert!(world.look(MS, 60 * KIB, false).0.is_empty());
        world.clients.held.borrow_mut().remove(&1);
        assert_eq!(world.look(MS, 60 * KIB, false).0, [2]);
    }

    /// The broker was stopped, and its clients took nothing meanwhile: those
    /// that hold the room have 2 s again.
    #[test]
    fn a_look_that_comes_long_after_its_instant_judges_nobody() {
        let mut world = World::new(&[64 * KIB]);
        world.look(MS, 60 * KIB, true);
        let mut watch = RoomWatch {
            pages: std::mem::take(&mut world.note),
            next: Some(world.now + ROOM_WAIT),
            ..RoomWatch::default()
        };
        assert!(!watch.is_due(world.now + ROOM_WAIT - MS));
        assert!(watch.is_due(world.now + ROOM_WAIT + STOPPED));
        assert!(watch.pages.serves.is_some());
        let late = ROOM_WAIT + STOPPED + MS;
        assert!(watch.is_due(world.now + late));
        world.note = watch.pages;
        assert_eq!(world.look(late, 60 * KIB, true), (vec![], ROOM_WAIT));
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true).0, [1]);
    }

    /// A page was on its way when the note was taken: its client had written
    /// all it had then, and takes a byte from time to time since. The next
    /// note names it.
    #[test]
    fn a_content_given_after_the_note_is_for_the_next_one() {
        let mut world = World::new(&[64 * KIB]);
        world.look(MS, 60 * KIB, true);
        world.clients.wrote(1, 1024 * KIB);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true), (vec![], ROOM_WAIT));
        world.clients.takes(1, 1);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true).0, [1]);
    }

    /// While reads are served, a room that is always full closes nobody who
    /// advances, however old the note is.
    #[test]
    fn a_full_room_that_moves_closes_nobody() {
        let mut world = World::new(&[64 * KIB; 8]);
        for _ in 0..100 {
            for client in 1..=8 {
                world.clients.takes(client, 5 * KIB);
            }
            let (closed, next) = world.look(ROOM_WAIT + MS, 10 * KIB, false);
            assert_eq!((closed, next), (vec![], ROOM_WAIT));
        }
    }

    /// A thousand clients that take nothing hold the room. The first read
    /// waits 2 s; the same note then serves all the others without a wait.
    #[test]
    fn a_thousand_silent_clients_cost_one_wait() {
        let mut world = World::new(&[8 * KIB; 1_000]);
        world.clients.gone.set(true);
        let (limit, page) = (world.clients.bytes(), 64 * KIB);
        let begun = world.now;
        let (mut served, mut closed) = (0, 0);
        while world.clients.bytes() > 0 {
            // Each page is written, and leaves its room to the next.
            let missing = (world.clients.bytes() + page).saturating_sub(limit);
            if missing == 0 {
                served += 1;
                // Its place is taken by one more that does not read.
                let client = 1_000 + served;
                world.clients.given(client, page);
                continue;
            }
            let (ended, next) = world.look(Duration::ZERO, missing + limit / 16, false);
            closed += ended.len();
            if ended.is_empty() {
                world.now += next;
                assert!(world.now - begun < 2 * ROOM_WAIT, "{closed} closed");
            }
            if closed >= 1_000 {
                break;
            }
        }
        assert_eq!(world.now - begun, ROOM_WAIT + TRY_WAIT, "{served} reads");
        assert!(served > 100, "{served} reads");
    }

    /// The clock of the line is not that of its first reader: one that leaves
    /// changes nothing for those behind it. It runs while one waits for room,
    /// and not while the store takes its time.
    #[test]
    fn a_first_reader_that_leaves_restarts_nothing() {
        use mqttiumd_contract::ids::{EffectId, EffectSeq, LogicalOwnerId, RunEpoch};
        let clock = crate::mono::Frozen::at(Instant::now());
        let begun = clock.now();
        let mut line = ReadLine::new(8);
        for session in 1..=4 {
            line.wait(SessionId::new(session), None);
        }
        assert_eq!(line.unserved(false), None);
        for session in 1..=2 {
            line.refused(None, 1);
            clock.advance(ROOM_WAIT - MS);
            line.leave(SessionId::new(session));
            assert_eq!(line.unserved(false), Some(begun));
        }
        let read = EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(1),
            sequence: EffectSeq::new(1),
        };
        line.begin(SessionId::new(3), None, read);
        assert_eq!(line.unserved(false), None);
        line.refused(None, 1);
        clock.advance(ROOM_WAIT);
        assert_eq!(line.unserved(true), None);
        line.end(SessionId::new(3), read, false);
        assert_eq!(line.unserved(false), Some(clock.now()));
        line.leave(SessionId::new(4));
        assert_eq!(line.unserved(false), None);
    }
}
