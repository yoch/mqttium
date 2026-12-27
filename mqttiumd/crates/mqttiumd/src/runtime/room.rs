//! The room of the outgoing messages comes back as the clients take what
//! they are given. While some is missing, each client that holds some has 2 s
//! from the moment there is something to write for it. If it has hardly taken
//! or sent anything then, its connection is asked to try once more, then to
//! end; if it has, its 2 s start again, until a read has waited twice as long
//! for room (`RoomWatch::everyone`). What it sends counts, and so does the time
//! when the broker leaves it unread: it may read only once its own write is
//! over.
//!
//! A message for sessions that end with their connection waits for memory too
//! (`Owner::lines_lack_room`). There a client is silent if it takes nothing for
//! 2 s, or has all and acknowledges nothing: it loses what it was not sent
//! (`LineWatch`). What it sends does not count. If room lacks even then, it is
//! asked for the rest as above.

use super::turns::ReadLine;
use crate::net::OutputProgress;
use mqttiumd_contract::ids::{ConnectionGeneration, ConnectionKey};
use mqttiumd_contract::live::{Line, OutputMark};
use mqttiumd_core::owner::{Holder, Owner, Room};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// How long a client has to take something of what it is given, and how long
/// the first read waits for room before those that take some are asked for it.
pub(crate) const ROOM_WAIT: Duration = Duration::from_secs(2);

/// The time between two looks at those that hold room, while some is missing.
/// It is what the connections that were asked to try their write again, or to
/// end, have for it.
const TRY_WAIT: Duration = Duration::from_millis(100);

/// A look walks all those that hold room. If none of them is at its last try,
/// it is followed by a pause that many times as long, `ROOM_WAIT` at most.
const LOOKS: u32 = 20;

/// A look that comes later than that after its instant: the broker itself was
/// stopped, and served no read.
const STOPPED: Duration = Duration::from_secs(1);

/// A client that takes and sends less in that time is silent: it is not even a segment.
const SILENT_BYTES: u64 = 1024;

/// What the owner of a part asks of its connections.
pub(crate) trait Outputs {
    /// How far `connection` has got. None if it is gone.
    fn progress(&self, connection: ConnectionKey) -> Option<OutputProgress>;
    /// How far it has got with the live messages of `line`. None if it is gone.
    fn live_gone(&self, connection: ConnectionKey, line: Line) -> Option<OutputMark>;
    /// `connection` tries its write again. The system says that a socket takes
    /// bytes again only once a third of its buffer has left: a client that
    /// reads can be seen for seconds without one taken.
    fn try_again(&self, connection: ConnectionKey);
    /// `connection` tries its write once more, then ends, unless its first
    /// `queued` frames have left or it has taken `taken` bytes in all. It
    /// judges by itself, when it can: the try is never an old one, nor one
    /// that did not take place.
    fn end(&self, connection: ConnectionKey, queued: u64, taken: u64);
    /// `connection` drops its messages at QoS 1 and 2 that have no identifier
    /// yet. Returns how many.
    fn give_up_waiting(&self, connection: ConnectionGeneration) -> u64;
}

/// The two parts, and when the read that waits for room looks again.
#[derive(Debug, Default)]
pub(crate) struct RoomWatch {
    pages: RoomNote,
    qos0: RoomNote,
    lines: LineWatch,
    next: Option<Instant>,
    /// When the broker last went on after a stop.
    resumed: Option<Instant>,
}

impl RoomWatch {
    /// A read of stored work found no room: the next look is now.
    pub(crate) fn read_refused(&mut self) {
        self.next = None;
    }

    /// The next look, if the first read of `line` waits for room, or a message
    /// in memory.
    pub(crate) fn due(&self, line: &ReadLine, owner: &Owner) -> Option<Instant> {
        let page = line.lacks_room().and(self.next);
        let lines = owner.lines_lack_room().and(self.lines.next);
        page.into_iter().chain(lines).min()
    }

    /// The next look is at `at`. Tests.
    #[cfg(test)]
    pub(crate) fn look_at(&mut self, at: Instant) {
        self.next = Some(at);
    }

    /// Looks for the room that a QoS 0 message lacked, or that the first read
    /// of `line` waits for, or a message in memory.
    #[inline]
    pub(crate) fn look(&mut self, owner: &mut Owner, line: &ReadLine, outputs: &impl Outputs) {
        if let Some(missing) = owner.take_qos0_lack() {
            let holders =
                || owner.qos0_holders(|connection| outputs.live_gone(connection, Line::AtMostOnce));
            (self.qos0).look(crate::mono::now(), missing, false, holders, outputs);
        }
        if let Some(bytes) = line.lacks_room() {
            self.look_for_page(owner, line, bytes, outputs);
        }
        if let Some(lacks) = owner.lines_lack_room() {
            self.lines.look(lacks, owner, outputs);
        }
    }

    /// Whether the read that waits looks `now`.
    fn is_due(&mut self, now: Instant) -> bool {
        if self.next.is_some_and(|next| now > next + STOPPED) {
            self.resumed = Some(now);
        }
        self.next.is_none_or(|next| now >= next)
    }

    /// Whether those that advance are asked for their room too: the first read
    /// is `unserved` for twice 2 s, and none of them is a stop of the broker.
    /// Once its output has stopped, the system may still take some bytes for a
    /// client that reads nothing (`ConnCore::next_attempt`), and more than one
    /// that sends slowly has sent: it advances in its first time, not in the
    /// second, and goes first. If its socket took some again in the second time,
    /// that order would be wrong. A stop changes nothing for the silent ones,
    /// whose last try is a new one, so a broker that stops again and again still
    /// gets their room back.
    fn everyone(&self, now: Instant, unserved: Option<Instant>) -> bool {
        unserved.is_some_and(|since| {
            let since = self.resumed.map_or(since, |resumed| resumed.max(since));
            now >= since + 2 * ROOM_WAIT
        })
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
            let everyone = self.everyone(now, line.unserved(owner.reads_hold_room()));
            let holders = || owner.page_holders();
            (self.pages).look(now, missing, everyone, holders, outputs)
        });
        self.next = Some(next.unwrap_or(now + ROOM_WAIT));
    }
}

/// Looks at the clients while a message in memory lacks room.
#[derive(Debug, Default)]
struct LineWatch {
    /// All of them, to tell the silent ones, and the silent ones that keep the
    /// room.
    silent: RoomNote,
    kept: RoomNote,
    next: Option<Instant>,
    /// How many messages had found room when none more did, and since when.
    unserved: Option<(u64, Instant)>,
}

impl LineWatch {
    /// The first message lacks `missing` bytes, and `served` others have found
    /// room.
    #[cold]
    fn look(&mut self, (served, missing): (u64, u64), owner: &mut Owner, outputs: &impl Outputs) {
        let now = crate::mono::now();
        if self.next.is_some_and(|next| now < next) {
            return;
        }
        let stopped = self.next.is_some_and(|next| now > next + STOPPED);
        let (_, since) = (self.unserved)
            .filter(|&(then, _)| then == served && !stopped)
            .unwrap_or((served, now));
        self.unserved = Some((served, since));
        let everyone = now >= since + 2 * ROOM_WAIT;
        let gone = |connection| outputs.live_gone(connection, Line::Exchanges);
        let holders = owner.line_holders(gone).collect();
        let seen = (self.silent).see(now, Judged::Line, everyone, holders, outputs);
        let mut silent = BTreeSet::new();
        let mut missing = missing;
        for (advanced, holder) in seen.late {
            // Of those that advance, as many as are needed.
            if advanced.is_some_and(|bytes| bytes >= SILENT_BYTES)
                && (!seen.settled || missing == 0)
            {
                break;
            }
            silent.insert(holder.connection.generation);
            missing = missing.saturating_sub(holder.room.bytes);
        }
        let given = owner.lines_are_silent(silent, |one| outputs.give_up_waiting(one));
        let done = crate::mono::now();
        let next = done + pause(done.saturating_duration_since(now), seen.trying);
        // What the connections gave up is read at the next pass, which is now.
        self.next = Some(if given { done } else { next });
        if !given && let Some((missing, holders)) = owner.line_shortage(gone) {
            let kept = (self.kept).look(now, missing, everyone, || holders, outputs);
            self.next = Some(next.min(kept));
        }
    }
}

/// How long after a look that `took` that long the next one begins. `trying`:
/// some were asked to try their write again, or to end.
fn pause(took: Duration, trying: bool) -> Duration {
    if trying {
        TRY_WAIT
    } else {
        (took * LOOKS).clamp(TRY_WAIT, ROOM_WAIT)
    }
}

/// On what a look judges a client.
#[derive(Clone, Copy, Debug)]
enum Judged {
    /// On what it takes and sends, while it has something to take.
    Room,
    /// On what it takes and, once it has taken all, on what it acknowledges.
    Line,
}

/// The connections that hold the room of a part, as the looks saw them.
#[derive(Debug, Default)]
struct RoomNote {
    /// No look before that, unless the last one asked a connection to end.
    next: Option<Instant>,
    held: BTreeMap<ConnectionGeneration, Noted>,
}

#[derive(Clone, Copy, Debug)]
struct Noted {
    /// Since when it is judged, and how far it had got then, with something to
    /// write.
    since: Instant,
    output: OutputProgress,
    /// Whether it was asked to try again.
    tried: bool,
    /// Once it was asked to end: the bytes that spare it (`Outputs::end`).
    spared_at: Option<u64>,
}

/// One whose time is over: the bytes it has taken and sent since it was noted,
/// or none if its room is on its way back.
type Late = (Option<u64>, Holder);

/// What a look saw.
struct Seen {
    /// Those whose room is on its way back, their connection gone or asked to
    /// end and not spared; then those whose time is over, the ones that took
    /// least first.
    late: Vec<Late>,
    /// Whether each of the others has had its time.
    settled: bool,
    /// Whether one is at a try: it was asked to try again now, or to end before
    /// and is neither spared nor gone.
    trying: bool,
}

impl RoomNote {
    /// Room is `missing`: looks at those that hold some, and closes the silent
    /// ones whose time is over, once each had one more try. `everyone`: then
    /// those that advance too. Returns when to look again.
    fn look(
        &mut self,
        now: Instant,
        missing: Room,
        everyone: bool,
        holders: impl FnOnce() -> Vec<Holder>,
        outputs: &impl Outputs,
    ) -> Instant {
        if let Some(next) = self.next
            && now < next
        {
            return next;
        }
        let seen = self.see(now, Judged::Room, everyone, holders(), outputs);
        let trying = seen.trying;
        let asked = self.close(missing, seen, outputs);
        let done = crate::mono::now();
        let next = done + pause(done.saturating_duration_since(now), trying || asked);
        self.next = (!asked).then_some(next);
        next
    }

    /// Notes what `holders` have taken, and asks the silent ones whose time is
    /// over to try again.
    fn see(
        &mut self,
        now: Instant,
        judged: Judged,
        everyone: bool,
        holders: Vec<Holder>,
        outputs: &impl Outputs,
    ) -> Seen {
        let mut before = std::mem::take(&mut self.held);
        let mut seen = Seen {
            late: Vec::new(),
            settled: true,
            trying: false,
        };
        for holder in holders {
            let generation = holder.connection.generation;
            let Some(output) = outputs.progress(holder.connection) else {
                seen.late.push((None, holder));
                continue;
            };
            let unanswered = match judged {
                Judged::Room => None,
                Judged::Line => output.unanswered,
            };
            if unanswered.is_none() && output.written == output.queued {
                continue;
            }
            let fresh = Noted {
                since: now,
                output,
                tried: false,
                spared_at: None,
            };
            // One that has written all it had then is judged on the rest, and
            // one that has acknowledged some of it too.
            let the_same = |noted: &Noted| match unanswered {
                Some(_) => noted.output.unanswered == unanswered,
                None => output.written < noted.output.queued,
            };
            let mut noted = before.remove(&generation).filter(the_same).unwrap_or(fresh);
            let mut advanced = output.taken.saturating_sub(noted.output.taken);
            match judged {
                Judged::Line if unanswered.is_some() => advanced = 0,
                Judged::Line => {}
                Judged::Room => {
                    let received = output.received.saturating_sub(noted.output.received);
                    advanced = advanced.saturating_add(received);
                    // Left unread, it may be held in its own write, then and
                    // since.
                    let changes = output.input_changes;
                    if changes != noted.output.input_changes || !changes.is_multiple_of(2) {
                        advanced = advanced.max(SILENT_BYTES);
                    }
                }
            }
            if noted.spared_at.is_some_and(|bytes| output.taken < bytes) {
                seen.late.push((None, holder));
                seen.trying = true;
            } else if now < noted.since + ROOM_WAIT {
                seen.settled = false;
            } else if advanced >= SILENT_BYTES && !everyone {
                noted = fresh;
            } else if advanced < SILENT_BYTES && !noted.tried {
                noted.tried = true;
                outputs.try_again(holder.connection);
                (seen.trying, seen.settled) = (true, false);
            } else {
                seen.late.push((Some(advanced), holder));
            }
            self.held.insert(generation, noted);
        }
        // Of two that took as much, the one whose time began first: one that is
        // spared does not come before the others again.
        let since = |holder: &Holder| {
            let noted = self.held.get(&holder.connection.generation);
            noted.map(|noted| noted.since)
        };
        (seen.late).sort_by_cached_key(|(advanced, holder)| (*advanced, since(holder)));
        seen
    }

    /// Asks the first ones of those that are late to end until they make the
    /// room that is `missing`: the silent ones, and once all are settled, those
    /// that advance. Returns whether one was asked.
    fn close(&mut self, mut missing: Room, seen: Seen, outputs: &impl Outputs) -> bool {
        let mut asked = false;
        for (advanced, holder) in seen.late {
            if let Some(advanced) = advanced
                && let Some(noted) = self.held.get_mut(&holder.connection.generation)
            {
                let taken = if advanced < SILENT_BYTES {
                    noted.output.taken.saturating_add(SILENT_BYTES)
                } else if seen.settled {
                    u64::MAX
                } else {
                    break;
                };
                outputs.end(holder.connection, noted.output.queued, taken);
                noted.spared_at = Some(taken);
                asked = true;
            }
            missing.bytes = missing.bytes.saturating_sub(holder.room.bytes);
            missing.places = missing.places.saturating_sub(holder.room.places);
            if missing == Room::default() {
                break;
            }
        }
        asked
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
        /// Whether the network does nothing it is asked (`Clients::served`).
        busy: Cell<bool>,
        /// Those that are to end, their frames and the bytes that spare them.
        asked: RefCell<Vec<(u64, u64, u64)>>,
        /// Those whose connection is gone, and the core does not know yet.
        lost: RefCell<Vec<u64>>,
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

        fn sends(&self, client: u64, bytes: u64) {
            let mut held = self.held.borrow_mut();
            held.get_mut(&client).unwrap().1.received += bytes;
        }

        /// Its input stops or goes on, so many times.
        fn input_changes(&self, client: u64, times: u32) {
            let mut held = self.held.borrow_mut();
            held.get_mut(&client).unwrap().1.input_changes += times;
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

        fn tries(&self, client: u64) {
            let bytes = self.pending.borrow_mut().remove(&client);
            self.takes(client, bytes.unwrap_or(0));
        }

        /// The network does what it was asked.
        fn served(&self) {
            for (client, queued, taken) in self.asked.take() {
                self.tries(client);
                let output = self.held.borrow()[&client].1;
                if output.written >= queued || output.taken >= taken {
                    continue;
                }
                self.ended.borrow_mut().push(client);
                if self.gone.get() {
                    self.held.borrow_mut().remove(&client);
                }
            }
        }
    }

    impl Outputs for Clients {
        fn progress(&self, connection: ConnectionKey) -> Option<OutputProgress> {
            let client = connection.session.get();
            let here = !self.lost.borrow().contains(&client);
            here.then(|| self.held.borrow()[&client].1)
        }

        /// `Clients::holders` counts what is left.
        fn live_gone(&self, _: ConnectionKey, _: Line) -> Option<OutputMark> {
            None
        }

        fn give_up_waiting(&self, _: ConnectionGeneration) -> u64 {
            0
        }

        fn try_again(&self, connection: ConnectionKey) {
            let client = connection.session.get();
            self.tried.borrow_mut().push(client);
            if !self.busy.get() {
                self.tries(client);
            }
        }

        fn end(&self, connection: ConnectionKey, queued: u64, taken: u64) {
            let client = connection.session.get();
            let output = self.held.borrow()[&client].1;
            assert!(output.written < queued && queued <= output.queued);
            assert!(output.taken < taken);
            self.asked.borrow_mut().push((client, queued, taken));
            if !self.busy.get() {
                self.served();
            }
        }
    }

    const KIB: u64 = 1024;
    const MS: Duration = Duration::from_millis(1);

    /// A note, its clients, and the instant it is looked at.
    struct World {
        note: RoomNote,
        clients: Clients,
        clock: crate::mono::Frozen,
        /// How long a look at them takes.
        walk: Duration,
    }

    impl World {
        /// One that has just been looked at, with nothing to close.
        fn new(held: &[u64]) -> Self {
            let clients = Clients::default();
            for (client, &bytes) in (1..).zip(held) {
                clients.given(client, bytes);
            }
            let mut world = Self {
                note: RoomNote::default(),
                clients,
                clock: crate::mono::Frozen::at(Instant::now()),
                walk: Duration::ZERO,
            };
            assert!(world.look_once(MS, KIB, true).is_empty());
            world
        }

        /// `missing` bytes lack `later`. Returns those closed, once those that
        /// are asked to try again did.
        fn look(&mut self, later: Duration, missing: u64, everyone: bool) -> Vec<u64> {
            let tried = self.clients.tried.borrow().len();
            let mut closed = self.look_once(later, missing, everyone);
            if self.clients.tried.borrow().len() > tried {
                closed.extend(self.look_once(TRY_WAIT, missing, everyone));
            }
            closed
        }

        fn look_once(&mut self, later: Duration, missing: u64, everyone: bool) -> Vec<u64> {
            self.clock.advance(later);
            let now = self.clock.now();
            let missing = Room {
                bytes: missing,
                places: 0,
            };
            let clients = &self.clients;
            let holders = || {
                self.clock.advance(self.walk);
                clients.holders()
            };
            let next = (self.note).look(now, missing, everyone, holders, clients);
            assert_eq!(next, self.clock.now() + TRY_WAIT);
            self.clients.ended()
        }
    }

    /// After 2 s, those that took nothing are closed, then one that takes a
    /// byte from time to time, no more than it takes. One that reads slowly is
    /// not.
    #[test]
    fn those_that_hardly_advance_are_closed_first() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB, 64 * KIB]);
        world.clients.takes(1, 40 * KIB);
        world.clients.takes(2, 1);
        assert!(world.look(ROOM_WAIT - MS, 100 * KIB, false).is_empty());
        assert!(world.clients.tried.borrow().is_empty());
        assert_eq!(world.look(TRY_WAIT, 100 * KIB, false), [3, 4]);

        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.clients.takes(1, SILENT_BYTES);
        world.clients.takes(2, SILENT_BYTES - 1);
        assert_eq!(world.look(ROOM_WAIT, 192 * KIB, false), [3, 2]);
    }

    /// One that reads without a stop is seen without a byte taken, beside one
    /// that takes a byte from time to time: it takes some once it is asked to
    /// try again, and only the other is closed. Each is asked once.
    #[test]
    fn one_that_takes_bytes_when_it_tries_again_is_not_silent() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.clients.pending.borrow_mut().insert(1, SILENT_BYTES);
        world.clients.takes(2, 2);
        world.clients.takes(3, 3);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, false), [2]);
        world.clients.held.borrow_mut().remove(&2);
        assert_eq!(world.look(TRY_WAIT, 60 * KIB, false), [3]);
        assert_eq!(world.clients.tried.take(), [1, 2, 3]);
    }

    /// The room lacks, those that took nothing try again, and nothing more
    /// lacks for 20 s. A client that reads all the while is seen without a
    /// byte taken: what it is asked then is a new try, which spares it.
    #[test]
    fn an_old_try_closes_nobody() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        assert!(world.look_once(ROOM_WAIT, 60 * KIB, false).is_empty());
        assert_eq!(*world.clients.tried.borrow(), [1, 2]);
        world.clients.pending.borrow_mut().insert(1, SILENT_BYTES);
        assert!(world.look_once(10 * ROOM_WAIT, 60 * KIB, false).is_empty());
        assert_eq!(world.look_once(TRY_WAIT, 60 * KIB, false), [2]);
    }

    /// A client that took bytes in its 2 s has 2 s again, and no more: it is
    /// closed if it takes none of the rest.
    #[test]
    fn one_that_stops_is_silent_in_its_next_time() {
        let mut world = World::new(&[64 * KIB]);
        world.clients.takes(1, 9 * KIB);
        assert!(world.look(ROOM_WAIT, 60 * KIB, false).is_empty());
        assert!(world.look(ROOM_WAIT - MS, 60 * KIB, false).is_empty());
        assert_eq!(world.look(TRY_WAIT, 60 * KIB, false), [1]);
    }

    /// The network does not do at once what it is asked: nobody is closed
    /// before it has tried, and one that takes bytes then is spared. The room
    /// of those that are to end is not asked of others meanwhile.
    #[test]
    fn a_client_is_judged_by_the_try_that_the_network_makes() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.clients.busy.set(true);
        world.clients.pending.borrow_mut().insert(1, SILENT_BYTES);
        for wait in [ROOM_WAIT, TRY_WAIT, 10 * TRY_WAIT] {
            assert!(world.look_once(wait, 100 * KIB, false).is_empty());
        }
        let asked = |world: &World| -> Vec<_> {
            let asked = world.clients.asked.borrow();
            asked.iter().map(|(client, ..)| *client).collect()
        };
        assert_eq!(asked(&world), [1, 2]);
        world.clients.busy.set(false);
        world.clients.served();
        assert_eq!(world.clients.ended(), [2]);
        assert_eq!(world.look_once(TRY_WAIT, 100 * KIB, false), [3]);
    }

    /// Two silent clients, and the room of one is enough. The first asked
    /// takes bytes at its last try: the second is asked at the next look, 100
    /// ms at most after the network has served the first, however long a look
    /// takes.
    #[test]
    fn another_is_asked_soon_after_one_is_spared() {
        for (late, walk) in [(0, 0), (3, 0), (3, 100)] {
            let mut world = World::new(&[64 * KIB, 64 * KIB]);
            world.walk = walk * MS;
            world.look_once(ROOM_WAIT, 60 * KIB, false);
            world.clients.pending.borrow_mut().insert(1, SILENT_BYTES);
            world.clients.busy.set(late > 0);
            for _ in 0..=late {
                let closed = world.look_once(TRY_WAIT, 60 * KIB, false);
                assert!(closed.is_empty(), "{late}");
            }
            world.clients.busy.set(false);
            world.clients.served();
            assert_eq!(world.look_once(TRY_WAIT, 60 * KIB, false), [2]);
        }
    }

    /// Two clients take bytes at their last try only, and the network answers
    /// so late that the time of the first one is over again when the second is
    /// spared: the silent one is asked next all the same.
    #[test]
    fn a_silent_one_is_asked_before_one_that_was_spared() {
        let mut world = World::new(&[64 * KIB; 3]);
        world.clients.busy.set(true);
        assert!(world.look_once(ROOM_WAIT, 60 * KIB, false).is_empty());
        let mut asked = Vec::new();
        for _ in 0..3 {
            for _ in 0..23 {
                assert!(world.look_once(TRY_WAIT, 60 * KIB, false).is_empty());
            }
            asked.push(world.clients.asked.borrow()[0].0);
            let reads = [(1, SILENT_BYTES), (2, SILENT_BYTES)];
            world.clients.pending.borrow_mut().extend(reads);
            world.clients.served();
        }
        assert_eq!(asked, [1, 2, 3]);
        assert_eq!(world.clients.ended(), [3]);
    }

    /// A connection that is gone, which the core does not know yet, gives its
    /// room back: nobody is closed for it.
    #[test]
    fn a_connection_that_is_gone_counts() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        world.clients.lost.borrow_mut().push(2);
        assert!(world.look(ROOM_WAIT, 60 * KIB, false).is_empty());
        assert_eq!(world.look(TRY_WAIT, 100 * KIB, false), [1]);
    }

    /// Those that advance are closed when no read is served any more, the
    /// least advanced first, and one that takes bytes at its last try too.
    #[test]
    fn those_that_advance_are_closed_when_nothing_else_does_it() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        world.clients.takes(1, 50 * KIB);
        world.clients.takes(2, 9 * KIB);
        world.clients.takes(3, 20 * KIB);
        world.clients.pending.borrow_mut().insert(2, 9 * KIB);
        assert_eq!(world.look(ROOM_WAIT, 100 * KIB, true), [2, 3]);
    }

    /// One that the broker left unread at any moment of its time is not silent,
    /// and its time starts again. Once it is read all along, it is.
    #[test]
    fn one_that_was_left_unread_is_not_silent() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        world.clients.input_changes(1, 2);
        assert_eq!(world.look(ROOM_WAIT, 128 * KIB, false), [2]);
        world.clients.held.borrow_mut().remove(&2);
        // It stops, does not go on, goes on just before the look, stops twice,
        // goes on.
        for times in [1, 0, 1, 3, 1] {
            world.clients.input_changes(1, times);
            assert!(world.look(ROOM_WAIT, 64 * KIB, false).is_empty());
        }
        assert_eq!(*world.clients.tried.borrow(), [2]);
        assert_eq!(world.look(ROOM_WAIT, 64 * KIB, false), [1]);
    }

    /// No read is served any more: one that the broker leaves unread is closed
    /// after the silent ones, whether it is read again or not.
    #[test]
    fn one_left_unread_is_closed_when_nothing_else_does_it() {
        for times in 0..3 {
            let mut world = World::new(&[64 * KIB, 64 * KIB]);
            world.clients.input_changes(1, 1);
            assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true), [2]);
            world.clients.held.borrow_mut().remove(&2);
            world.clients.input_changes(1, times);
            assert_eq!(world.look(TRY_WAIT, 60 * KIB, true), [1]);
        }
    }

    /// One that sends takes nothing perhaps, and is not silent: what it sends
    /// and what it takes count together. When no read is served any more, it is
    /// closed after the silent ones.
    #[test]
    fn one_that_sends_is_not_silent() {
        let mut world = World::new(&[64 * KIB, 64 * KIB, 64 * KIB]);
        for (client, bytes) in [(1, KIB), (2, KIB - 1), (3, KIB - 1)] {
            world.clients.sends(client, bytes);
        }
        world.clients.takes(3, 1);
        assert_eq!(world.look(ROOM_WAIT, 192 * KIB, false), [2]);
        world.clients.held.borrow_mut().remove(&2);
        world.clients.given(4, 64 * KIB);
        assert!(world.look(MS, 192 * KIB, true).is_empty());
        for client in [1, 3] {
            world.clients.sends(client, client * KIB);
        }
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true), [4]);
        world.clients.held.borrow_mut().remove(&4);
        assert_eq!(world.look(TRY_WAIT, 60 * KIB, true), [1]);
    }

    /// One client takes nothing, and another is given something to write 1.2 s
    /// after it: each is closed when its own 2 s are over, a look and a try
    /// later at most.
    #[test]
    fn the_time_of_each_begins_when_it_has_something_to_write() {
        let mut world = World::new(&[64 * KIB]);
        let mut given = vec![world.clock.now()];
        let mut closed = Vec::new();
        while closed.len() < 2 {
            if given.len() == 1 && world.clock.now() >= given[0] + Duration::from_millis(1_250) {
                world.clients.given(2, 64 * KIB);
                given.push(world.clock.now());
            }
            for client in world.look_once(TRY_WAIT, 100 * KIB, true) {
                let took = world.clock.now() - given[closed.len()];
                assert!(
                    took > ROOM_WAIT && took <= ROOM_WAIT + 2 * TRY_WAIT,
                    "{took:?}"
                );
                closed.push(client);
                world.clients.held.borrow_mut().remove(&client);
            }
        }
        assert_eq!(closed, [1, 2]);
    }

    /// No read is served any more, and one of those that advance was given its
    /// content last: nobody is closed before it has had its time, and it is
    /// closed first if it took least.
    #[test]
    fn those_that_advance_wait_until_each_has_had_its_time() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        world.clients.given(3, 64 * KIB);
        assert!(world.look(ROOM_WAIT / 2, 60 * KIB, true).is_empty());
        for (client, bytes) in [(1, 9 * KIB), (2, 5 * KIB), (3, 2 * KIB)] {
            world.clients.takes(client, bytes);
        }
        assert!(world.look(ROOM_WAIT / 2, 60 * KIB, true).is_empty());
        assert_eq!(world.look(ROOM_WAIT / 2, 60 * KIB, true), [3]);
    }

    /// One that was closed counts until it is gone: nobody else is closed for
    /// the same need, nor is it closed twice.
    #[test]
    fn a_closed_connection_counts_until_it_is_gone() {
        let mut world = World::new(&[64 * KIB, 64 * KIB]);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, false), [1]);
        assert!(world.look(TRY_WAIT, 60 * KIB, false).is_empty());
        world.clients.held.borrow_mut().remove(&1);
        assert_eq!(world.look(TRY_WAIT, 60 * KIB, false), [2]);
    }

    /// The system still takes some bytes for a client that reads nothing: it is
    /// closed before one that sends slowly, though this one advances less.
    #[test]
    fn one_for_which_only_the_system_takes_bytes_is_closed_before_one_that_sends() {
        let mut world = World::new(&[620 * KIB; 3]);
        world.clients.gone.set(true);
        let (watch, begun) = (RoomWatch::default(), world.clock.now());
        world.clients.takes(1, 53 * KIB);
        let mut closed = Vec::new();
        while closed.len() < 2 {
            world.clients.sends(3, 400);
            let later = world.clock.now() + TRY_WAIT;
            let everyone = watch.everyone(later, Some(begun));
            let missing = (2 - closed.len() as u64) * 620 * KIB;
            closed.extend(world.look_once(TRY_WAIT, missing, everyone));
            assert!(later <= begun + 2 * ROOM_WAIT + 2 * TRY_WAIT, "{closed:?}");
        }
        assert_eq!(closed, [2, 1]);
    }

    /// Those that a message in memory does not wait for: whoever takes nothing,
    /// whatever it sends, and whoever has all and acknowledges none of it. The
    /// others have their time again.
    #[test]
    fn a_message_waits_for_those_that_take_and_acknowledge() {
        let world = World::new(&[64 * KIB; 4]);
        let clients = &world.clients;
        let has_all = |client: u64, answers| {
            let mut held = clients.held.borrow_mut();
            let output = &mut held.get_mut(&client).unwrap().1;
            output.written = output.queued;
            output.unanswered = Some(answers);
        };
        has_all(3, 5);
        has_all(4, 5);
        let mut note = RoomNote::default();
        let mut silent = |later: Duration, everyone| -> Vec<u64> {
            world.clock.advance(later);
            let (now, holders) = (world.clock.now(), clients.holders());
            let seen = note.see(now, Judged::Line, everyone, holders, clients);
            let late = seen.late.iter();
            late.map(|(_, holder)| holder.connection.session.get())
                .collect()
        };
        assert!(silent(MS, false).is_empty());
        clients.sends(1, 64 * KIB);
        clients.input_changes(1, 1);
        clients.takes(2, KIB);
        has_all(4, 6);
        clients.tried.take();
        assert!(silent(ROOM_WAIT, false).is_empty());
        assert_eq!(clients.tried.take(), [1, 3]);
        assert_eq!(silent(TRY_WAIT, false), [1, 3]);
        clients.takes(2, 2 * KIB);
        assert_eq!(silent(ROOM_WAIT - TRY_WAIT, true), [1, 3, 2]);
        assert_eq!(silent(TRY_WAIT, false), [1, 3, 4]);
    }

    /// The broker was stopped, and served no read meanwhile: those that
    /// advance have twice 2 s again to give their room back.
    #[test]
    fn a_stop_of_the_broker_is_not_a_wait_of_the_first_read() {
        let begun = Instant::now();
        let next = begun + 2 * ROOM_WAIT;
        let mut watch = RoomWatch {
            next: Some(next),
            ..RoomWatch::default()
        };
        assert!(!watch.is_due(next - MS));
        assert!(watch.is_due(next + STOPPED));
        assert!(!watch.everyone(next - MS, Some(begun)));
        assert!(watch.everyone(next + STOPPED, Some(begun)));
        let resumed = next + STOPPED + MS;
        assert!(watch.is_due(resumed));
        assert!(!watch.everyone(resumed + 2 * ROOM_WAIT - MS, Some(begun)));
        assert!(watch.everyone(resumed + 2 * ROOM_WAIT, Some(begun)));
        assert!(!watch.everyone(resumed + 2 * ROOM_WAIT, Some(resumed + MS)));
        assert!(!watch.everyone(resumed + 2 * ROOM_WAIT, None));
    }

    /// A client writes all it had, and is given more: its 2 s start again,
    /// whatever it takes of it.
    #[test]
    fn one_that_has_written_all_it_had_has_its_time_again() {
        let mut world = World::new(&[64 * KIB]);
        world.clients.wrote(1, 1024 * KIB);
        assert!(world.look(ROOM_WAIT, 60 * KIB, true).is_empty());
        world.clients.takes(1, 1);
        assert_eq!(world.look(ROOM_WAIT, 60 * KIB, true), [1]);
    }

    /// While reads are served, a room that is always full closes nobody who
    /// advances, however long it lasts.
    #[test]
    fn a_full_room_that_moves_closes_nobody() {
        let mut world = World::new(&[64 * KIB; 8]);
        for _ in 0..1_000 {
            for client in 1..=8 {
                world.clients.takes(client, KIB / 16);
            }
            assert!(world.look(TRY_WAIT, 10 * KIB, false).is_empty());
        }
    }

    /// A thousand clients that take nothing hold the room. The first read
    /// waits 2 s; the others are then served without a wait.
    #[test]
    fn a_thousand_silent_clients_cost_one_wait() {
        let mut world = World::new(&[8 * KIB; 1_000]);
        world.clients.gone.set(true);
        let (limit, page) = (world.clients.bytes(), 64 * KIB);
        let begun = world.clock.now();
        let (mut served, mut closed) = (0, 0);
        while closed < 1_000 {
            // Each page is written, and leaves its room to the next.
            let missing = (world.clients.bytes() + page).saturating_sub(limit);
            if missing == 0 {
                served += 1;
                // Its place is taken by one more that does not read.
                world.clients.given(1_000 + served, page);
                continue;
            }
            let ended = world.look_once(Duration::ZERO, missing + limit / 16, false);
            closed += ended.len();
            if ended.is_empty() {
                world.clock.advance(TRY_WAIT);
                assert!(world.clock.now() - begun < 2 * ROOM_WAIT, "{closed} closed");
            }
        }
        assert_eq!(
            world.clock.now() - begun,
            ROOM_WAIT + TRY_WAIT,
            "{served} reads"
        );
        assert!(served > 100, "{served} reads");
    }

    /// A look at very many clients takes time, and the next one comes later. A
    /// silent client tries again at the first look after its 2 s, and is closed
    /// at the next one, which does not come later.
    #[test]
    fn long_looks_come_less_often_until_one_is_at_its_last_try() {
        for walk in [20 * MS, 50 * MS, 75 * MS, 100 * MS, 150 * MS] {
            let mut world = World::new(&[]);
            world.clients.given(1, 64 * KIB);
            world.clock.advance(TRY_WAIT);
            let missing = Room {
                bytes: 1,
                places: 0,
            };
            let (begun, mut pauses) = (world.clock.now(), Vec::new());
            let took = loop {
                let holders = || {
                    world.clock.advance(walk);
                    world.clients.holders()
                };
                let now = world.clock.now();
                let next = (world.note).look(now, missing, false, holders, &world.clients);
                if !world.clients.ended().is_empty() {
                    break world.clock.now() - begun;
                }
                pauses.push(next - world.clock.now());
                world.clock.advance(next - world.clock.now());
            };
            assert_eq!(pauses[0], (20 * walk).min(ROOM_WAIT));
            let between = walk + pauses[0];
            let looks = ROOM_WAIT.as_millis().div_ceil(between.as_millis());
            let tries = u32::try_from(looks).unwrap() * between;
            assert_eq!(took, tries + walk + TRY_WAIT + walk);
        }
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
