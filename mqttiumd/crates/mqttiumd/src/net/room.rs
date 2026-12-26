//! The room of the packets that have arrived, over every connection: from
//! their first byte until the core has admitted them.
//!
//! Each connection has `OWN` bytes outside the room; the rest of what it
//! holds is in it. A packet that does not fit asks once, when these are full,
//! for its whole length, and is not read further without it: whoever has room
//! can end.
//! Those that lack room wait in one line, by order of arrival.
//!
//! A quarter of the room is a reserve for short packets, which would wait for
//! the long ones otherwise: a request of many filters takes the core seconds.
//! When there is no other room, a connection that holds at most `SHORT`, its
//! next packet included, takes it there and does not wait. All that it holds is
//! in the reserve, or nothing of it. When it must wait, for a longer packet or
//! for the reserve itself, it leaves the reserve with all that only its client
//! gives back: that is in the rest of the room from then on, past its limit if
//! need be. The reserve is smaller by what has no place there, so the whole room
//! keeps its limit.
//!
//! The store frees most of the room by itself: the core admits what it can.
//! Only the client frees the rest: a packet that is still arriving, whole
//! packets behind exchanges that wait for its PUBREL, or behind an answer
//! that its socket does not take, and its long answers, until they have left.
//! There is a shortage when the free room, and what the store alone gives back,
//! are less than what the first of the line needs.
//! Then, and never otherwise:
//!
//! - the first of the line goes on past the limit, whatever it waits for, one
//!   connection at a time: its turn. It reads two of the longest packets at
//!   most, in the time of one client: one that sends a few bytes each time that
//!   its own is nearly over would keep its turn for days otherwise. The turn
//!   ends when the room is within its limit again, or when it holds nothing any
//!   more. A client whose send is blocked reads no answer, and its PUBREL may be
//!   behind a packet that waits: without a turn, such connections would wait for
//!   one another for ever;
//! - a client that holds room and does nothing about it is closed once it has
//!   had its time (`PATIENCE`, `RATE`);
//! - the connection in turn that may read no more is closed when nothing else
//!   has been able to give room back for as long.
//!
//! The rules are those of `models/arriving-room`. The transports' tasks and
//! the core do this among themselves, each change under one lock, which a
//! connection within its `OWN` does not take.

use crate::gaps::judged_at;
use crate::sync::{AtomicBool, AtomicUsize, Mutex, MutexGuard, Ordering, fence};
use std::cmp::Reverse;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// What a connection holds outside the room.
pub(super) const OWN: usize = 2_048;
/// The time of a client that holds room while others wait for some, and what
/// must arrive for each second more.
const PATIENCE: Duration = Duration::from_secs(5);
const RATE: u64 = 32 * 1_024;
/// The most that a connection holds in the reserve, its own bytes included. At
/// `RATE` this comes in two seconds, so a place there comes back within seven.
const SHORT: usize = 64 * 1_024;
/// The part of the room that is the reserve: 4 MiB is the smallest room, and
/// the rest of it still holds two of the longest packets at once.
const RESERVE: usize = 4;

/// What a connection holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    /// The bytes read that are of no whole packet yet: the start of the next
    /// one, or all of it and more. Then those read with them count too: their
    /// memory comes back once the last one is taken.
    pub read: usize,
    /// The room that the next packet was given: its whole length. None: 0.
    pub room: usize,
    /// Its long answers that have not left: only its client gives them back, by
    /// reading.
    pub unread: usize,
    /// Its whole packets that the core has not admitted.
    pub whole: usize,
    /// These wait for what its client alone can do: send a PUBREL, or read when
    /// its socket takes no more.
    pub stuck: bool,
    /// All the bytes that have arrived, but those of a PUBREL and of the
    /// packets that count nowhere.
    pub came: u64,
}

impl Held {
    pub(super) fn all(self) -> usize {
        self.read.max(self.room) + self.unread + self.whole
    }

    /// Its client must do something before its whole packets go on, or its long
    /// answers leave.
    pub(super) fn waits_for_client(self) -> bool {
        self.stuck || self.unread > 0
    }

    /// The part of it that is in the room.
    fn in_room(self) -> usize {
        self.all().saturating_sub(OWN)
    }

    /// The same, once its next packet has room for its `length` bytes.
    fn with(self, length: usize) -> Self {
        let room = self.room.max(length);
        Self { room, ..self }
    }

    /// The room that the next packet takes besides, of `length` bytes: none
    /// if it fits in `OWN`, or if all its bytes are there.
    pub(super) fn needs(self, length: usize) -> usize {
        self.with(length).in_room() - self.in_room()
    }
}

/// What the room tells a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// It has the room that it asked for (`Holder::give`).
    HasRoom,
    /// It is the first of those that wait, and looks again when it must
    /// (`Room::look_at`).
    First,
    /// It is closed: others need the room that it holds.
    Over,
}

/// A connection, as the room sees it.
pub(crate) trait Holder {
    fn held(&self) -> Held;
    /// Its next packet has room for its `length` bytes (`Held::room`). Called
    /// under the lock of the room, while its transport asks or waits.
    fn give(&self, length: usize);
    /// The room counts something of it, or it waits for some: its changes are
    /// made under the lock. Written by the room alone.
    fn followed(&self) -> &AtomicBool;
    /// Runs its task, which reads the verdict.
    fn tell(&self, verdict: Verdict);
}

/// The room of the CONNECTs that are longer than what a connection has of its
/// own, from their first byte until their session is open or refused. They take
/// it as they come, and never wait: whoever would pass the limit is closed.
pub(super) struct Connects {
    limit: usize,
    count: AtomicUsize,
}

/// What a CONNECT has of it.
pub(super) struct ConnectPart {
    connects: Arc<Connects>,
    bytes: usize,
}

impl ConnectPart {
    /// It has `bytes`, more than before. `false`: there is no such room.
    pub(super) fn grow(&mut self, bytes: usize) -> bool {
        let more = bytes.saturating_sub(self.bytes);
        self.bytes += more;
        let before = self.connects.count.fetch_add(more, Ordering::Relaxed);
        before + more <= self.connects.limit
    }
}

impl Drop for ConnectPart {
    fn drop(&mut self) {
        self.connects.count.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The room.
pub(crate) struct Room<H> {
    connects: Arc<Connects>,
    /// The longest packet.
    longest: usize,
    /// The room is taken, or somebody waits for some: nobody reads ahead past
    /// its `OWN`.
    short: AtomicBool,
    state: Mutex<State<H>>,
}

/// The room, or its reserve.
#[derive(Default)]
struct Part {
    limit: usize,
    /// What is taken of it.
    count: usize,
    /// Of that, what comes back without any client.
    of_store: usize,
    /// No client that holds some of it has had its time before this instant.
    next_over: Option<Instant>,
}

struct State<H> {
    /// The room, but for the reserve.
    main: Part,
    /// What belongs in it to connections that wait for room themselves, and
    /// does not come back without a client.
    in_vain: usize,
    /// What has left the reserve for it (`Entry::left`).
    left: usize,
    reserve: Part,
    /// Those that wait for room, the first one first.
    line: VecDeque<usize>,
    /// Those of them that may have it in the reserve, the first one first.
    short_line: VecDeque<usize>,
    turn: Option<Turn>,
    /// Every connection that holds room, or asks for some.
    holders: HashMap<usize, Entry<H>>,
    /// Somebody waits.
    wait: Option<Wait>,
    waits: u64,
    /// Since when nothing can move, the connection in turn having read its two
    /// packets.
    still: Option<Instant>,
}

/// The connection that goes on past the limit.
struct Turn {
    key: usize,
    /// What it has read so.
    past: usize,
    /// When it began.
    since: Instant,
}

impl Turn {
    /// It may read `needs` bytes more: two of the longest packets in all, in
    /// the time of one client.
    fn goes_on(&self, needs: usize, longest: usize, now: Instant) -> bool {
        let is_late = now >= self.since + allowed(self.past as u64);
        needs == 0 || self.past + needs <= 2 * longest && !is_late
    }
}

/// The time of a client that sends `came` bytes meanwhile.
fn allowed(came: u64) -> Duration {
    PATIENCE + Duration::from_millis(came * 1_000 / RATE)
}

/// A time during which somebody waits for room.
#[derive(Clone, Copy)]
struct Wait {
    number: u64,
    since: Instant,
}

struct Entry<H> {
    connection: Arc<H>,
    held: Held,
    in_room: usize,
    /// All of that is in the reserve.
    reserved: bool,
    /// It has left the reserve, and waits.
    left: bool,
    /// The packet that waits for room.
    asks: Option<Asked>,
    /// It is one of `State::short_line`.
    in_short_line: bool,
    /// It is told to end: all that it holds comes back.
    ending: bool,
    time: Time,
}

/// A packet that asks for room.
#[derive(Clone, Copy)]
struct Asked {
    length: usize,
    pubrel: bool,
}

/// The time of a client to make its packets move, while others wait for room.
/// What is used stays used until it is given new room, or nobody waits any
/// more. The room of a PUBREL gives none: a client that sends each of them at
/// the last moment would never have had its time.
#[derive(Clone, Copy, Default)]
struct Time {
    /// The wait during which all this is said (`Wait::number`).
    wait: u64,
    used: Duration,
    /// Since when its packets wait for it.
    since: Option<Instant>,
    /// What had arrived when the time began.
    came: u64,
}

impl<H> Entry<H> {
    /// What the store has of it.
    fn in_store(&self) -> usize {
        if self.held.stuck {
            0
        } else {
            self.in_room.min(self.held.whole)
        }
    }

    /// What is sure to come back without its client. Not what has left the
    /// reserve: more may come from there each time that some goes back, and
    /// whoever counts on it would wait for ever.
    fn of_store(&self) -> usize {
        if self.ending {
            self.in_room
        } else if self.left {
            0
        } else {
            self.in_store()
        }
    }

    /// In the room but for the reserve.
    fn in_vain(&self) -> usize {
        if self.asks.is_some() && !self.reserved {
            self.in_room - self.of_store()
        } else {
            0
        }
    }

    fn has_left(&self) -> usize {
        if self.left { self.in_room } else { 0 }
    }

    /// The room of this part that it lacks for its next packet, of `length`
    /// bytes.
    fn needs(&self, length: usize, reserved: bool) -> usize {
        let there = if self.reserved == reserved {
            self.in_room
        } else {
            0
        };
        self.held.with(length).in_room() - there
    }

    /// The broker reads it, and its packets wait for its client.
    fn client_can_act(&self) -> bool {
        let held = self.held;
        let waited_for = held.room > 0 || held.waits_for_client() && self.in_room > 0;
        !self.ending && self.asks.is_none() && waited_for
    }

    /// Its time from zero.
    fn begin_time(&mut self, wait: Wait, now: Instant) {
        self.time = Time {
            wait: wait.number,
            used: Duration::ZERO,
            since: self.client_can_act().then_some(now),
            came: self.held.came,
        };
    }

    /// When its client has had its time, if it runs.
    fn over_at(&self, wait: Wait) -> Option<Instant> {
        if !self.client_can_act() {
            return None;
        }
        if self.time.wait != wait.number {
            // Nothing of it has changed since somebody waits.
            return Some(judged_at(wait.since, wait.since + PATIENCE));
        }
        // A TLS record counts whole until it opens, and may hold less.
        let came = self.held.came.saturating_sub(self.time.came);
        let since = self.time.since?;
        let left = allowed(came).saturating_sub(self.time.used);
        Some(judged_at(since, since + left))
    }

    /// Its time stops at `now`: it keeps what it had left, a stop of the broker
    /// counted.
    fn stop_time(&mut self, since: Instant, now: Instant) {
        let allowed = allowed(self.held.came.saturating_sub(self.time.came));
        let over = judged_at(since, since + allowed.saturating_sub(self.time.used));
        self.time.used = match over.checked_duration_since(now) {
            Some(left) => allowed.saturating_sub(left),
            None => self.time.used + now.saturating_duration_since(since),
        };
        self.time.since = None;
    }
}

impl<H: Holder> Room<H> {
    /// A room of `limit` bytes, without a reserve.
    pub(crate) fn new(limit: usize, longest: usize) -> Self {
        Self {
            connects: Arc::new(Connects {
                limit: (limit / 8).max(2 * longest),
                count: AtomicUsize::new(0),
            }),
            longest,
            short: AtomicBool::new(false),
            state: Mutex::new(State {
                main: Part {
                    limit,
                    ..Part::default()
                },
                in_vain: 0,
                left: 0,
                reserve: Part::default(),
                line: VecDeque::new(),
                short_line: VecDeque::new(),
                turn: None,
                holders: HashMap::new(),
                wait: None,
                waits: 0,
                still: None,
            }),
        }
    }

    /// Sets a part of it apart, for short packets.
    pub(crate) fn with_reserve(self) -> Self {
        let mut state = self.lock();
        state.reserve.limit = state.main.limit / RESERVE;
        state.main.limit -= state.reserve.limit;
        drop(state);
        self
    }

    /// The part of a CONNECT that has just begun to need one.
    pub(super) fn connect_part(&self) -> ConnectPart {
        ConnectPart {
            connects: Arc::clone(&self.connects),
            bytes: 0,
        }
    }

    /// The room is taken, or somebody waits for some.
    pub(crate) fn is_short(&self) -> bool {
        self.short.load(Ordering::Relaxed)
    }

    /// Makes `change` to what `connection` holds, and does what it allows for
    /// those that wait.
    pub(crate) fn settle(
        &self,
        connection: &Arc<H>,
        now: impl FnOnce() -> Instant,
        change: impl FnOnce(&H),
    ) {
        let mut change = Some(change);
        if !connection.followed().load(Ordering::Relaxed) {
            change.take().expect("not made yet")(connection);
            // Whoever follows it meanwhile writes that, then reads again what
            // it holds (`State::refresh`).
            fence(Ordering::SeqCst);
            if !connection.followed().load(Ordering::Relaxed) && connection.held().in_room() == 0 {
                return;
            }
        }
        let now = now();
        tell(self.under_lock(now, |state, told| {
            if let Some(change) = change.take() {
                change(connection);
            }
            state.refresh(connection, now);
            // It may need no room any more, wherever it is in the line.
            let key = key(connection);
            if let Some(entry) = state.holders.get(&key)
                && let Some(asked) = entry.asks
                && entry.held.needs(asked.length) == 0
            {
                let reserved = entry.reserved;
                state.give(key, reserved, now, told);
            }
        }));
    }

    /// The packet that `connection` reads, a `pubrel` or not, needs room for
    /// its `length` bytes once `change` is made: whether it has it. Otherwise
    /// the connection waits, and reads nothing until it is told. A TLS record
    /// asks as a `pubrel`: nobody knows what it holds.
    pub(crate) fn ask(
        &self,
        connection: &Arc<H>,
        length: usize,
        pubrel: bool,
        now: Instant,
        change: impl FnOnce(&H),
    ) -> bool {
        let mut has_room = false;
        let mut told = self.under_lock(now, |state, _| {
            change(connection);
            state.refresh(connection, now);
            let key = key(connection);
            if state.holders.get(&key).is_some_and(|entry| entry.ending) {
                return;
            }
            let held = connection.held();
            // Nothing more, or all that it holds if that was in the reserve.
            let fits = held.needs(length) == 0;
            let entry = state.holders.get(&key);
            let needs = entry.map_or(held.needs(length), |entry| entry.needs(length, false));
            let in_turn = state.turn.as_mut().filter(|turn| turn.key == key);
            let its_turn = in_turn.is_some();
            has_room = match in_turn {
                Some(turn) if turn.goes_on(needs, self.longest, now) => {
                    turn.past += needs;
                    true
                }
                Some(_) => false,
                None => fits || state.wait.is_none() && state.main.lacks(needs) == 0,
            };
            if has_room {
                connection.give(length);
                if !fits {
                    state.change(connection, now, |entry| entry.reserved = false);
                }
                state.refresh(connection, now);
                if !fits && !pubrel {
                    state.begin_time(key, now);
                }
                return;
            }
            let asked = Asked { length, pubrel };
            state.change(connection, now, |entry| entry.asks = Some(asked));
            if !its_turn {
                state.line.push_back(key);
            }
            if state.wait.is_none() {
                state.waits += 1;
                state.wait = Some(Wait {
                    number: state.waits,
                    since: now,
                });
                for part in [&mut state.main, &mut state.reserve] {
                    part.next_over = Some(now + PATIENCE);
                }
            }
        });
        // Its turn may have come at once, or the reserve had room.
        told.retain(|(other, verdict)| {
            let answered = *verdict == Verdict::HasRoom && Arc::ptr_eq(other, connection);
            has_room |= answered;
            !answered
        });
        tell(told);
        has_room
    }

    /// The input of `connection` has ended while a packet of it waited for room:
    /// it needs none any more. `change` states what its transport still holds.
    pub(crate) fn wait_no_more(&self, connection: &Arc<H>, now: Instant, change: impl FnOnce(&H)) {
        tell(self.under_lock(now, |state, _| {
            change(connection);
            state.leave_lines(key(connection));
            state.change(connection, now, |entry| {
                (entry.asks, entry.in_short_line) = (None, false);
            });
            state.refresh(connection, now);
        }));
    }

    /// `connection` ends: `change` states what its transport still holds,
    /// which is nothing. It leaves the line at once, and its turn once the
    /// core has nothing of it either.
    pub(crate) fn leave(&self, connection: &Arc<H>, now: Instant, change: impl FnOnce(&H)) {
        tell(self.under_lock(now, |state, _| {
            change(connection);
            state.end(connection, now);
            state.refresh(connection, now);
        }));
    }

    /// `connection` looks at `now` whether a client has had its time. When it
    /// must look again, if it is still the first of those that wait.
    pub(crate) fn look_at(&self, connection: &Arc<H>, now: Instant) -> Option<Instant> {
        tell(self.under_lock(now, |_, _| {}));
        let state = self.lock();
        let is_first = state.first() == Some(key(connection));
        // A client that has had its time without a shortage is looked at with
        // the next change.
        let next = state.next_over().into_iter().flatten();
        next.filter(|at| is_first && *at > now).min()
    }

    fn lock(&self) -> MutexGuard<'_, State<H>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Makes `change`, then does what it allows for those that wait. Returns
    /// whom to tell, now that the lock is free.
    fn under_lock(
        &self,
        now: Instant,
        change: impl FnOnce(&mut State<H>, &mut Told<H>),
    ) -> Told<H> {
        let mut told = Vec::new();
        let mut state = self.lock();
        let before = (state.first(), state.next_over());
        change(&mut state, &mut told);
        // What one of them does may allow the other something.
        loop {
            let done = told.len();
            state.serve_short(now, &mut told);
            state.look(now, &mut told);
            if told.len() == done {
                break;
            }
        }
        let first = state.first();
        let short = first.is_some() || state.main.lacks(1) > 0;
        if self.short.load(Ordering::Relaxed) != short {
            self.short.store(short, Ordering::Relaxed);
        }
        if let Some(first) = first
            && before != (Some(first), state.next_over())
        {
            let connection = Arc::clone(&state.holders[&first].connection);
            told.push((connection, Verdict::First));
        }
        told
    }
}

type Told<H> = Vec<(Arc<H>, Verdict)>;

fn tell<H: Holder>(told: Told<H>) {
    for (connection, verdict) in told {
        connection.tell(verdict);
    }
}

fn key<H>(connection: &Arc<H>) -> usize {
    Arc::as_ptr(connection) as usize
}

impl Part {
    /// How much less than `bytes` is free.
    fn lacks(&self, bytes: usize) -> usize {
        (self.count + bytes).saturating_sub(self.limit)
    }
}

impl<H: Holder> State<H> {
    fn part(&mut self, reserved: bool) -> &mut Part {
        if reserved {
            &mut self.reserve
        } else {
            &mut self.main
        }
    }

    fn next_over(&self) -> [Option<Instant>; 2] {
        [self.main.next_over, self.reserve.next_over]
    }

    /// The first of those that wait: the connection in turn that wants more
    /// than its two packets, then the line.
    fn first(&self) -> Option<usize> {
        let turn = self.turn.as_ref().map(|turn| turn.key);
        turn.filter(|key| self.waits(*key))
            .or_else(|| self.line.front().copied())
    }

    fn waits(&self, key: usize) -> bool {
        (self.holders.get(&key)).is_some_and(|entry| entry.asks.is_some())
    }

    /// The room of this part that the packet of `key` waits for.
    fn needs(&self, key: usize, reserved: bool) -> usize {
        let entry = &self.holders[&key];
        let asked = entry.asks.expect("it waits");
        entry.needs(asked.length, reserved)
    }

    /// Reads again what `connection` holds, until it stands still: it may
    /// change without the lock as long as it is not followed.
    fn refresh(&mut self, connection: &Arc<H>, now: Instant) {
        loop {
            let held = connection.held();
            self.change(connection, now, |entry| entry.held = held);
            fence(Ordering::SeqCst);
            if connection.held() == held {
                return;
            }
        }
    }

    /// Changes the entry of `connection`, and what is counted of it.
    fn change(&mut self, connection: &Arc<H>, now: Instant, change: impl FnOnce(&mut Entry<H>)) {
        let key = key(connection);
        let wait = self.wait;
        let entry = self.holders.entry(key).or_insert_with(|| {
            let held = connection.held();
            Entry {
                connection: Arc::clone(connection),
                held,
                in_room: 0,
                reserved: false,
                left: false,
                asks: None,
                in_short_line: false,
                ending: false,
                // It had nothing of the room before now.
                time: Time {
                    wait: wait.map_or(0, |wait| wait.number),
                    came: held.came,
                    ..Time::default()
                },
            }
        });
        if let Some(wait) = wait.filter(|wait| wait.number != entry.time.wait) {
            entry.begin_time(wait, wait.since);
        }
        let parts = [&mut self.main, &mut self.reserve];
        parts[usize::from(entry.reserved)].count -= entry.in_room;
        parts[usize::from(entry.reserved)].of_store -= entry.of_store();
        self.in_vain -= entry.in_vain();
        self.left -= entry.has_left();
        change(entry);
        entry.in_room = entry.held.in_room();
        // What only its client gives back would stay as long as it waits.
        if entry.reserved && entry.asks.is_some() && entry.in_store() < entry.in_room {
            (entry.reserved, entry.left) = (false, true);
        }
        // Without a wait nobody needs the reserve, and what is read ahead must
        // count where `Room::is_short` sees it.
        let is_free = self.wait.is_none() && parts[0].lacks(1) == 0;
        if entry.in_room == 0 || is_free {
            (entry.reserved, entry.left) = (false, false);
        }
        let part = &mut *parts[usize::from(entry.reserved)];
        part.count += entry.in_room;
        part.of_store += entry.of_store();
        self.in_vain += entry.in_vain();
        self.left += entry.has_left();
        // The core may take what kept its packet out of the reserve.
        if !entry.in_short_line
            && let Some(asked) = entry.asks
            && entry.held.with(asked.length).all() <= SHORT
        {
            entry.in_short_line = true;
            self.short_line.push_back(key);
        }
        if let Some(wait) = self.wait {
            // The time runs while the client can act, and what is used of it
            // stays used.
            match (entry.time.since, entry.client_can_act()) {
                (Some(since), false) => entry.stop_time(since, now),
                (None, true) => entry.time.since = Some(now),
                _ => {}
            }
            let over = entry.over_at(wait);
            part.next_over = [part.next_over, over].into_iter().flatten().min();
        }
        let followed = entry.in_room > 0 || entry.asks.is_some();
        connection.followed().store(followed, Ordering::Relaxed);
        if !followed {
            self.holders.remove(&key);
        }
    }

    /// The time of a connection starts from zero: it has new room.
    fn begin_time(&mut self, key: usize, now: Instant) {
        if let Some(wait) = self.wait
            && let Some(entry) = self.holders.get_mut(&key)
        {
            entry.begin_time(wait, now);
        }
    }

    /// It is not one of those that wait any more.
    fn leave_lines(&mut self, key: usize) {
        self.line.retain(|other| *other != key);
        self.short_line.retain(|other| *other != key);
    }

    /// Gives its room to a connection that waits. All that it holds is then in
    /// the reserve, or none of it.
    fn give(&mut self, key: usize, reserved: bool, now: Instant, told: &mut Told<H>) {
        self.leave_lines(key);
        let entry = &self.holders[&key];
        let connection = Arc::clone(&entry.connection);
        let asked = entry.asks.expect("it waits");
        connection.give(asked.length);
        self.change(&connection, now, |entry| {
            (entry.held, entry.asks) = (connection.held(), None);
            (entry.reserved, entry.left, entry.in_short_line) = (reserved, false, false);
        });
        if !asked.pubrel {
            self.begin_time(key, now);
        }
        told.push((connection, Verdict::HasRoom));
    }

    /// `connection` ends: it waits for nothing, and all that it holds comes
    /// back.
    fn end(&mut self, connection: &Arc<H>, now: Instant) {
        self.leave_lines(key(connection));
        self.change(connection, now, |entry| {
            (entry.asks, entry.in_short_line, entry.ending) = (None, false, true);
        });
    }

    /// The client `over` has had its time: its connection ends.
    fn close(&mut self, over: usize, now: Instant, told: &mut Told<H>) {
        let connection = Arc::clone(&self.holders[&over].connection);
        self.end(&connection, now);
        told.push((connection, Verdict::Over));
    }

    /// What the reserve lacks for the packet that `key` waits for.
    fn reserve_lacks(&self, key: usize) -> usize {
        // What has left it fills the rest of the room, and is missing in it
        // beyond that. That of `key` comes back to it.
        let entry = &self.holders[&key];
        let left = self.left - entry.has_left();
        let mut rest = self.main.count - self.left;
        if !entry.reserved && !entry.left {
            rest -= entry.in_room;
        }
        let missing = left.saturating_sub(self.main.limit.saturating_sub(rest));
        self.reserve.lacks(missing + self.needs(key, true))
    }

    /// The whole room is within its limit, and what was never in the reserve
    /// within that of the rest.
    fn within(&self) -> bool {
        let (main, reserve) = (&self.main, &self.reserve);
        main.count - self.left <= main.limit
            && main.count + reserve.count <= main.limit + reserve.limit
    }

    /// Gives room in the reserve to those that may have it, in their order, as
    /// far as it goes. They are in the line too, and have their rank there. If
    /// what the store alone gives back is not enough for the first of them, a
    /// client that holds some of the reserve and has had its time is closed.
    fn serve_short(&mut self, now: Instant, told: &mut Told<H>) {
        while let Some(&first) = self.short_line.front() {
            let lacks = self.reserve_lacks(first);
            if lacks == 0 {
                self.give(first, true, now, told);
            } else if lacks > self.reserve.of_store
                && let Some(over) = self.overdue(true, now)
            {
                self.close(over, now, told);
            } else {
                return;
            }
        }
    }

    /// Does all that can be done for those that wait.
    fn look(&mut self, now: Instant, told: &mut Told<H>) {
        let still = self.still.take();
        loop {
            // The turn ends within the limit, or when it holds nothing there.
            let turn = self.turn.as_ref().map(|turn| turn.key);
            let holds = |key| {
                let entry = self.holders.get(&key);
                entry.is_some_and(|entry| !entry.reserved && entry.in_room > 0)
            };
            if let Some(key) = turn
                && (self.within() || !holds(key))
            {
                self.turn = None;
                if self.waits(key) {
                    self.line.push_back(key);
                }
            }
            let Some(first) = self.first() else {
                (self.main.next_over, self.reserve.next_over) = (None, None);
                self.wait = None;
                return;
            };
            let needs = self.needs(first, false);
            let lacks = self.main.lacks(needs);
            if lacks > 0 {
                if lacks <= self.main.of_store {
                    // What the store gives back is enough.
                    return;
                }
                if self.turn.is_some() {
                    let Some(over) = self.next_to_end(first, still, now) else {
                        return;
                    };
                    self.close(over, now, told);
                    continue;
                }
                self.turn = Some(Turn {
                    key: first,
                    past: needs + self.holders[&first].has_left(),
                    since: now,
                });
            }
            self.give(first, false, now, told);
        }
    }

    /// The client that has had its time, of those that hold some of this part.
    fn overdue(&mut self, reserved: bool, now: Instant) -> Option<usize> {
        let wait = self.wait?;
        self.part(reserved).next_over.filter(|at| *at <= now)?;
        let holders = self.holders.iter();
        let next = holders
            .filter(|(_, entry)| entry.reserved == reserved)
            .filter_map(|(key, entry)| {
                // Of two at the same instant, the one that holds more.
                Some((entry.over_at(wait)?, Reverse(entry.in_room), *key))
            })
            .min();
        self.part(reserved).next_over = next.map(|(at, ..)| at);
        next.filter(|(at, ..)| *at <= now).map(|(.., key)| key)
    }

    /// In a shortage, with a connection in turn: the client that has had its
    /// time, if there is one, else the connection in turn when it waits and
    /// none of the room that is held has been able to move since `still`, for
    /// the time of a client. That time covers an output that is full for a
    /// moment only.
    fn next_to_end(&mut self, first: usize, still: Option<Instant>, now: Instant) -> Option<usize> {
        if let Some(over) = self.overdue(false, now) {
            return Some(over);
        }
        let turn_waits = self.turn.as_ref().is_some_and(|turn| turn.key == first);
        if !turn_waits || self.main.count != self.in_vain {
            return None;
        }
        let since = still.unwrap_or(now);
        let over = judged_at(since, since + PATIENCE);
        if over <= now {
            return Some(first);
        }
        self.still = Some(since);
        let next = &mut self.main.next_over;
        *next = Some(next.map_or(over, |at| at.min(over)));
        None
    }
}

#[cfg(test)]
impl<H: Holder> Room<H> {
    /// The room that the CONNECTs have.
    pub(crate) fn connects(&self) -> usize {
        self.connects.count.load(Ordering::Relaxed)
    }

    /// The room taken but for the reserve, which is what the connections hold
    /// of it. Checks the sums.
    pub(crate) fn count(&self) -> usize {
        let state = self.lock();
        for (reserved, part) in [(false, &state.main), (true, &state.reserve)] {
            let sum = |of: fn(&Entry<H>) -> usize| {
                let holders = state.holders.values();
                let holders = holders.filter(|entry| entry.reserved == reserved);
                holders.map(of).sum::<usize>()
            };
            assert_eq!(part.count, sum(|entry| entry.connection.held().in_room()));
            assert_eq!(part.of_store, sum(Entry::of_store));
        }
        let vain = state.holders.values().map(Entry::in_vain);
        assert_eq!(state.in_vain, vain.sum::<usize>());
        let left = state.holders.values().map(Entry::has_left);
        assert_eq!(state.left, left.sum::<usize>());
        let waits = |key| state.line.contains(key) || state.first() == Some(*key);
        assert!(state.holders.iter().all(|(key, entry)| {
            entry.asks.is_some() == waits(key)
                && entry.in_short_line == state.short_line.contains(key)
        }));
        state.main.count
    }

    /// The part of the reserve that is taken.
    pub(crate) fn reserved(&self) -> usize {
        self.lock().reserve.count
    }
}
