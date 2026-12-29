//! The rules of `room`, one by one, then a small broker that follows them:
//! connections, their lanes, their places, a store and clients, on a
//! clock of its own.

use super::room::{Held, Holder, OWN, Room, Verdict};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

const KIB: usize = 1_024;
const MIB: usize = 1_024 * KIB;
const LONGEST: usize = MIB;

#[derive(Default)]
struct Connection {
    held: Cell<Held>,
    followed: AtomicBool,
    told: RefCell<Vec<Verdict>>,
}

impl Holder for Connection {
    fn held(&self) -> Held {
        self.held.get()
    }

    fn give(&self, length: usize) {
        self.set(|held| held.room = length);
    }

    fn followed(&self) -> &AtomicBool {
        &self.followed
    }

    fn tell(&self, verdict: Verdict) {
        self.told.borrow_mut().push(verdict);
    }
}

impl Connection {
    fn set(&self, change: impl FnOnce(&mut Held)) {
        let mut held = self.held.get();
        change(&mut held);
        self.held.set(held);
    }
}

/// A room and its connections, whose tasks and core are the test.
struct Bench {
    room: Room<Connection>,
    connections: Vec<Arc<Connection>>,
    now: Instant,
}

impl Bench {
    fn new(limit: usize, connections: usize) -> Self {
        Self::with(Room::new(limit, LONGEST), connections)
    }

    /// The smallest room of a broker: 3 MiB, and a reserve of 1 MiB.
    fn with_reserve(connections: usize) -> Self {
        Self::with(Room::new(LIMIT, LONGEST).with_reserve(), connections)
    }

    fn with(room: Room<Connection>, connections: usize) -> Self {
        Self {
            room,
            connections: (0..connections).map(|_| Arc::default()).collect(),
            now: Instant::now(),
        }
    }

    fn change(&self, index: usize, change: impl FnOnce(&mut Held)) {
        self.room.settle(
            &self.connections[index],
            || self.now,
            |connection| {
                connection.set(change);
            },
        );
    }

    /// The next packet of `index`, of `length` bytes, asks for room.
    fn ask(&self, index: usize, length: usize) -> bool {
        self.asks(index, length, false)
    }

    fn asks(&self, index: usize, length: usize, pubrel: bool) -> bool {
        self.room
            .ask(&self.connections[index], length, pubrel, self.now, |_| {})
    }

    /// The last byte of the packet of `index` that has room comes.
    fn ends(&self, index: usize) {
        self.change(index, |held| {
            held.came += held.room as u64;
            held.whole += std::mem::take(&mut held.room);
            held.read = 0;
        });
    }

    /// A whole packet of `length` bytes.
    fn sends(&self, index: usize, length: usize) {
        assert!(self.ask(index, length));
        self.ends(index);
    }

    /// The core admits `length` bytes of it.
    fn admits(&self, index: usize, length: usize) {
        self.change(index, |held| held.whole -= length);
    }

    /// The core has served a request of `length` bytes, whose answer of
    /// `answer` bytes does not leave.
    fn answers(&self, index: usize, length: usize, answer: usize) {
        self.change(index, |held| {
            held.whole -= length;
            held.unread += answer;
        });
    }

    fn stuck(&self, index: usize, stuck: bool) {
        self.change(index, |held| held.stuck = stuck);
    }

    /// The connection ends, and the core drops what it had of it.
    fn leaves(&self, index: usize) {
        self.room
            .leave(&self.connections[index], self.now, |connection| {
                connection.set(|held| (held.read, held.room) = (0, 0));
            });
        self.change(index, |held| (held.whole, held.unread) = (0, 0));
    }

    fn told(&self, index: usize) -> Vec<Verdict> {
        self.connections[index].told.take()
    }

    fn look_at(&self, index: usize) -> Option<Duration> {
        let at = self.room.look_at(&self.connections[index], self.now)?;
        Some(at - self.now)
    }

    fn pass(&mut self, seconds: u64) {
        self.now += Duration::from_secs(seconds);
    }

    fn count(&self) -> usize {
        self.room.count()
    }

    fn reserved(&self) -> usize {
        self.room.reserved()
    }

    /// The connection in turn has read its two packets, and nothing can move:
    /// it is closed after the time of a client.
    fn closes_the_turn(&mut self, index: usize) {
        assert_eq!(self.look_at(index), Some(Duration::from_secs(5)));
        self.pass(4);
        self.look_at(index);
        assert!(!self.told(index).contains(&Over));
        self.pass(1);
        self.look_at(index);
        assert_eq!(self.told(index), [Over]);
    }
}

use Verdict::{First, HasRoom, Over};

/// A packet asks when it does not fit in what is left to its connection, for
/// all of it at once; what fits, or is there already, asks for nothing.
#[test]
fn a_long_packet_asks_once_for_its_whole_length() {
    let bench = Bench::new(100 * KIB, 2);
    assert_eq!(Held::default().needs(OWN), 0);
    assert_eq!(Held::default().needs(OWN + 1), 1);
    let there = Held {
        read: 10 * KIB,
        ..Held::default()
    };
    assert_eq!((there.needs(10 * KIB), there.needs(11 * KIB)), (0, KIB));
    bench.change(0, |held| held.read = 1_000);
    assert_eq!(bench.count(), 0);
    assert!(bench.ask(0, 80 * KIB));
    assert_eq!(bench.count(), 78 * KIB);
    // Its bytes come, then the last one: that changes nothing.
    bench.change(0, |held| held.read = 40 * KIB);
    assert_eq!(bench.count(), 78 * KIB);
    bench.ends(0);
    assert_eq!(bench.count(), 78 * KIB);
    // The next one has no part of its room before it has all of it.
    assert!(!bench.ask(1, 30 * KIB));
    assert_eq!((bench.count(), bench.told(1)), (78 * KIB, vec![First]));
    bench.admits(0, 80 * KIB);
    assert_eq!((bench.count(), bench.told(1)), (28 * KIB, vec![HasRoom]));
    assert_eq!(bench.connections[1].held().room, 30 * KIB);
    assert!(!bench.room.is_short());
    bench.leaves(1);
    assert_eq!(bench.count(), 0);
}

/// Those that wait have room in their order, and nobody passes them with a
/// shorter packet. One that leaves takes its rank with it, and those behind it
/// are looked at at once.
#[test]
fn the_line_goes_on_when_its_first_leaves() {
    let bench = Bench::new(100 * KIB, 5);
    bench.sends(0, 82 * KIB);
    assert!(!bench.ask(1, 62 * KIB) && !bench.ask(2, 12 * KIB) && !bench.ask(3, 5 * KIB));
    assert!(bench.room.is_short());
    assert_eq!(bench.told(1), [First]);
    bench.leaves(1);
    assert_eq!(bench.told(2), [HasRoom]);
    assert_eq!(bench.told(3), [HasRoom]);
    assert_eq!(bench.count(), (80 + 10 + 3) * KIB);
    assert_eq!(bench.told(1), []);
    // It comes back with no rank.
    assert!(!bench.ask(4, 30 * KIB) && !bench.ask(1, 5 * KIB));
    bench.admits(0, 82 * KIB);
    assert_eq!(bench.told(4), [First, HasRoom]);
    assert_eq!(bench.told(1), [HasRoom]);
}

/// The time of a client begins when it takes some of the room, not with the
/// wait of the others.
#[test]
fn the_time_of_a_client_begins_with_what_it_takes() {
    let mut bench = Bench::new(100 * KIB, 4);
    bench.sends(0, 102 * KIB);
    assert!(!bench.ask(1, 50 * KIB) && !bench.ask(3, 50 * KIB));
    // A short packet begins, within what is a client's own.
    assert!(bench.ask(2, KIB));
    // The store is slow. Meanwhile those before it, behind a publication that
    // waits for a PUBREL, come past it.
    bench.pass(10);
    bench.change(2, |held| (held.whole, held.stuck) = (OWN + 58, true));
    // Then the store gives nothing back: a shortage.
    bench.stuck(0, true);
    // Told again: the time at which it must look has changed.
    assert_eq!(bench.told(1), [First, First, HasRoom]);
    bench.pass(4);
    bench.look_at(3);
    assert_eq!((bench.told(0), bench.told(2)), (vec![], vec![]));
    bench.pass(1);
    bench.look_at(3);
    assert_eq!((bench.told(0), bench.told(2)), (vec![Over], vec![]));
}

/// A packet that fits in what is left to its connection waits no more,
/// wherever it is in the line.
#[test]
fn whoever_needs_no_more_room_leaves_the_line_at_once() {
    let bench = Bench::new(100 * KIB, 3);
    bench.sends(0, 102 * KIB);
    bench.change(2, |held| held.whole = 1_500);
    assert!(!bench.ask(1, 50 * KIB) && !bench.ask(2, 1_800));
    bench.admits(2, 1_000);
    assert_eq!(bench.told(2), []);
    bench.admits(2, 500);
    assert_eq!(bench.told(2), [HasRoom]);
    bench.ends(2);
    assert_eq!(bench.count(), 100 * KIB);
    assert_eq!(bench.told(1), [First]);
}

/// What the store gives back is waited for, however long it takes. What it does
/// not give is a shortage.
#[test]
fn a_slow_store_is_no_shortage() {
    let mut bench = Bench::new(100 * KIB, 3);
    bench.sends(0, 60 * KIB);
    bench.sends(1, 44 * KIB);
    assert!(!bench.ask(2, 90 * KIB));
    assert_eq!(bench.look_at(2), Some(Duration::from_secs(5)));
    bench.pass(3_600);
    assert_eq!(bench.look_at(2), None);
    assert_eq!((bench.told(0), bench.told(1)), (vec![], vec![]));
    assert_eq!(bench.told(2), [First]);
    // 58 KiB of the 88 are to come back, and 42 are with the other one.
    bench.stuck(1, true);
    assert_eq!(bench.told(2), [HasRoom]);
    assert_eq!(bench.count(), (58 + 42 + 88) * KIB);
}

/// Packets that wait for a PUBREL, or for answers that their client does not
/// read, are not those that the store gives back: with them alone, the first
/// of those that wait goes past the limit.
#[test]
fn packets_that_wait_for_their_client_are_not_those_of_the_store() {
    let bench = Bench::new(100 * KIB, 2);
    bench.sends(0, 80 * KIB);
    bench.stuck(0, true);
    assert!(bench.ask(1, 50 * KIB));
    assert_eq!(bench.told(1), []);
    assert_eq!(bench.count(), (78 + 48) * KIB);
}

/// The PUBREC that fills the places of a connection, or the answer that fills
/// its output, moves no byte, and changes what is to come back: the line is
/// looked at.
#[test]
fn a_connection_that_waits_for_its_client_wakes_the_first_of_the_line() {
    let bench = Bench::new(100 * KIB, 2);
    bench.sends(0, 80 * KIB);
    assert!(!bench.ask(1, 50 * KIB));
    assert_eq!(bench.told(1), [First]);
    bench.stuck(0, true);
    assert_eq!(bench.told(1), [HasRoom]);
}

/// Two connections whose packets wait for their client take 4 MiB.
fn taken_by_two(connections: usize) -> Bench {
    let bench = Bench::new(4 * MIB, connections);
    for index in [0, 1] {
        bench.sends(index, MIB);
        bench.sends(index, MIB);
        bench.stuck(index, true);
    }
    assert_eq!(bench.count(), 4 * MIB - 2 * OWN);
    bench
}

/// One connection at a time goes past the limit, by two of the longest
/// packets at most, and its second one does not wait in the line.
#[test]
fn one_connection_at_a_time_goes_past_the_limit() {
    let bench = taken_by_two(4);
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    assert_eq!(bench.told(3), [First]);
    bench.ends(2);
    // The second packet of the turn, and no more than two of the longest.
    bench.sends(2, MIB);
    bench.sends(2, OWN);
    assert_eq!(bench.count(), 6 * MIB - 2 * OWN);
    bench.stuck(2, true);
    assert!(!bench.ask(2, KIB));
    assert_eq!(bench.count(), 6 * MIB - 2 * OWN);
    // It waits before the line, where a connection that has packets waits too.
    assert_eq!(bench.told(2), [First]);
    assert!(!bench.ask(0, MIB));
    assert_eq!((bench.told(3), bench.told(0)), (vec![], vec![]));
}

/// The end of a turn is the room within its limit: it goes on when a packet of
/// its own is admitted above it, and ends below it though it has them all.
#[test]
fn a_turn_ends_within_the_limit_and_for_no_other_reason() {
    let bench = Bench::new(100 * KIB, 3);
    bench.sends(0, 82 * KIB);
    bench.sends(1, 10 * KIB);
    bench.stuck(0, true);
    // The store alone gives 8 KiB back.
    assert!(bench.ask(1, 60 * KIB) && !bench.ask(2, 60 * KIB));
    assert_eq!(bench.told(2), [First]);
    bench.admits(1, 10 * KIB);
    bench.ends(1);
    bench.stuck(1, true);
    assert_eq!(bench.told(2), []);
    assert_eq!(bench.count(), (80 + 58) * KIB);
    // The others give their room back: the next one has its turn.
    bench.stuck(0, false);
    assert_eq!(bench.told(2), []);
    bench.admits(0, 82 * KIB);
    assert_eq!(bench.told(2), [HasRoom]);
    assert_eq!(bench.count(), 2 * 58 * KIB);
    // What the first one asks for now is one of the line.
    assert!(!bench.ask(1, 5 * KIB));
    assert_eq!(bench.told(1), [First]);
}

/// The connection in turn that wants more than its two packets goes behind
/// those that wait when the room is within its limit.
#[test]
fn a_turn_that_ends_goes_behind_those_that_wait() {
    let bench = taken_by_two(4);
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    bench.ends(2);
    bench.sends(2, MIB);
    bench.stuck(2, true);
    assert!(!bench.ask(2, MIB));
    assert_eq!((bench.told(2), bench.told(3)), (vec![First], vec![First]));
    bench.stuck(0, false);
    bench.admits(0, 2 * MIB);
    // 4 MiB less 4 KiB stay: another turn, which is not its own.
    assert_eq!((bench.told(2), bench.told(3)), (vec![], vec![HasRoom]));
}

/// The connection in turn that has read its two packets waits as long as a
/// packet of another client is on its way, or with the store.
#[test]
fn a_turn_waits_for_a_long_packet_of_another_client() {
    let mut bench = Bench::new(2 * MIB, 3);
    bench.sends(0, MIB);
    bench.stuck(0, true);
    assert!(bench.ask(2, MIB) && bench.ask(1, MIB));
    bench.ends(1);
    bench.sends(1, MIB);
    bench.stuck(1, true);
    assert!(!bench.ask(1, MIB) && !bench.ask(0, MIB));
    assert_eq!(bench.told(1), [First]);
    bench.pass(4);
    bench.ends(2);
    bench.pass(4);
    bench.look_at(1);
    assert_eq!((bench.told(0), bench.told(2)), (vec![], vec![]));
    assert!(!bench.told(1).contains(&Over));
    bench.admits(2, MIB);
    // Nothing moves any more.
    bench.closes_the_turn(1);
}

/// When all the room belongs to connections that wait for some, and whose
/// packets wait for their client, one of them is closed, and one alone.
#[test]
fn one_client_is_closed_when_no_room_can_move() {
    let mut bench = taken_by_two(3);
    assert!(bench.ask(2, MIB) && !bench.ask(0, MIB) && !bench.ask(1, MIB));
    bench.ends(2);
    bench.sends(2, MIB);
    assert!(!bench.ask(2, MIB));
    assert_eq!((bench.told(2), bench.told(0)), (vec![First], vec![First]));
    bench.stuck(2, true);
    bench.closes_the_turn(2);
    assert_eq!(bench.told(0), [First]);
    // The next one goes past the limit once the room of this one is back.
    bench.room.leave(&bench.connections[2], bench.now, |_| {});
    assert_eq!(bench.told(0), []);
    bench.change(2, |held| held.whole = 0);
    assert_eq!((bench.told(0), bench.told(1)), (vec![HasRoom], vec![First]));
}

/// A long answer beside a request that the store has: the connection in turn
/// waits for the store, however long it takes, and is closed only once all that
/// it holds is unread.
#[test]
fn a_turn_waits_for_a_request_that_the_store_has_beside_an_unread_answer() {
    let mut bench = taken_by_two(3);
    assert!(bench.ask(2, MIB) && !bench.ask(0, MIB) && !bench.ask(1, MIB));
    bench.ends(2);
    bench.sends(2, MIB);
    bench.answers(2, MIB, 300 * KIB);
    assert!(!bench.ask(2, MIB));
    assert_eq!((bench.told(2), bench.told(0)), (vec![First], vec![First]));
    for _ in 0..3 {
        bench.pass(20);
        bench.look_at(2);
        let told = |index| bench.told(index).contains(&Over);
        assert!(!told(0) && !told(1) && !told(2));
    }
    bench.answers(2, MIB, 300 * KIB);
    bench.closes_the_turn(2);
}

/// An output that is full for a moment closes nobody: the time during which
/// nothing can move begins again.
#[test]
fn an_output_that_is_full_for_a_moment_closes_nobody() {
    let mut bench = taken_by_two(3);
    assert!(bench.ask(2, MIB) && !bench.ask(0, MIB) && !bench.ask(1, MIB));
    bench.ends(2);
    bench.sends(2, MIB);
    assert!(!bench.ask(2, MIB));
    for _ in 0..3 {
        bench.stuck(2, true);
        bench.pass(4);
        bench.stuck(2, false);
        bench.look_at(2);
    }
    bench.pass(1);
    bench.look_at(2);
    assert!(!bench.told(2).contains(&Over));
    bench.stuck(2, true);
    bench.closes_the_turn(2);
}

/// The start of a packet that waits for room moves no more than whole packets
/// that wait for their client.
#[test]
fn the_start_of_a_packet_that_waits_does_not_move() {
    let mut bench = taken_by_two(4);
    bench.change(3, |held| held.read = 32 * KIB);
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    assert!(!bench.ask(0, MIB) && !bench.ask(1, MIB));
    bench.ends(2);
    bench.sends(2, MIB);
    bench.stuck(2, true);
    assert_eq!(bench.told(2), []);
    assert!(!bench.ask(2, MIB));
    bench.closes_the_turn(2);
}

/// A turn that holds nothing any more ends, though what others had read before
/// keeps the count above the limit.
#[test]
fn a_turn_that_holds_nothing_ends() {
    let bench = Bench::new(100 * KIB, 3);
    bench.sends(0, 102 * KIB);
    bench.change(0, |held| held.read = 10 * KIB);
    bench.stuck(0, true);
    assert!(bench.ask(1, 50 * KIB) && !bench.ask(2, 50 * KIB));
    bench.ends(1);
    assert_eq!(bench.told(2), [First]);
    bench.admits(1, 50 * KIB);
    assert_eq!(bench.told(2), [HasRoom]);
    assert_eq!(bench.count(), (110 + 48) * KIB);
}

/// In a shortage, a client that leaves its packet there is closed after its
/// time, and no other; one whose bytes come has a second for each 32 KiB.
#[test]
fn a_silent_client_is_closed_and_a_slow_one_is_kept() {
    let mut bench = Bench::new(2 * MIB, 4);
    assert!(bench.ask(0, MIB) && bench.ask(1, MIB));
    bench.pass(600);
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    for second in 1..=30 {
        assert!(bench.look_at(3).is_some());
        bench.pass(1);
        for index in [1, 2] {
            bench.change(index, |held| held.came += 32 * KIB as u64);
        }
        bench.look_at(3);
        let over = if second == 5 { vec![Over] } else { vec![] };
        assert_eq!(bench.told(0), over, "after {second} s");
        assert_eq!((bench.told(1), bench.told(2)), (vec![], vec![]));
    }
}

/// The broker is stopped while others wait for the room of a client. Its time is
/// that of a broker that runs, when it is judged and when it stops being: a
/// client that goes on is kept, and a silent one is closed.
#[test]
fn a_stop_of_the_broker_is_not_the_time_of_a_client() {
    use crate::gaps::look;
    let mut now = Instant::now();
    for goes_on in [false, true] {
        // What the stop before gave is used up.
        for _ in 0..30 {
            now += Duration::from_millis(500);
            look(now);
        }
        let mut bench = Bench::new(2 * MIB, 4);
        bench.now = now;
        assert!(bench.ask(0, MIB) && bench.ask(1, MIB));
        assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
        for _ in 0..9 {
            bench.now += Duration::from_millis(500);
            look(bench.now);
        }
        // 500 ms before its end.
        bench.pass(120);
        look(bench.now);
        for index in [1, 2] {
            bench.change(index, |held| held.came += MIB as u64);
        }
        assert_eq!(bench.look_at(3), Some(crate::gaps::GRACE));
        assert_eq!(bench.told(0), []);
        if goes_on {
            // Its bytes come, and its next packet waits for its answer.
            bench.ends(0);
            bench.answers(0, MIB, MIB);
            bench.look_at(3);
            assert_eq!(bench.told(0), [], "closed for the time of the stop");
        }
        for _ in 0..10 {
            bench.now += Duration::from_millis(500);
            look(bench.now);
            bench.look_at(3);
        }
        // The time of the two others ended in the stop too. They are before it
        // if it went on, and what they hold is then enough.
        let expected = if goes_on { vec![] } else { vec![Over] };
        assert_eq!(bench.told(0), expected, "it goes on: {goes_on}");
        now = bench.now;
    }
}

/// In a shortage, a client that does not read its long answers is closed after
/// its time, and one that has read them is not.
#[test]
fn a_client_that_reads_no_long_answer_is_closed_in_a_shortage() {
    let mut bench = Bench::new(2 * MIB, 4);
    for (index, answer) in [(0, 750 * KIB), (0, 750 * KIB), (1, 500 * KIB)] {
        bench.sends(index, MIB);
        bench.answers(index, MIB, answer);
    }
    assert_eq!(bench.count(), 2_000 * KIB - 2 * OWN);
    bench.pass(600);
    assert_eq!((bench.told(0), bench.told(1)), (vec![], vec![]));
    assert!(bench.ask(2, MIB));
    bench.ends(2);
    assert!(!bench.ask(3, MIB));
    bench.pass(4);
    bench.change(1, |held| held.unread = 0);
    assert_eq!(bench.told(0), []);
    bench.pass(1);
    bench.look_at(3);
    assert_eq!((bench.told(0), bench.told(1)), (vec![Over], vec![]));
    assert_eq!(bench.told(2), []);
}

/// A client that has had the time of a shortage is kept as long as there is
/// none.
#[test]
fn a_slow_client_is_kept_without_a_shortage() {
    let mut bench = Bench::new(2 * MIB, 5);
    assert!(bench.ask(0, MIB));
    bench.sends(1, MIB);
    assert!(!bench.ask(2, MIB) && !bench.ask(3, MIB));
    bench.pass(5);
    assert_eq!(bench.look_at(2), None);
    assert_eq!(bench.told(0), []);
    // The store has nothing more to give. The first of the line goes on, and
    // the second one needs what the client holds.
    bench.stuck(1, true);
    assert_eq!(bench.told(2), [First, HasRoom]);
    assert_eq!((bench.told(0), bench.told(1)), (vec![Over], vec![]));
}

/// The time of a client runs neither while the store has its packets, nor while
/// it waits for room itself; and what is used of it stays used.
#[test]
fn only_the_time_of_a_client_that_can_act_is_used() {
    let mut bench = Bench::new(2 * MIB, 5);
    for index in [0, 1] {
        bench.sends(index, MIB);
        bench.stuck(index, true);
    }
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    bench.pass(3);
    // A PUBREL comes and the store has the next message; the other client asks
    // for room.
    bench.stuck(0, false);
    assert!(!bench.ask(1, MIB));
    bench.change(2, |held| held.came += MIB as u64);
    bench.pass(20);
    bench.look_at(3);
    assert_eq!((bench.told(0), bench.told(1)), (vec![], vec![]));
    // Two seconds are left to it, and not five. The first of the line, which
    // looks at the times, is told.
    bench.told(3);
    bench.stuck(0, true);
    assert_eq!(bench.told(3), [First]);
    assert_eq!(bench.look_at(3), Some(Duration::from_secs(2)));
    bench.pass(1);
    // A PUBREL at the last moment gives no new time.
    bench.stuck(0, false);
    bench.stuck(0, true);
    assert_eq!(bench.look_at(3), Some(Duration::from_secs(1)));
    bench.pass(1);
    bench.look_at(3);
    assert_eq!((bench.told(0), bench.told(1)), (vec![Over], vec![]));
}

/// The room of a PUBREL gives its client no new time, whatever its length: one
/// that sends each of them at the last moment has had its time. That of a
/// message gives one.
#[test]
fn a_long_pubrel_gives_no_new_time() {
    for pubrel in [true, false] {
        let mut bench = Bench::new(2 * MIB, 4);
        for index in [0, 1, 2] {
            bench.sends(index, MIB);
            bench.stuck(index, true);
        }
        // Only the third client is read.
        for index in [3, 0, 1] {
            assert!(!bench.ask(index, MIB));
        }
        bench.pass(4);
        assert!(bench.asks(2, 5 * KIB, pubrel));
        bench.pass(1);
        bench.look_at(3);
        let over = if pubrel { vec![Over] } else { vec![] };
        assert_eq!(bench.told(2), over);
        if !pubrel {
            bench.pass(4);
            bench.look_at(3);
            assert_eq!(bench.told(2), [Over]);
        }
        assert_eq!((bench.told(0), bench.told(1)), (vec![], vec![]));
    }
}

/// The same when the packet had to wait for its room: the time that its client
/// had used before is still used.
#[test]
fn a_long_pubrel_that_waited_gives_no_new_time() {
    for pubrel in [true, false] {
        let mut bench = Bench::new(2 * MIB, 5);
        for index in [0, 1, 4] {
            bench.sends(index, MIB);
            bench.stuck(index, true);
        }
        assert!(!bench.ask(3, MIB));
        bench.pass(4);
        assert!(!bench.asks(1, 5 * KIB, pubrel) && !bench.ask(2, MIB));
        bench.stuck(4, false);
        bench.admits(4, MIB);
        assert_eq!(bench.told(3), [First, HasRoom]);
        bench.ends(3);
        bench.admits(3, MIB);
        assert_eq!(bench.told(1), [First, HasRoom]);
        bench.pass(1);
        bench.look_at(2);
        let (over, spared) = if pubrel { (1, 0) } else { (0, 1) };
        assert_eq!((bench.told(over), bench.told(spared)), (vec![Over], vec![]));
    }
}

/// When somebody waits after nobody did, a client has all its time again, and
/// what came before does not count for it.
#[test]
fn a_wait_that_begins_gives_each_client_its_time() {
    let mut bench = Bench::new(2 * MIB, 4);
    assert!(bench.ask(0, MIB));
    bench.sends(1, MIB);
    for _ in 0..2 {
        assert!(!bench.ask(2, MIB));
        bench.pass(4);
        bench.admits(1, MIB);
        assert_eq!(bench.told(2), [First, HasRoom]);
        bench.change(0, |held| held.came += 500 * KIB as u64);
        bench.ends(2);
        bench.admits(2, MIB);
        bench.sends(1, MIB);
    }
    bench.stuck(1, true);
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    assert_eq!(bench.look_at(3), Some(Duration::from_secs(5)));
}

/// A connection that ends gives back what it holds, the room that it was given
/// without knowing it, and what the core still has of it once it drops it.
#[test]
fn a_connection_that_ends_gives_all_its_room_back() {
    let bench = Bench::new(100 * KIB, 4);
    bench.sends(0, 80 * KIB);
    bench.change(1, |held| held.read = 5 * KIB);
    for index in 1..4 {
        assert!(!bench.ask(index, 60 * KIB));
    }
    bench.admits(0, 80 * KIB);
    assert_eq!(bench.told(1), [First, HasRoom]);
    assert_eq!((bench.told(2), bench.told(3)), (vec![HasRoom], vec![First]));
    assert_eq!(bench.count(), 2 * 58 * KIB);
    bench.leaves(1);
    assert_eq!(bench.told(3), [HasRoom]);
    assert_eq!(bench.count(), 2 * 58 * KIB);
    bench.ends(2);
    bench.leaves(2);
    bench.leaves(3);
    assert_eq!(bench.count(), 0);
    assert!(bench.connections.iter().all(|c| Arc::strong_count(c) == 1));
}

/// A connection that is told to end asks for nothing more.
#[test]
fn a_connection_that_is_closed_takes_no_rank() {
    let mut bench = Bench::new(2 * MIB, 4);
    assert!(bench.ask(0, MIB) && bench.ask(1, MIB));
    assert!(bench.ask(2, MIB) && !bench.ask(3, MIB));
    bench.pass(5);
    bench.look_at(3);
    let over = |index: &usize| bench.told(*index) == [Over];
    let closed: Vec<usize> = (0..3).filter(over).collect();
    // Two are enough for the one that waits.
    assert_eq!(closed.len(), 2, "{closed:?}");
    assert!(!bench.ask(closed[0], MIB));
    bench.leaves(closed[0]);
    bench.leaves(closed[1]);
    assert_eq!(bench.told(3).last(), Some(&HasRoom));
    assert_eq!(bench.told(closed[0]), []);
}

/// Three long packets, which the store has, fill the room but for its reserve,
/// and two more wait, the first of them connection 3.
fn full_of_long_ones(connections: usize) -> Bench {
    let bench = Bench::with_reserve(connections);
    for index in 0..3 {
        bench.sends(index, MIB);
    }
    assert!(!bench.ask(3, MIB) && !bench.ask(4, MIB));
    assert_eq!(bench.told(3), [First]);
    assert_eq!((bench.count(), bench.reserved()), (3 * (MIB - OWN), 0));
    bench
}

const SHORT: usize = 64 * KIB;

/// A packet of 64 KiB at most does not wait for the long ones, and one that is
/// longer by a byte does.
#[test]
fn a_short_packet_does_not_wait_for_long_ones() {
    let bench = full_of_long_ones(8);
    assert!(bench.ask(5, SHORT) && bench.ask(6, 16 * KIB) && !bench.ask(7, SHORT + 1));
    assert_eq!(bench.reserved(), 80 * KIB - 2 * OWN);
    // It counts with what its connection has already.
    bench.ends(6);
    assert!(!bench.ask(6, 48 * KIB + 1));
    // Once the core has the first packet, the second one is short.
    bench.admits(6, 16 * KIB);
    assert_eq!(bench.told(6), [HasRoom]);
    assert_eq!(bench.told(3), []);
    bench.admits(0, MIB);
    assert_eq!((bench.told(3), bench.told(4)), (vec![HasRoom], vec![First]));
}

/// The reserve keeps its limit. What comes back to it goes to the short packet
/// that has waited most, and to no long one.
#[test]
fn a_full_reserve_serves_short_packets_in_their_order() {
    let bench = full_of_long_ones(30);
    for index in 5..21 {
        bench.sends(index, SHORT);
    }
    assert!(!bench.ask(21, SHORT) && !bench.ask(22, 3 * KIB));
    assert_eq!(bench.reserved(), 16 * (SHORT - OWN));
    bench.admits(9, SHORT);
    assert_eq!(
        (bench.told(21), bench.told(22)),
        (vec![HasRoom], vec![HasRoom])
    );
    assert_eq!((bench.told(3), bench.told(4)), (vec![], vec![]));
    for index in (5..21).filter(|index| *index != 9) {
        bench.admits(index, SHORT);
    }
    assert_eq!(bench.reserved(), SHORT + 3 * KIB - 2 * OWN);
    assert_eq!((bench.told(3), bench.told(4)), (vec![], vec![]));
}

/// A connection whose packets wait for its client does not keep them in the
/// reserve while it waits for a longer one: nothing of it is read meanwhile.
#[test]
fn whoever_waits_for_a_long_packet_leaves_the_reserve() {
    let bench = full_of_long_ones(30);
    let full = bench.count();
    let holds = 40 * KIB - OWN;
    bench.sends(5, 40 * KIB);
    bench.stuck(5, true);
    bench.sends(6, 40 * KIB);
    assert_eq!((bench.count(), bench.reserved()), (full, 2 * holds));
    assert!(!bench.ask(5, MIB) && !bench.ask(6, MIB));
    assert_eq!((bench.count(), bench.reserved()), (full + holds, holds));
    // The store has yet to take those of the other one: they come back.
    bench.admits(6, 30 * KIB);
    assert_eq!(bench.reserved(), 10 * KIB - OWN);
    bench.stuck(6, true);
    assert_eq!(
        (bench.count(), bench.reserved()),
        (full + 50 * KIB - 2 * OWN, 0)
    );
}

/// The whole room keeps its limit, whatever has left the reserve. That is given
/// back to it as the long packets end, before another one is read.
#[test]
fn what_has_left_the_reserve_is_missing_there_until_a_long_packet_ends() {
    let bench = full_of_long_ones(60);
    let mut left = 0;
    for index in 5..60 {
        if !bench.ask(index, SHORT) {
            break;
        }
        bench.ends(index);
        bench.stuck(index, true);
        assert!(!bench.ask(index, MIB));
        left += 1;
        assert_eq!(bench.reserved(), 0);
        assert!(bench.count() <= LIMIT);
    }
    // 16 of them, and one had room besides in what the long ones have left.
    assert_eq!(left, 16);
    assert_eq!(bench.told(5 + left), []);
    bench.admits(0, MIB);
    assert_eq!(bench.told(5 + left), [HasRoom]);
    assert_eq!((bench.told(3), bench.told(4)), (vec![], vec![]));
}

/// What has left the reserve is not taken for what the store gives back, though
/// the store has it again: others may leave the reserve in their turn, and the
/// first in the line would wait for ever. It goes past the limit instead.
#[test]
fn what_has_left_the_reserve_does_not_hold_the_line() {
    let bench = Bench::with_reserve(8);
    for (index, length) in [(0, MIB), (1, 900 * KIB), (2, MIB)] {
        bench.sends(index, length);
    }
    bench.stuck(0, true);
    bench.stuck(1, true);
    // The store is to give the third packet back, which is enough.
    assert!(!bench.ask(3, MIB));
    assert_eq!(bench.told(3), [First]);
    for index in 4..8 {
        assert_eq!(bench.told(3), []);
        bench.sends(index, 40 * KIB);
        bench.stuck(index, true);
        assert!(!bench.ask(index, MIB));
        bench.stuck(index, false);
    }
    assert_eq!(bench.told(3), [HasRoom]);
}

/// The turn of a connection past the limit takes nothing from the reserve.
#[test]
fn a_turn_leaves_the_reserve_to_the_short_packets() {
    let bench = full_of_long_ones(8);
    for index in 0..3 {
        bench.stuck(index, true);
    }
    assert_eq!(bench.told(3), [HasRoom]);
    bench.ends(3);
    bench.sends(3, MIB);
    assert_eq!(bench.count(), 5 * MIB - 4 * OWN);
    assert!(bench.ask(5, SHORT));
    // Nor does a short packet end the turn.
    assert!(!bench.ask(6, MIB));
    assert_eq!(bench.told(4), [First]);
}

/// A client that sends no faster than it must has its two longest packets read
/// in its turn, though it pauses between them.
#[test]
fn a_slow_client_sends_two_packets_in_its_turn() {
    let mut bench = taken_by_two(3);
    assert!(bench.ask(2, MIB));
    assert!(!bench.ask(0, 10) && !bench.ask(1, 10));
    for packet in 1..=2 {
        for _ in 0..32 {
            bench.pass(1);
            bench.change(2, |held| held.came += 32 * KIB as u64);
            bench.look_at(0);
        }
        bench.ends(2);
        bench.stuck(2, true);
        bench.pass(4);
        assert_eq!(bench.ask(2, MIB), packet == 1);
    }
    assert!(!bench.told(2).contains(&Over));
}

/// A turn has the time of one client, whatever it is given. One that owes the
/// reading of an answer, and sends a few bytes each time that its own time is
/// nearly over, would keep its turn otherwise, and nobody else has any.
#[test]
fn a_turn_has_one_time() {
    let mut bench = Bench::new(2 * MIB, 4);
    for index in [0, 1] {
        bench.sends(index, MIB);
        bench.stuck(index, true);
    }
    assert!(bench.ask(2, 7 * KIB));
    bench.ends(2);
    bench.answers(2, 7 * KIB, 7 * KIB);
    assert!(bench.ask(2, 10));
    for index in [0, 1] {
        assert!(!bench.ask(index, 10));
    }
    assert!(!bench.ask(3, MIB));
    // It has room once more within its time, then waits, and is closed.
    let mut rooms = Vec::new();
    for _ in 0..4 {
        bench.pass(4);
        bench.look_at(2);
        if bench.connections[2].held.get().room > 0 {
            bench.ends(2);
            bench.admits(2, 10);
            rooms.push(bench.ask(2, 10));
        }
    }
    assert_eq!(rooms, [true, false]);
    assert_eq!(bench.told(2).last(), Some(&Over));
    bench.leaves(2);
    assert_eq!(bench.told(0).last(), Some(&HasRoom));
}

/// What has left the reserve may keep the room past its limit once the turn has
/// given all its own back. The next connection has its turn then, and the first
/// one, which has done all it can, is not closed.
#[test]
fn a_turn_ends_when_all_its_room_has_come_back() {
    let bench = full_of_long_ones(8);
    for index in [5, 6] {
        bench.sends(index, 40 * KIB);
        bench.stuck(index, true);
        assert!(!bench.ask(index, MIB));
    }
    for index in 0..3 {
        bench.stuck(index, true);
    }
    assert_eq!(bench.told(3), [HasRoom]);
    bench.ends(3);
    bench.sends(3, MIB);
    assert!(!bench.ask(3, MIB));
    bench.admits(3, MIB);
    assert!(!bench.told(4).contains(&HasRoom));
    bench.admits(3, MIB);
    assert_eq!(bench.told(4).last(), Some(&HasRoom));
}

/// A client that holds some of the reserve, and does nothing, is closed after
/// its time if a short packet waits for it, and only then.
#[test]
fn a_silent_client_leaves_the_reserve_to_another_short_packet() {
    let mut bench = full_of_long_ones(30);
    for index in 5..21 {
        assert!(bench.ask(index, SHORT));
        bench.pass(1);
    }
    bench.pass(600);
    bench.look_at(3);
    assert!((5..21).all(|index| bench.told(index).is_empty()));
    assert!(!bench.ask(21, SHORT));
    assert_eq!(bench.told(5), [Over]);
    assert!((6..21).all(|index| bench.told(index).is_empty()));
    bench.leaves(5);
    assert_eq!(bench.told(21), [HasRoom]);
}

/// Once nobody waits, what a connection has in the reserve counts in the room
/// that it reads ahead in.
#[test]
fn nothing_is_read_ahead_in_the_reserve() {
    let bench = full_of_long_ones(6);
    assert!(bench.ask(5, SHORT));
    for index in 0..3 {
        bench.admits(index, MIB);
    }
    assert_eq!(
        (bench.told(3), bench.told(4)),
        (vec![HasRoom], vec![First, HasRoom])
    );
    assert!(!bench.room.is_short());
    bench.ends(5);
    bench.change(5, |held| held.read = 32 * KIB);
    assert_eq!(bench.reserved(), 0);
    assert_eq!(bench.count(), 2 * MIB + SHORT + 32 * KIB - 3 * OWN);
}

/// What a client sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sent {
    /// A PUBLISH, its length and its QoS.
    Publish(usize, u8),
    /// Its length: 4 bytes, or more with properties.
    Pubrel(usize),
}

impl Sent {
    fn length(self) -> usize {
        match self {
            Sent::Publish(length, _) | Sent::Pubrel(length) => length,
        }
    }
}

/// How a client behaves.
#[derive(Clone, Copy)]
struct Client {
    /// The bytes that it sends in a second.
    rate: usize,
    /// It stops after so many bytes.
    stops_after: usize,
    /// It reads no answer before the broker has read all that it has sent.
    one_thread: bool,
    /// It never reads an answer.
    deaf: bool,
    /// This message follows each one that ends.
    flows: Option<Sent>,
    /// The length of its PUBRELs.
    pubrel: usize,
}

const FAST: Client = Client {
    rate: 100 * MIB,
    stops_after: usize::MAX,
    one_thread: false,
    deaf: false,
    flows: None,
    pubrel: 4,
};
/// It begins a message of 1 MiB, and stops.
const SILENT: Client = Client {
    stops_after: 10 * KIB,
    ..FAST
};
const ONE_THREAD: Client = Client {
    one_thread: true,
    ..FAST
};
/// The exchanges that a connection may have open.
const PLACES: usize = crate::capacities::DEFAULT_INFLIGHT as usize;

/// One of them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Free,
    /// The store has the message, of this QoS, and answers then.
    Store(Instant, u8),
    /// The client has not read the answer.
    Answer(u8),
    /// The client has sent its PUBREL, or is about to.
    Pubrel,
}

/// The answers that leave though the client reads none.
const OUTPUT: usize = 4;
const TICK: Duration = Duration::from_millis(10);
const LIMIT: usize = 4 * MIB;

struct Peer {
    client: Client,
    /// The packets that the broker has not read whole.
    sent: VecDeque<Sent>,
    /// Their bytes that have not left the client, those that wait in the
    /// socket, and those of the first one that are counted as come.
    unsent: usize,
    socket: usize,
    counted: usize,
    /// What the client sends before it stops.
    left: usize,
    waits: bool,
    lane: VecDeque<(usize, u8)>,
    places: [Place; PLACES],
    looks_at: Option<Instant>,
    admitted: usize,
    closed: bool,
}

impl Peer {
    fn is_done(&self) -> bool {
        self.sent.is_empty() && self.lane.is_empty()
    }
}

/// What a transport reads, what the core admits and what the store answers,
/// with nothing else of a broker.
struct Broker {
    bench: Bench,
    peers: Vec<Peer>,
    store: Duration,
    /// The most that the room has held.
    most: usize,
    begun: Instant,
}

impl Broker {
    fn new(store: Duration, clients: Vec<(Client, Vec<Sent>)>) -> Self {
        let bench = Bench::with_reserve(clients.len());
        let peers = clients.into_iter().map(|(client, sent)| Peer {
            client,
            unsent: sent.iter().map(|sent| sent.length()).sum(),
            sent: sent.into(),
            socket: 0,
            counted: 0,
            left: client.stops_after,
            waits: false,
            lane: VecDeque::new(),
            places: [Place::Free; PLACES],
            looks_at: None,
            admitted: 0,
            closed: false,
        });
        Self {
            peers: peers.collect(),
            begun: bench.now,
            bench,
            store,
            most: 0,
        }
    }

    /// Runs until `done`, for `seconds` at most: whether it was.
    fn run(&mut self, seconds: u64, done: impl Fn(&[Peer]) -> bool) -> bool {
        let end = self.bench.now + Duration::from_secs(seconds);
        while self.bench.now < end && !done(&self.peers) {
            for index in 0..self.peers.len() {
                if !self.peers[index].closed {
                    self.client(index);
                    self.transport(index);
                }
                if !self.peers[index].closed {
                    self.core(index);
                }
            }
            self.most = (self.most).max(self.bench.count() + self.bench.reserved());
            self.bench.now += TICK;
        }
        done(&self.peers)
    }

    fn client(&mut self, index: usize) {
        let peer = &mut self.peers[index];
        let sends = peer.unsent.min(peer.client.rate / 100).min(peer.left);
        peer.unsent -= sends;
        peer.left -= sends;
        peer.socket += sends;
        let blocked = peer.client.one_thread && peer.unsent + peer.socket > 0;
        if peer.client.deaf || blocked {
            return;
        }
        for place in 0..PLACES {
            if let Place::Answer(qos) = self.peers[index].places[place] {
                if qos == 2 {
                    self.peers[index].places[place] = Place::Pubrel;
                    let pubrel = self.peers[index].client.pubrel;
                    self.sends(index, Sent::Pubrel(pubrel));
                } else {
                    self.ends(index, place);
                }
            }
        }
    }

    fn sends(&mut self, index: usize, sent: Sent) {
        self.peers[index].sent.push_back(sent);
        self.peers[index].unsent += sent.length();
    }

    /// A message is done, and frees its place.
    fn ends(&mut self, index: usize, place: usize) {
        self.peers[index].places[place] = Place::Free;
        if let Some(next) = self.peers[index].client.flows {
            self.sends(index, next);
        }
    }

    fn transport(&mut self, index: usize) {
        let now = self.bench.now;
        for verdict in self.bench.told(index) {
            match verdict {
                HasRoom => self.peers[index].waits = false,
                First => self.peers[index].looks_at = Some(now),
                Over => {
                    self.peers[index].closed = true;
                    self.bench.leaves(index);
                    return;
                }
            }
        }
        if self.peers[index].looks_at.is_some_and(|at| at <= now) {
            let next = self.bench.room.look_at(&self.bench.connections[index], now);
            self.peers[index].looks_at = next;
        }
        while !self.peers[index].waits && self.peers[index].socket > 0 {
            self.read(index);
        }
    }

    /// One read of the socket, and the packets that it ends.
    fn read(&mut self, index: usize) {
        let held = self.bench.connections[index].held();
        let at_most = if held.room > held.read {
            held.room - held.read
        } else if self.bench.room.is_short() {
            // Enough to know the next packet, whatever it holds.
            let own = OWN.saturating_sub(held.all());
            own.max(9_usize.saturating_sub(held.read))
        } else {
            32 * KIB
        };
        let peer = &mut self.peers[index];
        let read = peer.socket.min(at_most);
        peer.socket -= read;
        self.bench.change(index, |held| held.read += read);
        while let Some(&first) = self.peers[index].sent.front() {
            let length = first.length();
            let held = self.bench.connections[index].held();
            let pubrel = matches!(first, Sent::Pubrel(_));
            let asks = !pubrel || length > 9;
            if held.read < length {
                if !pubrel && held.read > 0 {
                    let counted = std::mem::replace(&mut self.peers[index].counted, held.read);
                    let more = (held.read - counted) as u64;
                    self.bench.change(index, |held| held.came += more);
                }
                let own_is_full = held.read + held.whole >= OWN;
                if asks && held.room < length && own_is_full && held.needs(length) > 0 {
                    self.peers[index].waits = !self.bench.asks(index, length, pubrel);
                }
                return;
            }
            let counted = std::mem::take(&mut self.peers[index].counted);
            self.peers[index].sent.pop_front();
            self.bench.change(index, |held| {
                (held.read, held.room) = (held.read - length, 0);
                if !pubrel {
                    held.whole += length;
                    held.came += (length - counted) as u64;
                }
            });
            match first {
                Sent::Publish(length, qos) => self.peers[index].lane.push_back((length, qos)),
                Sent::Pubrel(_) => {
                    let mut places = self.peers[index].places.iter();
                    let place = places.position(|place| *place == Place::Pubrel);
                    self.ends(index, place.expect("an exchange"));
                }
            }
            self.core(index);
        }
    }

    fn core(&mut self, index: usize) {
        let now = self.bench.now;
        for place in &mut self.peers[index].places {
            if let Place::Store(until, qos) = *place
                && until <= now
            {
                *place = Place::Answer(qos);
            }
        }
        while let Some(&(length, qos)) = self.peers[index].lane.front() {
            let peer = &mut self.peers[index];
            let unread = peer.places.iter();
            let unread = unread.filter(|place| matches!(place, Place::Answer(_)));
            let refused = qos > 0 && unread.count() >= OUTPUT;
            let to_end = |place: &Place| matches!(place, Place::Answer(2) | Place::Pubrel);
            let stuck = refused || qos > 0 && peer.places.iter().all(to_end);
            if self.bench.connections[index].held().stuck != stuck {
                self.bench.stuck(index, stuck);
            }
            let free = peer.places.iter().position(|place| *place == Place::Free);
            match free {
                _ if refused => return,
                _ if qos == 0 => {}
                Some(place) => peer.places[place] = Place::Store(now + self.store, qos),
                None => return,
            }
            peer.lane.pop_front();
            peer.admitted += 1;
            self.bench.admits(index, length);
        }
        if self.bench.connections[index].held().stuck {
            self.bench.stuck(index, false);
        }
    }

    /// No more than one connection was closed for each time of a client.
    fn assert_closed_one_at_a_time(&self) {
        let (closed, passed) = (self.closed(), self.bench.now - self.begun);
        let most = passed.as_secs() as usize / 5;
        assert!(closed.len() <= most, "{closed:?} in {passed:?}");
    }

    fn closed(&self) -> Vec<usize> {
        let all = 0..self.peers.len();
        all.filter(|index| self.peers[*index].closed).collect()
    }

    /// The limit was passed by two of the longest packets at most, and by a
    /// read that began while there was room.
    fn assert_within(&self) {
        let most = LIMIT + 2 * LONGEST + 32 * KIB;
        assert!(self.most <= most, "{}", self.most);
    }
}

/// Fourteen clients leave a message of 1 MiB unended, and one at 1 Mbit/s
/// sends its own to the end.
#[test]
fn a_client_at_one_megabit_passes_silent_ones() {
    let slow = Client {
        rate: 125_000,
        ..FAST
    };
    let message = vec![Sent::Publish(MIB, 1)];
    let mut clients = vec![(SILENT, message.clone()); 14];
    clients.push((slow, message));
    let mut broker = Broker::new(TICK, clients);
    assert!(broker.run(120, |peers| peers[14].admitted == 1));
    broker.assert_within();
    // Nobody waits for those that are left.
    broker.run(120, |_| false);
    let closed = broker.closed();
    assert!(!closed.contains(&14), "{closed:?}");
    assert!((9..=12).contains(&closed.len()), "{closed:?}");
}

/// A long message passes beside clients that have as many messages at QoS 2 under
/// way as they have places, and never pause.
#[test]
fn a_long_message_passes_beside_qos2_flows_that_never_pause() {
    let message = Sent::Publish(64 * KIB, 2);
    let flow = Client {
        flows: Some(message),
        ..FAST
    };
    let mut clients = vec![(flow, vec![message; PLACES]); 41];
    clients.push((FAST, vec![Sent::Publish(MIB, 1)]));
    let mut broker = Broker::new(2 * TICK, clients);
    assert!(broker.run(60, |peers| peers[41].admitted == 1));
    broker.assert_within();
    assert!(!broker.peers[41].closed);
    broker.assert_closed_one_at_a_time();
    // Those that are left go on.
    let admitted = |broker: &Broker| broker.peers.iter().map(|peer| peer.admitted).sum::<usize>();
    let before = admitted(&broker);
    broker.run(10, |_| false);
    let after = admitted(&broker);
    assert!(after > before + 100, "{before} then {after}");
    broker.assert_closed_one_at_a_time();
}

/// So does it among short messages at QoS 1 that would always find room before
/// it, and nobody is closed. Two answers come at a time, so none of these
/// clients is ever waited for: the long message has no turn past the limit.
#[test]
fn a_long_message_passes_among_short_ones_that_never_pause() {
    let message = Sent::Publish(8 * KIB, 1);
    let flow = Client {
        rate: 2 * message.length() * 100,
        flows: Some(message),
        ..FAST
    };
    // Twelve wait behind those that have a place, and the store answers a
    // little after the last place is taken.
    let mut clients = vec![(flow, vec![message; PLACES + 12]); 38];
    clients.push((FAST, Vec::new()));
    let mut broker = Broker::new((PLACES / 2 + 5) as u32 * TICK, clients);
    broker.run(1, |_| false);
    let held = broker.bench.count() + broker.bench.reserved();
    // A quarter is kept for the connections that hold little; the rest is full
    // when less than one of these messages is missing.
    let full = LIMIT - LIMIT / 4;
    assert!((full - message.length()..LIMIT).contains(&held), "{held}");
    broker.sends(38, Sent::Publish(MIB, 1));
    assert!(broker.run(10, |peers| peers[38].admitted == 1));
    broker.assert_within();
    assert!(broker.closed().is_empty());
}

/// PUBRELs that are too long to pass without room get some, one client after
/// the other, though the exchanges that they end fill it.
#[test]
fn long_pubrels_in_a_full_room_all_pass() {
    let client = Client {
        pubrel: 10 * KIB,
        ..FAST
    };
    let clients = vec![(client, vec![Sent::Publish(100 * KIB, 2); 16]); 10];
    let mut broker = Broker::new(TICK, clients);
    assert!(broker.run(60, |peers| peers.iter().all(Peer::is_done)));
    assert!(broker.closed().is_empty());
    broker.assert_within();
}

/// Clients that read no answer before their send returns all send everything:
/// one at a time goes past the limit.
#[test]
fn clients_blocked_in_their_send_all_go_on() {
    for qos in [1, 2] {
        let clients = vec![(ONE_THREAD, vec![Sent::Publish(200 * KIB, qos); 8]); 20];
        let mut broker = Broker::new(TICK, clients);
        assert!(broker.run(60, |peers| peers.iter().all(Peer::is_done)));
        assert!(broker.closed().is_empty(), "QoS {qos}");
        broker.assert_within();
    }
}

/// A PUBREL behind a small message, which waits behind other exchanges, is
/// read though the room is taken.
#[test]
fn a_pubrel_behind_a_small_publish_is_read() {
    let mut clients = vec![(FAST, vec![Sent::Publish(900, 2); 40]); 4];
    clients.extend(vec![(SILENT, vec![Sent::Publish(MIB, 1)]); 5]);
    let mut broker = Broker::new(TICK, clients);
    assert!(broker.run(30, |peers| peers[..4].iter().all(Peer::is_done)));
    let closed = broker.closed();
    assert!(closed.iter().all(|index| *index >= 4), "{closed:?}");
}

/// A store that answers after 65 s closes nobody, though its clients have sent
/// more than the room.
#[test]
fn a_late_store_uses_nothing_of_the_time_of_a_client() {
    let mut clients = vec![(ONE_THREAD, vec![Sent::Publish(100 * KIB, 1); 12]); 13];
    clients.push((FAST, vec![Sent::Publish(500 * KIB, 2); 8]));
    let mut broker = Broker::new(Duration::from_secs(65), clients);
    assert!(broker.run(2_000, |peers| peers.iter().all(Peer::is_done)));
    assert!(broker.closed().is_empty());
    broker.assert_within();
}

/// Long messages that the store takes a minute for keep no short one waiting,
/// whatever the QoS, and close nobody.
#[test]
fn short_messages_pass_beside_long_ones_that_take_a_minute() {
    let mut clients = vec![(FAST, vec![Sent::Publish(MIB, 1); 12]); 6];
    let short = |qos| (FAST, vec![Sent::Publish(16 * KIB, qos); 8]);
    clients.extend([short(0), short(1), short(2)]);
    let mut broker = Broker::new(Duration::from_secs(60), clients);
    assert!(broker.run(1, |peers| peers[6..].iter().all(|peer| peer.admitted == 8)));
    assert!(broker.run(2_000, |peers| peers.iter().all(Peer::is_done)));
    assert!(broker.closed().is_empty());
    broker.assert_within();
}

/// Clients that never read their answers leave the room to the others.
#[test]
fn clients_that_never_read_their_answers_leave_the_room_to_the_others() {
    let deaf = Client { deaf: true, ..FAST };
    let mut clients = vec![(deaf, vec![Sent::Publish(200 * KIB, 1); 20]); 10];
    clients.extend(vec![(FAST, vec![Sent::Publish(500 * KIB, 1); 8]); 5]);
    let mut broker = Broker::new(TICK, clients);
    assert!(broker.run(60, |peers| peers[10..].iter().all(Peer::is_done)));
    let closed = broker.closed();
    assert!(closed.iter().all(|index| *index < 10), "{closed:?}");
    broker.assert_within();
}

/// Clients of every kind, in many orders: the count stays the sum of what they
/// hold, within its limit, and all those that do what they can end.
#[test]
fn whoever_does_what_it_can_is_served_in_any_order() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    for round in 0..60 {
        let mut clients = Vec::new();
        for _ in 0..30 {
            let client = match random(6) {
                0 => Client {
                    stops_after: random(2 * MIB),
                    ..FAST
                },
                1 => Client { deaf: true, ..FAST },
                2 => ONE_THREAD,
                3 => Client {
                    rate: 200 * KIB + random(MIB),
                    ..FAST
                },
                _ => FAST,
            };
            let mut sent = Vec::new();
            for _ in 0..=random(8) {
                let most = [KIB, 5 * KIB, 100 * KIB, MIB - 10][random(4)];
                sent.push(Sent::Publish(10 + random(most), random(3) as u8));
            }
            clients.push((client, sent));
        }
        let honest = |client: &Client| !client.deaf && client.stops_after == usize::MAX;
        let mut broker = Broker::new(TICK * (1 + random(50) as u32), clients);
        let done = |peers: &[Peer]| {
            let mut all = peers.iter().filter(|peer| honest(&peer.client));
            all.all(|peer| peer.closed || peer.is_done())
        };
        assert!(broker.run(600, done), "round {round}");
        let closed = broker.closed();
        let mut closed = closed.iter().map(|index| &broker.peers[*index].client);
        assert!(!closed.any(honest), "round {round}");
        broker.assert_within();
    }
}
