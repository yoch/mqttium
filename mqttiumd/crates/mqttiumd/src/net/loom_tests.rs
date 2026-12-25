//! Loom harnesses of the read record (ADR 0072): a transport's input turn
//! takes bytes from the socket, records the packet heard and clears
//! `reading`, while the coordinator, about to judge Keep Alive or the
//! CONNECT deadline, reads the mark, peeks and asks
//! `Connection::may_have_heard_since`.
//!
//! The socket's receive queue is a Loom mutex holding the packets it has
//! not given yet: the kernel serializes a read and a peek of one socket on
//! the socket's lock. The record and the coordinator's answer after the
//! peek are the product's (`store_heard`, `reading_or_heard_since`); the
//! transport's set and clear of `reading` are written as
//! `ConnectionTask::input_turn` and the TLS turns (`net/tls.rs`) write
//! them, and the coordinator's first load as `Connection::heard_mark`.
//!
//! The peek, where a harness scripts it, fails with `Interrupted` a given
//! number of times before it looks at the queue, and the coordinator's
//! answer over it is the product's (`peeked_or_heard_since`).
//!
//! Bounds: two threads (a transport, the coordinator), a queue of one or
//! two packets, one or two turns, one judgment. The property: the
//! coordinator never answers "nothing heard since the mark" when a packet
//! was taken from the socket before its peek and recorded after its mark.

use super::*;
use crate::delivery_shard::loom_tests::model;
use crate::sync::{Arc, AtomicBool, AtomicU8, AtomicU32, AtomicU64, Mutex};

use Ordering::{Acquire, Relaxed, Release, SeqCst};

/// The orderings of the protocol, or one of its defects.
#[derive(Clone, Copy)]
struct Orderings {
    /// `reading = true` before the read; `None`: never set (the shipped
    /// Keep Alive race).
    set: Option<Ordering>,
    /// The record in `heard`; `None`: the product's `store_heard`.
    record: Option<Ordering>,
    /// `reading = false` after the record.
    clear: Ordering,
    /// The coordinator's mark (`heard_mark`).
    mark: Ordering,
    /// The coordinator's loads after the peek; `None`: the product's
    /// `reading_or_heard_since`.
    after_peek: Option<(Ordering, Ordering)>,
}

/// The product: the transport's turns and `Connection::heard_mark` as
/// written, the record and the answer by the product's functions.
const PRODUCT: Orderings = Orderings {
    set: Some(SeqCst),
    record: None,
    clear: Release,
    mark: Relaxed,
    after_peek: None,
};

/// The weakest orderings the interleaving argument needs: Release on the
/// set and the clear, Acquire on the load of `reading`, every access of
/// `heard` Relaxed.
const MINIMAL: Orderings = Orderings {
    set: Some(Release),
    record: Some(Relaxed),
    clear: Release,
    mark: Relaxed,
    after_peek: Some((Acquire, Relaxed)),
};

struct Conn {
    /// The packets the socket holds.
    socket: Mutex<u32>,
    reading: AtomicU8,
    heard: AtomicU64,
    /// Touched by both threads (`Conn::step`).
    steps: AtomicU32,
}

impl Conn {
    fn new(packets: u32, heard: u64) -> Arc<Self> {
        Arc::new(Self {
            socket: Mutex::new(packets),
            reading: AtomicU8::new(NOT_READING),
            heard: AtomicU64::new(heard),
            steps: AtomicU32::new(0),
        })
    }

    /// Before a judgment, and before each step of a turn: Loom then begins the
    /// judgment between any two of these steps. It would not otherwise: it
    /// keeps the last access of an atomic alone, and the load that the record
    /// begins with hides the mark that was read before it. `Relaxed`, it orders
    /// nothing else.
    fn step(&self) {
        self.steps.fetch_add(1, Relaxed);
    }

    /// A read: takes one packet if the socket holds one.
    fn take(&self) -> bool {
        self.step();
        let mut held = self.socket.lock().unwrap();
        let took = *held > 0;
        if took {
            *held -= 1;
        }
        took
    }

    fn set_reading(&self, o: Orderings) {
        if let Some(order) = o.set {
            self.reading.store(READING, order);
        }
    }

    fn clear_reading(&self, o: Orderings) {
        self.step();
        self.reading.store(NOT_READING, o.clear);
    }

    /// Records the packet heard, as `heard` value `value`.
    fn record(&self, o: Orderings, value: u64) {
        self.step();
        match o.record {
            None => store_heard(&self.heard, value - 1),
            Some(order) => self.heard.store(value, order),
        }
    }

    /// One plain input turn that reads one packet and records it as
    /// `value`.
    fn input_turn(&self, o: Orderings, value: u64) {
        self.set_reading(o);
        if self.take() {
            self.record(o, value);
        }
        self.clear_reading(o);
    }

    /// The coordinator: the mark, then `may_have_heard_since(mark)`.
    fn judge(&self, o: Orderings) -> (u64, bool) {
        self.step();
        let mark = self.heard.load(o.mark);
        if *self.socket.lock().unwrap() > 0 {
            return (mark, true);
        }
        let heard = match o.after_peek {
            None => reading_or_heard_since(&self.reading, &self.heard, mark),
            Some((flag, heard)) => {
                self.reading.load(flag) != NOT_READING || self.heard.load(heard) != mark
            }
        };
        (mark, heard)
    }
}

impl Conn {
    /// The coordinator with its peek scripted: the first `interrupted`
    /// peeks fail with `Interrupted`, the next ones look at the queue
    /// ("would block" when it is empty). `released`: the answer of the
    /// released code, which took a failed peek for an empty socket.
    fn judge_peeking(&self, interrupted: u32, released: bool) -> (u64, bool) {
        self.step();
        let mark = self.heard.load(PRODUCT.mark);
        let mut left = interrupted;
        let mut peek = || -> io::Result<usize> {
            if left > 0 {
                left -= 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if *self.socket.lock().unwrap() > 0 {
                Ok(1)
            } else {
                Err(io::ErrorKind::WouldBlock.into())
            }
        };
        let heard = if released {
            matches!(peek(), Ok(count) if count > 0)
                || reading_or_heard_since(&self.reading, &self.heard, mark)
        } else {
            peeked_or_heard_since(peek, || (), &self.reading, &self.heard, mark)
        };
        (mark, heard)
    }
}

/// The order at the end of a turn, or one of its defects.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ends {
    /// The packets go to the lane, the input says that it stops, then
    /// `reading` is cleared (`ConnCore::note_input`).
    InOrder,
    ClearsBeforeTheLane,
    ClearsBeforeItStops,
}

/// The transport runs `turns` input turns of one packet each into a lane of
/// `room` packets, racing one take-over. A turn that finds the lane full keeps
/// its packet and stops the input. A take-over that finds nothing left
/// (`Connection::may_hold_input`) has in the lane all that the client had sent.
fn takeover_look(turns: u32, room: u32, ends: Ends) {
    model(move || {
        let conn = Conn::new(turns, 1);
        let lane = Arc::new(Mutex::new(0));
        let stopped = Arc::new(AtomicBool::new(false));
        let transport = {
            let (conn, lane) = (Arc::clone(&conn), Arc::clone(&lane));
            let stopped = Arc::clone(&stopped);
            loom::thread::spawn(move || {
                let clear = || conn.clear_reading(PRODUCT);
                for turn in 0..turns {
                    conn.set_reading(PRODUCT);
                    assert!(conn.take());
                    conn.record(PRODUCT, 2 + u64::from(turn));
                    if ends == Ends::ClearsBeforeTheLane {
                        clear();
                    }
                    conn.step();
                    let full = {
                        let mut lane = lane.lock().unwrap();
                        let full = *lane == room;
                        *lane += u32::from(!full);
                        full
                    };
                    if ends == Ends::ClearsBeforeItStops {
                        clear();
                    }
                    if full {
                        conn.step();
                        stopped.store(true, Release);
                    }
                    clear();
                }
            })
        };
        let (_, left) = conn.judge(PRODUCT);
        if !left && !stopped.load(Acquire) {
            assert_eq!(*lane.lock().unwrap(), turns, "a packet is on its way");
        }
        transport.join().unwrap();
    });
}

#[test]
fn loom_a_takeover_that_finds_nothing_left_has_every_packet_in_the_lane() {
    takeover_look(1, 1, Ends::InOrder);
    takeover_look(2, 2, Ends::InOrder);
    takeover_look(1, 0, Ends::InOrder);
    takeover_look(2, 1, Ends::InOrder);
}

#[test]
#[should_panic(expected = "a packet is on its way")]
fn loom_a_turn_that_clears_reading_before_it_hands_over_fails() {
    takeover_look(1, 1, Ends::ClearsBeforeTheLane);
}

#[test]
#[should_panic(expected = "a packet is on its way")]
fn loom_a_turn_that_clears_reading_before_it_says_that_it_stops_fails() {
    takeover_look(1, 0, Ends::ClearsBeforeItStops);
}

/// The transport runs `turns` input turns over a socket holding as many
/// packets (heard values 2, 3), racing one judgment. Unless the mark
/// already holds the last record, the judgment defers.
fn read_record(o: Orderings, turns: u32) {
    model(move || {
        let conn = Conn::new(turns, 1);
        let transport = {
            let conn = Arc::clone(&conn);
            loom::thread::spawn(move || {
                for turn in 0..turns {
                    conn.input_turn(o, 2 + u64::from(turn));
                }
            })
        };
        let (mark, heard) = conn.judge(o);
        transport.join().unwrap();
        assert!(
            mark == 1 + u64::from(turns) || heard,
            "judged silent: a packet read before the peek, recorded after mark {mark}"
        );
    });
}

/// `Connection::judge_unread`, on another thread than the transport: the window was
/// shut by the packet that waits, so a look that finds it open comes after the turn
/// that took this packet. It sees the turn, or its record in the mark that is read
/// next. `left`: what the turn before had left in the hands of the transport.
/// `asks_the_mark_alone`: the turn is not asked for.
fn window_opened_by_a_turn(left: u8, asks_the_mark_alone: bool) {
    model(move || {
        let conn = Conn::new(1, 1);
        conn.reading.store(left, Relaxed);
        let transport = {
            let conn = Arc::clone(&conn);
            loom::thread::spawn(move || {
                conn.set_reading(PRODUCT);
                assert!(conn.take());
                conn.record(PRODUCT, 2);
                conn.step();
                conn.reading.store(left, PRODUCT.clear);
            })
        };
        conn.step();
        let opened = *conn.socket.lock().unwrap() == 0;
        let turn = !asks_the_mark_alone && turn_under_way(&conn.reading);
        let heard = conn.heard.load(PRODUCT.mark) != 1;
        transport.join().unwrap();
        assert!(!opened || turn || heard, "judged silent while it is read");
        assert!(!turn_under_way(&conn.reading), "judged again for ever");
    });
}

#[test]
fn loom_a_look_sees_the_turn_that_opened_the_window() {
    for left in [NOT_READING, HOLDING] {
        window_opened_by_a_turn(left, false);
    }
}

#[test]
#[should_panic(expected = "judged silent while it is read")]
fn loom_a_look_that_asks_the_mark_alone_misses_the_turn() {
    window_opened_by_a_turn(HOLDING, true);
}

#[test]
fn loom_read_record_window_always_defers() {
    read_record(PRODUCT, 1);
}

/// Two turns in a row: the second turn's set is ordered after the first
/// turn's clear, so a judgment that sees the first clear while the
/// second turn holds a packet does not exist (no ABA).
#[test]
fn loom_read_record_two_turns_always_defer() {
    read_record(PRODUCT, 2);
}

/// The ordering audit: the weakest orderings the argument needs suffice,
/// `heard` Relaxed throughout.
#[test]
fn loom_read_record_minimal_orderings_suffice() {
    read_record(MINIMAL, 1);
    read_record(MINIMAL, 2);
}

#[test]
#[should_panic(expected = "judged silent")]
fn loom_missing_reading_flag_closes_between_read_and_record() {
    read_record(
        Orderings {
            set: None,
            ..PRODUCT
        },
        1,
    );
}

/// `reading`'s clear and load both Relaxed: a load that sees the clear no
/// longer orders the record before the load of `heard`.
#[test]
#[should_panic(expected = "judged silent")]
fn loom_relaxed_reading_flag_fails_dekker() {
    read_record(
        Orderings {
            clear: Relaxed,
            after_peek: Some((Relaxed, Acquire)),
            ..PRODUCT
        },
        1,
    );
}

/// The clear alone Relaxed, the loads as in the product.
#[test]
#[should_panic(expected = "judged silent")]
fn loom_read_record_relaxed_clear_mutant_fails() {
    read_record(
        Orderings {
            clear: Relaxed,
            ..PRODUCT
        },
        1,
    );
}

/// The load of `reading` alone Relaxed, the clear as in the product.
#[test]
#[should_panic(expected = "judged silent")]
fn loom_read_record_relaxed_flag_load_mutant_fails() {
    read_record(
        Orderings {
            after_peek: Some((Relaxed, Acquire)),
            ..PRODUCT
        },
        1,
    );
}

/// A TLS connection's handshake turn reads the client's last flight and,
/// behind it, the records of its CONNECT, which only the first input turn
/// of the active phase frames and records: the handshake turn keeps
/// `reading` set when it ends with plaintext waiting (`carried`), and that
/// input turn sets it again, records the packet and clears it. Nothing
/// was heard before (mark 0); the coordinator never answers "nothing
/// heard since 0" once the socket is empty. `clear_when_carried`: the
/// handshake turn clears `reading` at its end whatever it carries.
fn tls_handshake_carry(clear_when_carried: bool) {
    model(move || {
        let conn = Conn::new(1, 0);
        let transport = {
            let conn = Arc::clone(&conn);
            loom::thread::spawn(move || {
                // `TlsTask::handshake_steps`, then `handshake_turn`.
                conn.set_reading(PRODUCT);
                assert!(conn.take());
                if clear_when_carried {
                    conn.reading.store(NOT_READING, Release);
                }
                // The first input turn of the active phase (`read_owed`).
                conn.set_reading(PRODUCT);
                conn.record(PRODUCT, 1);
                conn.reading.store(NOT_READING, PRODUCT.clear);
            })
        };
        let (mark, heard) = conn.judge(PRODUCT);
        transport.join().unwrap();
        assert!(
            mark == 1 || heard,
            "judged silent: the CONNECT read in the handshake, not yet recorded"
        );
    });
}

#[test]
fn loom_tls_handshake_carry_always_defers() {
    tls_handshake_carry(false);
}

#[test]
#[should_panic(expected = "judged silent")]
fn loom_tls_handshake_clearing_reading_when_carried_fails() {
    tls_handshake_carry(true);
}

/// One input turn races a judgment whose peek is interrupted
/// `interrupted` times in a row: an interrupted peek proves nothing of the
/// socket, and the judgment defers unless the mark holds the record.
fn interrupted_peeks(interrupted: u32, released: bool) {
    model(move || {
        let conn = Conn::new(1, 1);
        let transport = {
            let conn = Arc::clone(&conn);
            loom::thread::spawn(move || conn.input_turn(PRODUCT, 2))
        };
        let (mark, heard) = conn.judge_peeking(interrupted, released);
        transport.join().unwrap();
        assert!(
            mark == 2 || heard,
            "judged silent: a packet in the socket behind {interrupted} interrupted peek(s)"
        );
    });
}

/// Interrupted peeks retried until one answers, and interrupted up to
/// the bound, where the answer is that the peer may have been heard.
#[test]
fn loom_interrupted_peeks_always_defer() {
    for interrupted in [1, PEEK_ATTEMPTS - 1, PEEK_ATTEMPTS] {
        interrupted_peeks(interrupted, false);
    }
}

/// The released code: an interrupted peek taken for an empty socket judges
/// silent a peer whose packet waits in it, unread.
#[test]
#[should_panic(expected = "judged silent")]
fn loom_interrupted_peek_taken_for_an_empty_socket_fails() {
    interrupted_peeks(1, true);
}
