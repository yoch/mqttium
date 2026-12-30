//! The wait of a TLS connection before its handshake.

use super::super::reactor::Reactors;
use super::super::tls::tests::{Pki, client, ended, pki, shared_clock, socket_pair, within};
use super::super::{Connection, Plain, ReadyQueue, open_on, spawn_tls_on};
use super::*;
use crate::security::{Security, TlsFiles};
use crate::wake::Wake;
use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize};

const SECOND: Duration = Duration::from_secs(1);

fn security(pki: &Pki) -> Security {
    Security::load(&TlsFiles {
        cert: pki.0.join("server.crt"),
        key: pki.0.join("server.key"),
        client_ca: pki.0.join("ca.crt"),
        identities: pki.0.join("identities.json"),
    })
    .unwrap()
}

/// What the client of `pki` sends first.
fn hello(pki: &Pki) -> Vec<u8> {
    let (mut client, mut bytes) = (client(pki), Vec::new());
    while client.wants_write() {
        client.write_tls(&mut bytes).unwrap();
    }
    bytes
}

/// A listener with `places`, where a client and a handshake have `timeout`.
pub(in crate::net) fn listener(pki: &Pki, places: &Arc<Places>, timeout: Duration) -> Listener {
    let security = security(pki);
    Listener {
        config: security.tls,
        policy: Some(security.policy),
        min_version: rustls::ProtocolVersion::TLSv1_3,
        places: Arc::clone(places),
        websocket: None,
        handshake_timeout: timeout,
        late_after: timeout / 8,
        limits: super::super::TransportLimits::DEFAULT,
        clock: shared_clock(),
        #[cfg(feature = "test-hooks")]
        trace: (
            crate::writer::Hooks::default(),
            // One event file per transport: a file has one writer.
            crate::events::Events::open(&pki.0.join(format!("arrival-{}.jsonl", {
                static NEXT: AtomicUsize = AtomicUsize::new(0);
                NEXT.fetch_add(1, Ordering::Relaxed)
            })))
            .unwrap(),
        ),
    }
}

/// A connection of such a listener, and its client. They are numbered in the
/// order in which they come.
fn accepted(
    pool: &Reactors,
    pki: &Pki,
    places: &Arc<Places>,
    timeout: Duration,
) -> (Connection, TcpStream) {
    let (server, socket) = socket_pair();
    let listener = listener(pki, places, timeout);
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let ready = (ReadyQueue::new(), NEXT.fetch_add(1, Ordering::Relaxed) + 1);
    let connection = spawn_tls_on(pool, server, listener, Wake::new(), Some(ready)).unwrap();
    (connection, socket)
}

fn waits(places: &Places, taken: usize, waiting: usize) {
    within("the places never were as expected", || {
        places.taken_and_waiting() == (taken, waiting)
    });
}

/// A connection leaves its silence exactly when the TLS library has something
/// to do with its bytes: every beginning of a ClientHello, and every header.
/// One that waits here for what the library refuses would answer nothing;
/// one the library waits with would hold a place for it.
#[test]
fn a_client_is_heard_when_the_tls_library_answers_or_refuses() {
    let pki = pki();
    let config = security(&pki).tls;
    let answers = |bytes: &[u8]| {
        let mut state = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
        let mut left = bytes;
        while !left.is_empty() {
            state.read_tls(&mut left).unwrap();
        }
        state.process_new_packets().is_err() || state.wants_write()
    };
    let hello = hello(&pki);
    for length in 0..=hello.len() {
        let bytes = &hello[..length];
        assert_eq!(is_heard(bytes), answers(bytes), "{length} bytes");
    }
    assert!(is_heard(&hello) && !is_heard(&hello[..hello.len() - 1]));
    for kind in 0..=u8::MAX {
        for version in [0x0300, 0x0301, 0x0303, 0x03ff, 0x0200, 0x0400, 0x5420_u16] {
            for length in [0, 1, 512, 16_384, 16_385, 18_431, 18_432, u16::MAX] {
                let mut header = vec![kind];
                header.extend(version.to_be_bytes());
                header.extend(length.to_be_bytes());
                assert_eq!(is_heard(&header), answers(&header), "{header:02x?}");
                assert!(!is_heard(&header[..HEADER - 1]));
            }
        }
    }
    let largest = [&[22, 3, 1, 0x47, 0xff][..], &[0; TOO_LONG - 1]].concat();
    assert!(is_heard(&largest) && !is_heard(&largest[..RECORD - 1]));
    assert_eq!(largest.len(), RECORD);
}

struct Fake {
    stage: Stage,
    number: u64,
    told: AtomicUsize,
}

impl Fake {
    fn silent(number: u64) -> Arc<Self> {
        Arc::new(Self {
            stage: Stage::new(true),
            number,
            told: AtomicUsize::new(0),
        })
    }

    /// Its stage, and how many times it was told of it.
    fn seen(&self) -> (u32, usize) {
        (self.stage.get(), self.told.load(Ordering::Relaxed))
    }
}

impl Candidate for Fake {
    fn stage(&self) -> &Stage {
        &self.stage
    }

    fn number(&self) -> u64 {
        self.number
    }

    fn decided(&self) {
        self.told.fetch_add(1, Ordering::Relaxed);
    }
}

/// The places go in the order in which they are asked for, whoever leaves
/// meanwhile.
#[test]
fn places_go_in_the_order_in_which_they_were_asked_for() {
    let places: Arc<Places<Fake>> = Places::new(2);
    let all: [_; 7] = std::array::from_fn(|n| Fake::silent(n as u64));
    let [first, second, third, fourth, fifth, sixth, seventh] = &all;
    for candidate in &all {
        places.ask(candidate);
    }
    assert_eq!(places.taken_and_waiting(), (2, 5));
    // Placed at once, they need not be told.
    assert_eq!((first.seen(), second.seen()), ((PLACED, 0), (PLACED, 0)));
    assert_eq!(seventh.seen(), (WAITING, 0));
    places.leave(seventh);
    places.leave(third);
    places.give_back();
    assert_eq!((fourth.seen(), fifth.seen()), ((PLACED, 1), (WAITING, 0)));
    places.give_back();
    assert_eq!((fifth.seen(), sixth.seen()), ((PLACED, 1), (WAITING, 0)));
    // One that leaves with the place it has just been given gives it back.
    places.leave(fifth);
    assert_eq!(sixth.seen(), (PLACED, 1));
    assert_eq!(places.taken_and_waiting(), (2, 0));
    places.give_back();
    places.give_back();
    assert_eq!(places.taken_and_waiting(), (0, 0));
}

/// Only the room of a late connection is taken, that of the oldest first,
/// until it has a place: that it has sent its record since changes nothing.
/// It waits for its place as any other meanwhile.
#[test]
fn the_room_of_a_late_connection_is_taken_until_it_has_a_place() {
    let places: Arc<Places<Fake>> = Places::new(1);
    let all: [_; 7] = std::array::from_fn(|n| Fake::silent(n as u64));
    let [first, in_time, silent, late, placed, gone, last] = &all;
    places.ask(first);
    places.ask(in_time);
    assert_eq!((places.late(), places.take_room()), (0, None));
    // Out of order: each I/O thread finds its own.
    for candidate in [last, placed, gone, late] {
        places.is_late(candidate);
    }
    assert_eq!((places.late(), places.first_late()), (4, Some(3)));
    for candidate in [placed, late, gone] {
        places.ask(candidate);
    }
    assert_eq!((places.late(), places.taken_and_waiting()), (4, (1, 4)));
    places.leave(gone);
    assert_eq!((places.late(), places.taken_and_waiting()), (3, (1, 3)));
    assert_eq!(places.take_room(), Some(3));
    assert_eq!((late.seen(), places.late()), ((TAKEN, 1), 2));
    assert_eq!(places.taken_and_waiting(), (1, 2));
    // Its record may come after that: it has no place for it.
    places.ask(late);
    places.leave(late);
    places.give_back();
    places.give_back();
    assert_eq!((in_time.seen(), placed.seen()), ((PLACED, 1), (PLACED, 1)));
    assert_eq!((places.late(), places.first_late()), (1, Some(6)));
    assert_eq!((places.take_room(), places.take_room()), (Some(6), None));
    places.give_back();
    assert_eq!((places.late(), places.taken_and_waiting()), (0, (0, 0)));
    assert_eq!(silent.seen(), (SILENT, 0));
}

/// A client that sends nothing, or one byte, has the handshake's time from
/// the accept and is closed then, not before. The byte stays in the socket,
/// which is looked at once for it, not again and again; no place is taken.
#[test]
fn a_silent_connection_is_closed_at_its_time_and_looked_at_once() {
    let pki = pki();
    let places = Places::new(8);
    for first in [&b""[..], b"\x16"] {
        let pool = Reactors::new(1).unwrap();
        let before = pool.timed_wakes_for_test();
        let started = Instant::now();
        let (connection, mut socket) = accepted(&pool, &pki, &places, SECOND);
        socket.write_all(first).unwrap();
        std::thread::sleep(SECOND / 2);
        assert!(!connection.is_finished() && connection.core.stage.get() == LATE);
        assert_eq!(places.taken_and_waiting(), (0, 0));
        let (reason, took, timed) = ended(&pool, &connection, started, before);
        assert_eq!(reason, Some("tls_handshake_deadline"));
        assert!(took >= SECOND && took < 2 * SECOND, "closed after {took:?}");
        let sleeps = crate::gaps::sleeps(SECOND) + 2;
        assert!(timed <= sleeps, "{timed} timed wake-ups for two instants");
        let looks = connection.socket_reads();
        // At the accept, for the byte, before it is late, and before the end.
        // The poll may report twice a byte that comes while it reports the
        // registration.
        assert!(looks <= 5, "{looks} looks at {} bytes", first.len());
    }
}

/// A thread that comes back to a silent connection after its time looks at the
/// socket before it decides: the record may have come while it was away, and
/// nothing has told it yet. So it does before a client is late, and before it
/// is closed. The coordinator is told of the late ones, whose rooms it can take.
#[test]
fn a_record_that_came_in_time_is_heard_by_a_late_thread() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(8);
    let hello = hello(&pki);
    let scratch = &mut ReactorScratch::new();
    let time = 80 * SECOND;
    for late in [false, true] {
        for sent in [&hello[..hello.len() - 1], &hello] {
            let (server, mut socket) = socket_pair();
            // No thread serves this connection: the test takes its turns.
            let wake = Wake::new();
            let (core, _connection) = open_on(&pool, server, wake.clone(), None, true).unwrap();
            let mut arrival = Arrival::new(core, listener(&pki, &places, time), Plain);
            if late {
                arrival.accepted -= time / 8;
            }
            assert!(matches!(arrival.wait(scratch), Ok(Some(_))));
            assert_eq!(places.late(), usize::from(late));
            assert_eq!(wake.take_sets_for_test().len(), usize::from(late));
            socket.write_all(sent).unwrap();
            within("the bytes never came", || {
                let mut buffer = [0; RECORD];
                let look = arrival.core.first_bytes(&mut buffer);
                look.is_ok_and(|bytes| bytes.len() == sent.len())
            });
            arrival.accepted -= if late { time } else { time / 8 };
            let turn = arrival.wait(scratch);
            if sent.len() == hello.len() {
                assert!(matches!(turn, Ok(None)), "its record was not seen");
            } else if late {
                assert_eq!(turn.err(), Some("tls_handshake_deadline"));
            } else {
                assert!(matches!(turn, Ok(Some(_))) && places.late() == 1);
                assert_eq!(wake.take_sets_for_test().len(), 1);
            }
            places.leave(&arrival.core);
            assert_eq!((places.late(), places.taken_and_waiting()), (0, (0, 0)));
        }
    }
}

/// The wait for a place has no end of its own: behind a client that holds the
/// only place for its whole time, one waits longer than that time, then has
/// the whole of it for its handshake.
#[test]
fn a_connection_that_waits_for_a_place_is_not_closed_for_it() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(1);
    let hello = hello(&pki);
    let (first, mut stalled) = accepted(&pool, &pki, &places, SECOND);
    stalled.write_all(&hello).unwrap();
    waits(&places, 1, 0);
    let started = Instant::now();
    let (second, mut behind) = accepted(&pool, &pki, &places, SECOND);
    behind.write_all(&hello).unwrap();
    waits(&places, 1, 1);
    let (reason, ..) = ended(&pool, &first, started, 0);
    assert_eq!(reason, Some("tls_handshake_deadline"));
    let placed = Instant::now();
    waits(&places, 1, 0);
    assert!(!second.is_finished());
    let (reason, took, _) = ended(&pool, &second, placed, 0);
    assert_eq!(reason, Some("tls_handshake_deadline"));
    assert!(took >= SECOND * 3 / 4, "its handshake had {took:?}");
    waits(&places, 0, 0);
}

/// A connection that ends while it waits for a place leaves the line, whether
/// its client leaves or the broker closes it.
#[test]
fn a_connection_that_leaves_waits_no_more() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(1);
    let hello = hello(&pki);
    let mut waiting: Vec<_> = (0..4)
        .map(|n| {
            let (connection, mut socket) = accepted(&pool, &pki, &places, 5 * SECOND);
            socket.write_all(&hello).unwrap();
            waits(&places, 1, n);
            (connection, socket)
        })
        .collect();
    waiting[1].1.shutdown(Shutdown::Write).unwrap();
    waits(&places, 1, 2);
    waiting[2].0.close();
    waits(&places, 1, 1);
    let reason = |n: usize| waiting[n].0.terminal_reason();
    within("the connections never ended", || {
        waiting[1].0.is_finished() && waiting[2].0.is_finished()
    });
    assert_eq!(reason(1), Some("tls_handshake_eof"));
    // The first leaves its place to the last.
    drop(waiting.remove(0).1);
    waits(&places, 1, 0);
    assert!(!waiting[2].0.is_finished());
}

/// A client is late after an eighth of its time without a record. It keeps its
/// room, and has its place if it speaks later; the room of one that has no
/// place can be taken, which ends it at once.
#[test]
fn a_late_connection_is_served_unless_its_room_is_taken() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(1);
    let hello = hello(&pki);
    let started = Instant::now();
    let mut all: [_; 3] = std::array::from_fn(|_| accepted(&pool, &pki, &places, 16 * SECOND));
    assert_eq!((places.late(), places.take_room()), (0, None));
    within("they are not late", || places.late() == 3);
    let took = started.elapsed();
    assert!(took >= 2 * SECOND, "late after {took:?}");
    // The first has the place, the second waits for it, the third is silent.
    all[0].1.write_all(&hello).unwrap();
    waits(&places, 1, 0);
    all[1].1.write_all(&hello).unwrap();
    waits(&places, 1, 1);
    assert_eq!(places.late(), 2);
    for n in [1, 2] {
        let taken = Instant::now();
        assert!(places.take_room().is_some());
        let (reason, took, _) = ended(&pool, &all[n].0, taken, 0);
        assert_eq!(reason, Some("connection_limit"));
        assert!(took < 8 * SECOND, "closed after {took:?}");
    }
    assert_eq!(places.take_room(), None);
    assert!(!all[0].0.is_finished());
    assert_eq!(places.taken_and_waiting(), (1, 0));
}

/// A place comes back whatever ends the handshake: a record the TLS library
/// refuses, or the end of the thread that serves the connection. Those that
/// wait at that time leave nothing behind.
#[test]
fn a_place_comes_back_after_a_refusal_and_at_the_stop() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(1);
    for _ in 0..3 {
        let (refused, mut socket) = accepted(&pool, &pki, &places, 60 * SECOND);
        socket.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        within("the request was not refused", || refused.is_finished());
        waits(&places, 0, 0);
    }
    let hello = hello(&pki);
    let kept: Vec<_> = (0..3)
        .map(|n| {
            let (connection, mut socket) = accepted(&pool, &pki, &places, 60 * SECOND);
            socket.write_all(&hello).unwrap();
            waits(&places, 1, n);
            (connection, socket)
        })
        .collect();
    drop(pool);
    assert_eq!(places.taken_and_waiting(), (0, 0));
    drop(kept);
}
