//! The wait of a TLS connection before its handshake.

use super::super::reactor::Reactors;
use super::super::spawn_tls_on;
use super::super::tls::tests::{Pki, client, ended, pki, shared_clock, socket_pair, within};
use super::*;
use crate::security::{Security, TlsFiles};
use crate::wake::Wake;
use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::AtomicUsize;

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

/// A connection of a listener with `places`, where a client and a handshake
/// have `timeout`, and its client.
fn accepted(
    pool: &Reactors,
    pki: &Pki,
    places: &Arc<Places>,
    timeout: Duration,
) -> (Connection, TcpStream) {
    let (server, socket) = socket_pair();
    let security = security(pki);
    let listener = Listener {
        config: security.tls,
        policy: Some(security.policy),
        min_version: rustls::ProtocolVersion::TLSv1_3,
        places: Arc::clone(places),
        handshake_timeout: timeout,
        partial_timeout: super::super::PARTIAL_PACKET_TIMEOUT,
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
    };
    let connection = spawn_tls_on(pool, server, listener, Wake::new(), None).unwrap();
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
    told: AtomicUsize,
}

impl Fake {
    fn silent() -> Arc<Self> {
        Arc::new(Self {
            stage: Stage::new(true),
            told: AtomicUsize::new(0),
        })
    }

    /// Its stage, and how many times it was told of its place.
    fn seen(&self) -> (u32, usize) {
        (self.stage.get(), self.told.load(Ordering::Relaxed))
    }
}

impl Candidate for Fake {
    fn stage(&self) -> &Stage {
        &self.stage
    }

    fn placed(&self) {
        self.told.fetch_add(1, Ordering::Relaxed);
    }
}

/// The places go in the order in which they are asked for, whoever leaves
/// meanwhile, and only a connection that has not asked gives way.
#[test]
fn places_go_in_the_order_in_which_they_were_asked_for() {
    let places: Arc<Places<Fake>> = Places::new(2);
    let all: [_; 7] = std::array::from_fn(|_| Fake::silent());
    let [first, second, third, fourth, fifth, sixth, seventh] = &all;
    assert!(places.give_way(seventh));
    assert!(!places.give_way(seventh), "once");
    for candidate in &all {
        places.ask(candidate);
    }
    assert_eq!(places.taken_and_waiting(), (2, 4));
    // Placed at once, they need not be told.
    assert_eq!((first.seen(), second.seen()), ((PLACED, 0), (PLACED, 0)));
    assert_eq!(seventh.seen(), (GIVING_WAY, 0));
    places.leave(seventh);
    assert!(!places.give_way(third) && !places.give_way(first));
    // A second look changes nothing.
    places.ask(third);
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
        assert!(!connection.is_finished() && connection.core.stage.get() == SILENT);
        assert_eq!(places.taken_and_waiting(), (0, 0));
        let (reason, took, timed) = ended(&pool, &connection, started, before);
        assert_eq!(reason, Some("tls_handshake_deadline"));
        assert!(took >= SECOND && took < 2 * SECOND, "closed after {took:?}");
        assert!(timed <= 2, "{timed} timed wake-ups for one deadline");
        let looks = connection.socket_reads();
        assert!(looks <= 2, "{looks} looks at {} bytes", first.len());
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

/// Before a connection is closed for a newcomer, its socket is looked at once
/// more: a whole record that nobody has noticed yet keeps it.
#[test]
fn a_record_nobody_noticed_keeps_its_connection() {
    let pki = pki();
    let pool = Reactors::new(1).unwrap();
    let places = Places::new(8);
    let hello = hello(&pki);
    let (heard, mut socket) = accepted(&pool, &pki, &places, 5 * SECOND);
    heard.hold_input_for_test(true);
    socket.write_all(&hello[..hello.len() - 1]).unwrap();
    socket.write_all(&hello[hello.len() - 1..]).unwrap();
    within("the record never came", || {
        heard
            .core
            .first_bytes(&mut [0; RECORD])
            .is_ok_and(|bytes| bytes.len() == hello.len())
    });
    assert!(heard.core.stage.get() == SILENT, "the transport noticed it");
    assert!(!heard.gives_way(&places));
    heard.hold_input_for_test(false);
    waits(&places, 1, 0);
    assert!(!heard.gives_way(&places));

    let (silent, mut late) = accepted(&pool, &pki, &places, 5 * SECOND);
    late.write_all(&hello[..HEADER]).unwrap();
    assert!(silent.gives_way(&places));
    // Its record comes too late: it takes no place.
    late.write_all(&hello[HEADER..]).unwrap();
    std::thread::sleep(SECOND / 10);
    assert_eq!(places.taken_and_waiting(), (1, 0));
}
