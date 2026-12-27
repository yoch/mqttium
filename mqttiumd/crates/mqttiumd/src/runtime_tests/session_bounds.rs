//! `persistent_client_expiration` and `max_keepalive`, decided where a
//! CONNECT's settings are (`Runtime::connect_settings`) and, for the
//! interval of a DISCONNECT, where the DISCONNECT is latched: the session
//! expiry path and the Keep Alive check are the existing ones.
//!
//! The session clock is injected (`FakeClock`): a session's deadline is
//! read exactly, and it expires when the clock reaches it, not before.
use super::*;
use crate::session_time::testing::FakeClock;

const DOMAIN: [u8; 32] = [0x5f; 32];
pub(super) const START: u64 = 1_000_000_000_000;
pub(super) const SECOND: u64 = 1_000_000_000;

pub(super) fn reading(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: DOMAIN,
        tick,
        civil: 0,
    }
}

/// Applies `persistent_client_expiration` and `max_keepalive`.
fn bounded(runtime: &mut Runtime<'_>, expiration: Option<u32>, max_keepalive: u16) {
    let mut settings = runtime.limits.settings;
    settings.persistent_client_expiration = expiration;
    settings.max_keepalive = max_keepalive;
    runtime.limits = runtime.limits.with_settings(settings);
}

/// The properties of an MQTT 5 CONNACK body, each with its value (a
/// string's length for the Assigned Client Identifier).
fn properties(body: &[u8]) -> Vec<(u8, u64)> {
    let (mut at, end) = (3, 3 + usize::from(body[2]));
    let mut found = Vec::new();
    while at < end {
        let id = body[at];
        at += 1;
        let len = match id {
            0x21 | 0x22 | 0x13 => 2,
            0x27 | 0x11 => 4,
            0x12 => 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]])),
            _ => 1,
        };
        let value = match id {
            0x12 => (len - 2) as u64,
            _ => body[at..at + len]
                .iter()
                .fold(0, |value, byte| value << 8 | u64::from(*byte)),
        };
        found.push((id, value));
        at += len;
    }
    found
}

/// The value of property `id`, if the CONNACK carries it.
fn property(found: &[(u8, u64)], id: u8) -> Option<u64> {
    found
        .iter()
        .find(|(p, _)| *p == id)
        .map(|(_, value)| *value)
}

/// Sends `connect` on a new connection: the connection, its client end
/// and the CONNACK's body.
pub(super) fn connected(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream, Vec<u8>) {
    let (generation, mut client) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    let (first, body) = read_frame(&mut client);
    assert_eq!(first, 0x20, "CONNACK");
    (generation, client, body)
}

/// Closes the connection of `generation` as lost: its session's expiry
/// timer is armed.
fn lost(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) -> SessionId {
    let session = runtime.peers[&generation].session.unwrap();
    runtime.close(generation, "test_lost").unwrap();
    detached_after(runtime, session);
    session
}

fn detached_after(runtime: &mut Runtime<'_>, session: SessionId) {
    until(runtime, |r| {
        r.expiry_timers.contains_key(&session)
            && !r.owner.session_status().lifecycle_pending
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
    });
}

/// How long after now `session` expires, in nanoseconds of the session
/// clock.
fn remaining(runtime: &Runtime<'_>, session: SessionId) -> u64 {
    let deadline = runtime.expiry_timers[&session]
        .detached
        .deadline
        .expect("a finite deadline");
    deadline - runtime.session_now().unwrap()
}

fn queued(runtime: &Runtime<'_>, session: SessionId) -> bool {
    runtime
        .expiry_timers
        .get(&session)
        .is_none_or(|timer| timer.queued)
}

/// Serves the runtime until every one of `sessions` has ended.
#[track_caller]
fn ended(runtime: &mut Runtime<'_>, sessions: Vec<SessionId>) {
    let deadline = Instant::now() + PATIENCE;
    while sessions
        .iter()
        .any(|s| runtime.sessions.values().any(|cached| cached.id == *s))
    {
        assert!(
            Instant::now() < deadline,
            "the expired sessions did not end"
        );
        runtime.turn_at(crate::mono::now()).unwrap();
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// The expiry timers of the detached sessions the store recovered, armed
/// as the product's start-up arms them (`runtime/start.rs`); the test
/// runtime starts with none.
pub(super) fn arm_recovered(runtime: &mut Runtime<'_>) {
    for s in runtime.sessions.values() {
        if let Some(detached) = s
            .detached
            .as_deref()
            .copied()
            .filter(|d| d.deadline.is_some())
        {
            let guard = SessionGuard {
                session: s.id,
                opened_by: s.opened_by,
            };
            runtime.expiry_timers.insert(
                s.id,
                ExpiryTimer {
                    guard,
                    detached,
                    queued: false,
                },
            );
        }
    }
    runtime.session_deadlines = SessionDeadlines::restored(&runtime.expiry_timers);
}

fn v311(client: &[u8]) -> codec::Connect {
    codec::Connect {
        version: codec::Version::V311,
        // An MQTT 3.1.1 Clean Session 0, as the codec reads it.
        expiry: SessionExpiry::Never,
        keep_alive: 0,
        ..connect_packet(client)
    }
}

fn v5(client: &[u8], expiry: SessionExpiry) -> codec::Connect {
    codec::Connect {
        expiry,
        keep_alive: 0,
        ..connect_packet(client)
    }
}

/// `persistent_client_expiration 2s`: an MQTT 3.1.1 Clean Session 0
/// session and an MQTT 5 session that asked for longer (100 s, or never)
/// outlive their connection 2 s, and the MQTT 5 CONNACK says so (0x11 = 2,
/// MQTT 5 §3.2.2.3.2); one that asked for 1 s, or exactly 2 s, keeps its
/// own, and its CONNACK says nothing. Each expires when the session clock
/// reaches its deadline, not a nanosecond before, and the client finds no
/// session after it.
#[test]
fn a_session_outlives_its_connection_at_most_the_configured_expiration() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        bounded(runtime, Some(2), 0);
        let cases: [(&[u8], codec::Connect, Option<u64>, u64); 5] = [
            (b"v311", v311(b"v311"), None, 2),
            (
                b"v5-100",
                v5(b"v5-100", SessionExpiry::After(100)),
                Some(2),
                2,
            ),
            (
                b"v5-never",
                v5(b"v5-never", SessionExpiry::Never),
                Some(2),
                2,
            ),
            (b"v5-1", v5(b"v5-1", SessionExpiry::After(1)), None, 1),
            (b"v5-2", v5(b"v5-2", SessionExpiry::After(2)), None, 2),
        ];
        let mut sessions = Vec::new();
        for (client, connect, announced, seconds) in cases {
            let v311 = connect.version == codec::Version::V311;
            let (generation, _client, body) = connected(runtime, connect);
            if v311 {
                assert_eq!(body, [0, 0], "{client:?}: an MQTT 3.1.1 CONNACK");
            } else {
                assert_eq!(
                    property(&properties(&body), 0x11),
                    announced,
                    "{client:?}: Session Expiry Interval in the CONNACK"
                );
            }
            let session = lost(runtime, generation);
            assert_eq!(
                remaining(runtime, session),
                seconds * SECOND,
                "{client:?}: the session's deadline"
            );
            sessions.push((client, v311, session, seconds));
        }
        clock.set(reading(START + SECOND - 1));
        runtime.turn_at(crate::mono::now()).unwrap();
        assert!(sessions.iter().all(|(.., s, _)| !queued(runtime, *s)));
        clock.set(reading(START + SECOND));
        runtime.turn_at(crate::mono::now()).unwrap();
        for (client, _, session, seconds) in &sessions {
            assert_eq!(
                queued(runtime, *session),
                *seconds == 1,
                "{client:?} at 1 s"
            );
        }
        clock.set(reading(START + 2 * SECOND - 1));
        runtime.turn_at(crate::mono::now()).unwrap();
        for (client, _, session, seconds) in &sessions {
            assert_eq!(
                queued(runtime, *session),
                *seconds == 1,
                "{client:?} at 2 s - 1 ns"
            );
        }
        clock.set(reading(START + 2 * SECOND));
        runtime.turn_at(crate::mono::now()).unwrap();
        assert!(sessions.iter().all(|(.., s, _)| queued(runtime, *s)));
        ended(runtime, sessions.iter().map(|(.., s, _)| *s).collect());
        for (client, v311, _, _) in sessions {
            let connect = if v311 {
                self::v311(client)
            } else {
                v5(client, SessionExpiry::After(100))
            };
            let (generation, _client, body) = connected(runtime, connect);
            assert_eq!(body[0], 0, "{client:?}: Session Present after the expiry");
            runtime.close(generation, "test_lost").unwrap();
        }
    });
}

/// The interval a DISCONNECT gives is bounded as the CONNECT's is: a
/// session that connected with 1 s and leaves with "never" outlives its
/// connection `persistent_client_expiration` (5 s), as Mosquitto.
#[test]
fn a_disconnect_interval_is_bounded_too() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        bounded(runtime, Some(5), 0);
        let (generation, _client, body) =
            connected(runtime, v5(b"leaves", SessionExpiry::After(1)));
        assert_eq!(property(&properties(&body), 0x11), None);
        let session = runtime.peers[&generation].session.unwrap();
        runtime
            .packet(generation, 0xe0, vec![0, 5, 0x11, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        detached_after(runtime, session);
        assert_eq!(remaining(runtime, session), 5 * SECOND);
    });
}

/// Without `persistent_client_expiration` an MQTT 3.1.1 Clean Session 0
/// session never expires and an MQTT 5 CONNACK says nothing of the
/// interval.
#[test]
fn without_the_directive_sessions_keep_the_interval_asked() {
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (generation, _client, body) = connected(runtime, v311(b"forever"));
        assert_eq!(body, [0, 0]);
        let session = runtime.peers[&generation].session.unwrap();
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            r.owner.connection_of(session).is_none() && r.closing_facts() == 0
        });
        assert!(
            runtime
                .expiry_timers
                .get(&session)
                .is_none_or(|timer| timer.detached.deadline.is_none()),
            "a 3.1.1 persistent session has no deadline"
        );
        let (_, _client, body) = connected(runtime, v5(b"long", SessionExpiry::After(100)));
        assert_eq!(property(&properties(&body), 0x11), None);
    });
}

/// `max_keepalive 10`: an MQTT 5 client that asks for more, or for 0, is
/// told 10 (Server Keep Alive) and held to it; one that asks for 10 or
/// less keeps its own and is told nothing. An MQTT 3.1.1 client that asks
/// for more, or for 0, is refused with return code 2 and its connection
/// closed, and the refused CONNECT leaves no session; 10 or less is
/// accepted.
#[test]
fn max_keepalive_announces_or_refuses_as_mosquitto() {
    with_runtime(128, |runtime, _| {
        bounded(runtime, None, 10);
        for (asked, server) in [(60, Some(10)), (0, Some(10)), (10, None), (5, None)] {
            let client = format!("ka5-{asked}");
            let connect = codec::Connect {
                keep_alive: asked,
                ..connect_packet(client.as_bytes())
            };
            let (generation, _client, body) = connected(runtime, connect);
            assert_eq!(body[1], 0, "{client}: accepted");
            assert_eq!(
                property(&properties(&body), 0x13),
                server.map(u64::from),
                "{client}: Server Keep Alive"
            );
            assert_eq!(
                runtime.peers[&generation].keep_alive,
                server.unwrap_or(asked),
                "{client}: the Keep Alive the broker holds the client to"
            );
        }
        for asked in [60, 0] {
            let client = format!("ka311-{asked}");
            let (generation, mut socket) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: asked,
                ..v311(client.as_bytes())
            };
            runtime.connect(generation, connect).unwrap();
            assert_eq!(
                served_frame(runtime, &mut socket),
                (0x20, vec![0, 2]),
                "{client}: Identifier rejected"
            );
            until(runtime, |r| !r.peers.contains_key(&generation));
            assert!(
                !runtime.sessions.contains_key(client.as_bytes()),
                "{client}: the refused CONNECT opened no session"
            );
            let connect = codec::Connect {
                keep_alive: 10,
                ..v311(client.as_bytes())
            };
            let (_, _socket, body) = connected(runtime, connect);
            assert_eq!(
                body,
                [0, 0],
                "{client}: then accepted, with no session present"
            );
        }
    });
}

/// Without `max_keepalive` any Keep Alive is the client's, 0 included,
/// and a CONNACK says nothing of it.
#[test]
fn without_max_keepalive_the_client_keeps_its_keep_alive() {
    with_runtime(128, |runtime, _| {
        for asked in [0, 65_535] {
            let client = format!("free-{asked}");
            let connect = codec::Connect {
                keep_alive: asked,
                ..connect_packet(client.as_bytes())
            };
            let (generation, _client, body) = connected(runtime, connect);
            assert_eq!(property(&properties(&body), 0x13), None);
            assert_eq!(runtime.peers[&generation].keep_alive, asked);
        }
    });
}

/// A durable restart in the middle of the delay: the session keeps the
/// deadline its disconnection gave, and the time the broker was stopped
/// counts within one boot of the host (as Mosquitto counts it): stopped
/// 4 s of a 10 s delay, it expires 6 s after the start, not 10.
#[test]
fn a_restart_in_the_middle_of_the_delay_keeps_the_deadline() {
    let directory = Directory::new();
    let clock = Arc::new(FakeClock::new(reading(START)));
    let writer = || TestWriter::Single(clock.clone());
    let mut session = None;
    with_runtime_at(
        &directory.0,
        128,
        128,
        writer(),
        Hooks::default(),
        |runtime, _| {
            bounded(runtime, Some(10), 0);
            let (generation, _client, _) = connected(runtime, v311(b"restarted"));
            let lost = lost(runtime, generation);
            assert_eq!(remaining(runtime, lost), 10 * SECOND);
            session = Some(lost);
        },
    );
    let session = session.unwrap();
    // Stopped for 4 s.
    clock.set(reading(START + 4 * SECOND));
    with_runtime_at(
        &directory.0,
        128,
        128,
        writer(),
        Hooks::default(),
        |runtime, _| {
            bounded(runtime, Some(10), 0);
            arm_recovered(runtime);
            assert_eq!(remaining(runtime, session), 6 * SECOND);
            clock.set(reading(START + 10 * SECOND - 1));
            runtime.turn_at(crate::mono::now()).unwrap();
            assert!(!queued(runtime, session), "expired before its deadline");
            clock.set(reading(START + 10 * SECOND));
            runtime.turn_at(crate::mono::now()).unwrap();
            assert!(queued(runtime, session), "not expired at its deadline");
            ended(runtime, vec![session]);
        },
    );
}
