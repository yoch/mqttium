//! What the end of one session, or of one connection, visits in the
//! coordinator's tables: what it holds, not what the other sessions,
//! connections and deliveries hold. Counted in rows on the real runtime
//! (`note_end_visited`), never timed.
use super::*;
use crate::runtime::peer_deadlines::PeerDeadline;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [73; 32],
        tick,
        civil: 0,
    }
}

fn quiet_connect(client: &[u8], expiry: SessionExpiry) -> codec::Connect {
    codec::Connect {
        keep_alive: 0,
        expiry,
        receive_maximum: 1_000,
        ..connect_packet(client)
    }
}

pub(super) fn opened(
    runtime: &mut Runtime<'_>,
    client: &str,
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime
        .connect(generation, quiet_connect(client.as_bytes(), expiry))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut socket).0, 0x20, "CONNACK");
    (generation, socket)
}

/// `count` detached sessions of other clients in the coordinator's
/// caches, each with an expiry timer due far ahead. The owner does not
/// hold them: nothing below names them.
pub(super) fn hold_others(runtime: &mut Runtime<'_>, count: u64) {
    for n in 0..count {
        let session = SessionId::new(1_000_000 + n);
        let client =
            SharedBytes::copy_from(format!("other-{n}").as_bytes(), BOUNDS.max_client_id).unwrap();
        let revision = Revision::new(1);
        let detached = SessionDetachment {
            operation: runtime
                .session_changes
                .latest()
                .expect("a session was opened"),
            deadline: Some(u64::MAX / 2 + n),
        };
        runtime.sessions.insert(
            client.clone(),
            Session {
                id: session,
                revision,
                client,
                present: false,
                expiry: SessionExpiry::After(u32::MAX - 1),
                opened_by: None,
                detached: Some(Box::new(detached)),
            },
        );
        runtime.session_deadlines.hold(
            session,
            ExpiryTimer {
                guard: SessionGuard {
                    session,
                    opened_by: None,
                },
                detached,
                queued: false,
            },
        );
    }
    // Those that opened them read their bindings.
    runtime.sessions.refresh_bindings(&mut runtime.owner);
}

/// Nothing of the lifecycle in flight or waiting, every answer applied.
fn settled(r: &Runtime<'_>) -> bool {
    r.session_requests.is_empty()
        && r.lifecycle_inflight.is_empty()
        && !r.owner.session_status().lifecycle_pending
        && r.lifecycle.is_empty()
        && r.closing_facts() == 0
        && r.owner.outbox_is_empty()
        && r.frames.is_empty()
}

/// `UNACKED` deliveries of QoS 1 one client has not acknowledged: its
/// socket and its publisher's.
pub(super) fn hold_unacknowledged(runtime: &mut Runtime<'_>) -> [TcpStream; 2] {
    let (subscriber, mut subscribing) = opened(runtime, "subscriber", SessionExpiry::Never);
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut subscribing).0, 0x90, "SUBACK");
    let (publisher, mut publishing) = opened(runtime, "publisher", SessionExpiry::Never);
    for packet_id in 1..=UNACKED {
        runtime
            .packet(publisher, 0x32, publish_body(packet_id))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40, "PUBACK");
    }
    until(runtime, |r| {
        r.awaited_acks().len() == usize::from(UNACKED) && settled(r)
    });
    [subscribing, publishing]
}

/// The rows visited while `end` ends one session and until nothing of it
/// is left, among `others` detached sessions, `CONNECTED` idle connected
/// ones and `UNACKED` deliveries of QoS 1 another client has not
/// acknowledged.
fn rows_visited(
    others: u64,
    expiry: SessionExpiry,
    end: impl FnOnce(&mut Runtime<'_>, ConnectionGeneration, &FakeClock),
) -> u64 {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut visited = 0;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _idle: Vec<_> = (0..CONNECTED)
            .map(|n| opened(runtime, &format!("idle-{n}"), SessionExpiry::Never))
            .collect();
        let _unacknowledged = hold_unacknowledged(runtime);
        let (ending, _socket) = opened(runtime, "ending", expiry);
        until(runtime, settled);
        hold_others(runtime, others);
        let session = runtime.peers[&ending].session.expect("an open session");
        let before = END_VISITED.with(std::cell::Cell::get);
        end(runtime, ending, &clock);
        until(runtime, |r| !r.sessions.holds(session) && settled(r));
        visited = END_VISITED.with(std::cell::Cell::get) - before;
        assert_eq!(
            runtime.sessions.len(),
            CONNECTED + 2 + usize::try_from(others).unwrap(),
            "only the session ended has left"
        );
        assert_eq!(runtime.awaited_acks().len(), usize::from(UNACKED));
    });
    visited
}

const CONNECTED: usize = 6;
const UNACKED: u16 = 60;
const OTHERS: u64 = 3_000;
/// More than one session's end visits, less than what any one table of the
/// others holds: the ended session's own rows, met a few times.
const OWN_ROWS: u64 = 5;

/// A client of a clean session disconnects: its session ends with its
/// connection. The coordinator visits what that session holds, whatever
/// 3,000 other sessions, the other connections and their deliveries hold.
#[test]
fn the_end_of_a_clean_session_visits_only_what_it_holds() {
    let mut visited = Vec::new();
    for others in [0, OTHERS] {
        visited.push(rows_visited(
            others,
            SessionExpiry::OnDisconnect,
            |runtime, ending, _| {
                runtime.packet(ending, 0xe0, vec![]).unwrap();
            },
        ));
    }
    println!("rows visited by one clean end among 0 and {OTHERS} others: {visited:?}");
    assert!(
        visited.iter().all(|rows| *rows <= OWN_ROWS),
        "one end visited {visited:?} rows among 0 and {OTHERS} other sessions, {CONNECTED} \
         idle connections and {UNACKED} deliveries of another client"
    );
}

/// The same for a session that outlives its connection, then expires: its
/// detachment and its expiry.
#[test]
fn the_expiry_of_a_session_visits_only_what_it_holds() {
    let mut visited = Vec::new();
    for others in [0, OTHERS] {
        visited.push(rows_visited(
            others,
            SessionExpiry::After(1),
            |runtime, ending, clock| {
                let session = runtime.peers[&ending].session.unwrap();
                runtime.packet(ending, 0xe0, vec![]).unwrap();
                until(runtime, |r| {
                    !r.peers.contains_key(&ending)
                        && r.session_deadlines.timers().contains_key(&session)
                        && settled(r)
                });
                clock.set(sample(2_000_000_000));
                runtime.expire_sessions().unwrap();
            },
        ));
    }
    println!("rows visited by one expiry among 0 and {OTHERS} others: {visited:?}");
    assert!(
        visited.iter().all(|rows| *rows <= 2 * OWN_ROWS),
        "a detachment and an expiry visited {visited:?} rows among 0 and {OTHERS} other \
         sessions, {CONNECTED} idle connections and {UNACKED} deliveries of another client"
    );
}

/// One session that detaches and comes back again and again, among 3,000
/// detached ones due before it: no change of its timer visits the
/// deadlines of the others.
#[test]
fn a_deadline_forgotten_visits_no_other_deadline() {
    with_runtime(128, |runtime, _| {
        let _opened = opened(runtime, "first", SessionExpiry::Never);
        until(runtime, settled);
        hold_others(runtime, OTHERS);
        let session = SessionId::new(999_999);
        let detached = SessionDetachment {
            operation: runtime.session_changes.latest().unwrap(),
            deadline: Some(u64::MAX - 1),
        };
        let mut most = 0;
        for _ in 0..2 * OTHERS {
            let before = END_VISITED.with(std::cell::Cell::get);
            runtime.session_deadlines.hold(
                session,
                ExpiryTimer {
                    guard: SessionGuard {
                        session,
                        opened_by: None,
                    },
                    detached,
                    queued: false,
                },
            );
            runtime.forget_expiry(session);
            most = most.max(END_VISITED.with(std::cell::Cell::get) - before);
        }
        println!("deadlines visited by one of {} changes: {most}", 2 * OTHERS);
        assert!(
            most <= 1,
            "one change of a timer visited {most} deadlines among {OTHERS} others"
        );
    });
}

/// Connections that close one after the other: neither the close of one
/// nor the turn that follows visits the deadlines of the others, whatever
/// closed before it.
#[test]
fn a_connection_that_closes_visits_no_deadline_of_another() {
    const CLOSED: usize = 100;
    with_runtime(128, |runtime, _| {
        // The first to be accepted stays: its deadline is the earliest.
        let (live, _socket) = peer(runtime);
        let mut most = 0;
        for _ in 0..CLOSED {
            let (closing, _socket) = peer(runtime);
            let before = END_VISITED.with(std::cell::Cell::get);
            runtime.close(closing, "test_end").unwrap();
            until(runtime, |r| !r.peers.contains_key(&closing));
            runtime.turn_at(crate::mono::now()).unwrap();
            most = most.max(END_VISITED.with(std::cell::Cell::get) - before);
        }
        println!("deadlines visited by one of {CLOSED} closes: {most}");
        assert!(runtime.peers.contains_key(&live));
        assert!(
            most <= PeerDeadline::ALL.len() as u64,
            "one close visited {most} deadlines, {CLOSED} connections closing in turn"
        );
    });
}
