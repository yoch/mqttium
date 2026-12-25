//! Keep Alive while the broker has stopped reading a connection, its lane
//! full. A client whose bytes wait there has spoken, and only the broker has
//! not listened: it is not judged, however long that lasts, and its clock
//! starts again when these bytes are taken. With no byte waiting it is
//! silent, and is closed at its deadline.
use super::admitted_open_deadline::closed_codes;
use super::read_deferral_wait::next_read_held;
use super::*;
use crate::mono::Frozen;

/// One PINGREQ more than the lane takes: the transport holds it, and stops.
const PAST_THE_LANE: usize = net::INPUT_SLOTS + 1;

fn connected(
    runtime: &mut Runtime<'_>,
    version: codec::Version,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        version,
        keep_alive: 1,
        ..connect_packet(b"stopped-reading")
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    (generation, client)
}

fn closing(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Option<&'static str> {
    runtime.peers[&generation].closing().map(|(code, _)| code)
}

/// The connection ended for the silence of its client.
fn closed_as_silent(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    generation: ConnectionGeneration,
) -> bool {
    until(runtime, |r| !r.peers.contains_key(&generation));
    closed_codes(directory, generation) == ["keep_alive"]
}

/// The transport reads no more, and bytes of the client wait.
fn unheard(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    let io = &runtime.peers[&generation].io;
    io.leaves_unread() && io.may_have_heard_since(io.heard_mark())
}

/// The first instant at which Keep Alive is judged.
fn deadline(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Instant {
    runtime.peers[&generation].last_heard_or_packet(runtime.started)
        + Duration::from_millis(keep_alive_ms(1))
        + Duration::from_nanos(1)
}

/// Waits, the coordinator taking nothing, until `done`.
fn wait_unserved(done: impl Fn() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "the transport did not stop");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The store ends nothing for longer than the grace of a late read, and the
/// PINGREQ of the client waits behind its own messages.
fn the_store_holds_the_messages_of_a_client(version: codec::Version) {
    const MESSAGES: u16 = 1_500;
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_layout(128, writer, Hooks::default(), |runtime, _| {
        let (generation, mut client) = connected(runtime, version);
        gate.close();
        let mut stream = Vec::new();
        for id in 1..=MESSAGES {
            let mut body = vec![0, 1, b't'];
            body.extend_from_slice(&id.to_be_bytes());
            if version == codec::Version::V5 {
                body.push(0);
            }
            body.resize(1_024, b'v');
            stream.extend_from_slice(&[0x32, 0x80, 0x08]);
            stream.extend_from_slice(&body);
        }
        stream.extend_from_slice(&[0xc0, 0]);
        let mut sending = client.try_clone().unwrap();
        let sender = thread::spawn(move || sending.write_all(&stream).unwrap());
        until(runtime, |r| {
            r.peers[&generation].lookahead_blocked() && unheard(r, generation)
        });
        {
            let clock = Frozen::at(deadline(runtime, generation).max(Instant::now()));
            let end = clock.now() + READ_DEFER_GRACE * 3;
            while clock.now() < end {
                runtime.connections_at(clock.now()).unwrap();
                assert_eq!(
                    closing(runtime, generation),
                    None,
                    "closed as silent while its messages wait for the store"
                );
                clock.advance(Duration::from_millis(100));
            }
        }
        gate.free();
        // The PINGREQ waits for no answer of the store.
        let mut pings = 0;
        let mut next = 1;
        while next <= MESSAGES || pings == 0 {
            let (kind, body) = served_frame(runtime, &mut client);
            if kind == 0xd0 {
                pings += 1;
                continue;
            }
            assert_eq!((kind, &body[..2]), (0x40, &next.to_be_bytes()[..]));
            next += 1;
        }
        assert_eq!(pings, 1);
        sender.join().unwrap();
    });
}

#[test]
fn keep_alive_does_not_judge_a_client_whose_messages_wait_for_the_store() {
    the_store_holds_the_messages_of_a_client(codec::Version::V5);
}

#[test]
fn keep_alive_does_not_judge_a_3_1_1_client_whose_messages_wait_for_the_store() {
    the_store_holds_the_messages_of_a_client(codec::Version::V311);
}

/// The rest of one read is in the hands of the transport: the socket is empty.
#[test]
fn keep_alive_does_not_judge_a_client_whose_bytes_the_transport_holds() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, codec::Version::V5);
        client
            .write_all(&[0xc0, 0].repeat(PAST_THE_LANE + 9))
            .unwrap();
        wait_unserved(|| unheard(runtime, generation));
        let judged = deadline(runtime, generation) + READ_DEFER_GRACE * 3;
        runtime
            .peer_deadline_check(generation, judged, false, false)
            .unwrap();
        assert_eq!(closing(runtime, generation), None);
        for _ in 0..PAST_THE_LANE + 9 {
            assert_eq!(served_frame(runtime, &mut client), (0xd0, Vec::new()));
        }
    });
}

/// The broker does not read, and nothing waits: all that the client sent was
/// heard, so it is silent and is closed at its deadline.
#[test]
fn a_silent_client_is_closed_although_its_lane_is_full() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, codec::Version::V5);
        client.write_all(&[0xc0, 0].repeat(PAST_THE_LANE)).unwrap();
        wait_unserved(|| runtime.peers[&generation].io.leaves_unread());
        assert!(!unheard(runtime, generation));
        let judged = deadline(runtime, generation);
        runtime
            .peer_deadline_check(generation, judged, false, false)
            .unwrap();
        assert!(closed_as_silent(runtime, directory, generation));
    });
}

/// Nothing comes, and the broker may be the reason: the system of the client is
/// asked whether it is there. Without an answer the connection ends once it has
/// had the time for one. With one it goes on, and is judged again one and a half
/// Keep Alive after it, a second later at least. It is asked no more then, nor once
/// the broker reads.
#[test]
fn a_client_that_may_be_blocked_is_closed_if_its_system_does_not_answer() {
    #[derive(PartialEq)]
    enum Then {
        Gone,
        Answers,
        Read,
    }
    for then in [Then::Gone, Then::Answers, Then::Read] {
        with_runtime(128, |runtime, directory| {
            let (generation, mut client) = connected(runtime, codec::Version::V5);
            client.write_all(&[0xc0, 0].repeat(PAST_THE_LANE)).unwrap();
            wait_unserved(|| runtime.peers[&generation].io.leaves_unread());
            client.write_all(&[0x30, 9, 0]).unwrap();
            wait_unserved(|| unheard(runtime, generation));
            let judged_at = |runtime: &Runtime<'_>| {
                let peer = &runtime.peers[&generation];
                let basis = peer.last_heard_or_packet(runtime.started);
                peer.keep_alive_at(basis, runtime.started).unwrap()
            };
            let check = |runtime: &mut Runtime<'_>, at| {
                runtime
                    .peer_deadline_check(generation, at, false, false)
                    .unwrap();
            };
            runtime.peers[&generation].io.script_blocked(1);
            let first = judged_at(runtime);
            check(runtime, first);
            assert!(runtime.peers[&generation].io.is_asking());
            let answered_by = judged_at(runtime);
            assert!(answered_by >= first + Duration::from_secs(5));
            check(runtime, answered_by - Duration::from_nanos(1));
            assert_eq!(closing(runtime, generation), None);
            match then {
                Then::Gone => runtime.peers[&generation].io.script_blocked(6),
                Then::Answers => runtime.peers[&generation].io.script_blocked(0),
                Then::Read => {
                    for _ in 0..PAST_THE_LANE {
                        assert_eq!(served_frame(runtime, &mut client), (0xd0, Vec::new()));
                    }
                    until(runtime, |r| !r.peers[&generation].io.leaves_unread());
                    // Whatever was heard, the questions end when they were to.
                    assert_eq!(judged_at(runtime), answered_by);
                }
            }
            check(runtime, answered_by);
            if then == Then::Gone {
                assert!(closed_as_silent(runtime, directory, generation));
                return;
            }
            // Read, it has said nothing for longer than its Keep Alive.
            let asking = |peer: &Peer| peer.io.is_asking();
            assert!(!runtime.peers.get(&generation).is_some_and(asking));
            if then == Then::Answers {
                assert_eq!(closing(runtime, generation), None);
                assert!(judged_at(runtime) >= answered_by + Duration::from_secs(1));
            }
        });
    }
}

/// It was asked, and as it is judged once more its transport takes the bytes that
/// wait: its time starts again with them.
#[test]
fn a_client_read_while_it_is_judged_again_has_its_time_from_there() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, codec::Version::V5);
        client.write_all(&[0xc0, 0].repeat(PAST_THE_LANE)).unwrap();
        wait_unserved(|| runtime.peers[&generation].io.leaves_unread());
        client.write_all(&[0x30, 9, 0]).unwrap();
        wait_unserved(|| unheard(runtime, generation));
        let started = runtime.started;
        let peer = runtime.peers.get_mut(&generation).unwrap();
        let basis = peer.last_heard_or_packet(started);
        peer.io.script_blocked(1);
        let first = peer.keep_alive_at(basis, started).unwrap();
        assert!(peer.keep_alive_waits(basis, peer.io.heard_mark(), first, started));
        let again = peer.keep_alive_at(basis, started).unwrap();
        peer.io.script_blocked(6);
        let mark = peer.io.heard_mark();
        peer.io.heard_at(again);
        assert!(peer.keep_alive_waits(basis, mark, again, started));
        let basis = peer.last_heard_or_packet(started);
        assert!(peer.keep_alive_at(basis, started).unwrap() > again);
    });
}

/// Its window opens as it is judged, because a turn has just taken the bytes that
/// waited, and has not said yet that it heard them.
#[test]
fn a_client_whose_bytes_are_being_read_is_not_silent() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, codec::Version::V5);
        client.write_all(&[0xc0, 0].repeat(PAST_THE_LANE)).unwrap();
        wait_unserved(|| runtime.peers[&generation].io.leaves_unread());
        client.write_all(&[0xc0, 0]).unwrap();
        wait_unserved(|| unheard(runtime, generation));
        let (taken, release) = next_read_held(runtime, generation);
        let held = std::cell::Cell::new(false);
        until(runtime, |_| {
            held.set(held.get() || taken.try_recv().is_ok());
            held.get()
        });
        let started = runtime.started;
        let peer = runtime.peers.get_mut(&generation).unwrap();
        assert!(peer.io.leaves_unread());
        let basis = peer.last_heard_or_packet(started);
        let (mark, due) = (peer.io.heard_mark(), peer.keep_alive_at(basis, started));
        peer.io.script_silent();
        assert!(peer.keep_alive_waits(basis, mark, due.unwrap(), started));
        drop(release);
        wait_unserved(|| runtime.peers[&generation].io.heard_mark() != mark);
    });
}

/// The client is gone in the middle of a packet, whose first bytes wait while
/// the broker does not read. It is closed one and a half Keep Alive after they
/// are taken, neither before nor later.
#[test]
fn a_client_gone_behind_a_stopped_reading_is_closed_once_its_bytes_are_read() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, codec::Version::V5);
        client.write_all(&[0xc0, 0].repeat(PAST_THE_LANE)).unwrap();
        wait_unserved(|| runtime.peers[&generation].io.leaves_unread());
        client.write_all(&[0x30, 9, 0]).unwrap();
        wait_unserved(|| unheard(runtime, generation));
        let stopped = deadline(runtime, generation);
        runtime
            .peer_deadline_check(generation, stopped, false, false)
            .unwrap();
        assert_eq!(closing(runtime, generation), None);
        let resumed = Instant::now();
        for _ in 0..PAST_THE_LANE {
            assert_eq!(served_frame(runtime, &mut client), (0xd0, Vec::new()));
        }
        until(runtime, |r| {
            (r.peers[&generation].io.last_heard()).is_some_and(|at| at >= resumed)
        });
        until(runtime, |r| !r.peers[&generation].io.leaves_unread());
        let judged = deadline(runtime, generation);
        runtime
            .peer_deadline_check(generation, judged - Duration::from_nanos(1), false, false)
            .unwrap();
        assert_eq!(closing(runtime, generation), None, "closed too early");
        runtime
            .peer_deadline_check(generation, judged, false, false)
            .unwrap();
        assert!(closed_as_silent(runtime, directory, generation));
    });
}
