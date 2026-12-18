//! The peer's part of the CONNECT deadline: its CONNECT received within
//! the deadline of its acceptance. The deadline is judged after what the
//! transport took from the socket is recorded and taken, as Keep Alive is:
//! a CONNECT the transport has read, but not yet recorded or handed to the
//! coordinator, when a coordinator that stalled judges the deadline, was
//! received in time. With reactor threads the transport reads on its own
//! thread; between its read, which empties the socket, and the record of
//! the packet it framed, the socket holds nothing and the coordinator
//! holds no packet.
use super::*;

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some())
}

/// Turns of the run at `now()` until `client` has bytes to read, then its
/// next packet.
fn answer(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    now: impl Fn() -> Instant,
) -> (u8, Vec<u8>) {
    let deadline = Instant::now() + PATIENCE;
    client.set_nonblocking(true).unwrap();
    while client.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
        runtime.turn_at(now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    client.set_nonblocking(false).unwrap();
    read_frame(client)
}

/// Waits, in real time, until the transport of `generation` has framed a
/// packet and recorded it heard.
fn until_heard(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&generation].io.last_heard().is_none() {
        assert!(Instant::now() < deadline, "the transport framed nothing");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The transport stops after the read that takes the CONNECT from the
/// socket, before it records the packet heard; the CONNECT deadline is
/// judged then, past its instant. The peer is not closed, and its CONNECT,
/// once recorded and taken, is answered.
#[test]
fn a_connect_read_and_not_yet_recorded_defers_the_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let (reached, at_record) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        runtime.peers[&generation].io.before_heard(move || {
            let _ = reached.send(());
            let _ = released.recv_timeout(PATIENCE);
        });
        client
            .write_all(&connect_v311(b"connect-read-record", true))
            .unwrap();
        at_record
            .recv_timeout(PATIENCE)
            .expect("the transport framed the CONNECT");
        runtime
            .peer_deadline_check(
                generation,
                accepted + CONNECT_DEADLINE + Duration::from_nanos(1),
                false,
                false,
            )
            .unwrap();
        let closed = ended(runtime, generation);
        release.send(()).unwrap();
        assert!(
            !closed,
            "the CONNECT deadline closed a peer whose CONNECT its transport had read"
        );
        let (first, body) = answer(runtime, &mut client, crate::mono::now);
        assert_eq!((first, body), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// A CONNECT framed by the transport before the coordinator stalls past
/// the CONNECT deadline is taken after the stall, not closed: its CONNACK
/// comes once its session is open.
#[test]
fn a_connect_framed_before_a_coordinator_stall_is_answered_after_it() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        client
            .write_all(&connect_v311(b"connect-before-stall", true))
            .unwrap();
        until_heard(runtime, generation);
        clock.advance(CONNECT_DEADLINE + Duration::from_secs(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !ended(runtime, generation),
            "the CONNECT deadline closed a peer whose CONNECT arrived in time"
        );
        let (first, body) = answer(runtime, &mut client, || clock.now());
        assert_eq!((first, body), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// The deferral is bounded: a CONNECT recorded heard and never taken holds
/// the deadline for the partial-packet timeout from the first deferral,
/// and not one nanosecond longer.
#[test]
fn a_connect_never_taken_defers_the_connect_deadline_for_a_bounded_grace() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        client
            .write_all(&connect_v311(b"connect-never-taken", true))
            .unwrap();
        until_heard(runtime, generation);
        let first = accepted + CONNECT_DEADLINE + Duration::from_nanos(1);
        for (at, closes) in [
            (first, false),
            (first + net::PARTIAL_PACKET_TIMEOUT, false),
            (
                first + net::PARTIAL_PACKET_TIMEOUT + Duration::from_nanos(1),
                true,
            ),
        ] {
            runtime
                .peer_deadline_check(generation, at, false, false)
                .unwrap();
            assert_eq!(
                ended(runtime, generation),
                closes,
                "{:?} past the deadline",
                at - first
            );
        }
    });
}

/// A peer that sent part of its CONNECT, all of it read, has not had its
/// CONNECT received: it is closed one nanosecond past the deadline.
#[test]
fn a_partial_connect_is_closed_at_the_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        client
            .write_all(&connect_v311(b"connect-partial", true)[..6])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        let io = &runtime.peers[&generation].io;
        while io.may_have_heard_since(io.heard_mark()) {
            assert!(Instant::now() < deadline, "the transport did not read");
            thread::sleep(Duration::from_millis(1));
        }
        let due = accepted + CONNECT_DEADLINE;
        runtime
            .peer_deadline_check(generation, due, false, false)
            .unwrap();
        assert!(!ended(runtime, generation), "closed at the deadline");
        runtime
            .peer_deadline_check(generation, due + Duration::from_nanos(1), false, false)
            .unwrap();
        assert!(
            ended(runtime, generation),
            "a partial CONNECT kept its connection open"
        );
    });
}

/// A peek that fails with `Interrupted` says nothing of what the socket
/// holds. The CONNECT the peer sent in time waits unread in its socket
/// (the transport's reading held), nothing recorded heard and `reading`
/// clear; the peek, which alone sees it, fails once, and the CONNECT
/// deadline is judged past its instant. The peer is not closed, and its
/// CONNECT, once read, is answered.
#[test]
fn an_interrupted_peek_does_not_close_a_peer_whose_connect_waits_in_its_socket() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let io = &runtime.peers[&generation].io;
        io.hold_input_for_test(true);
        client
            .write_all(&connect_v311(b"connect-interrupted-peek", true))
            .unwrap();
        // The CONNECT is in the socket, unread: a real peek sees it.
        let deadline = Instant::now() + PATIENCE;
        while !io.may_have_heard_since(io.heard_mark()) {
            assert!(
                Instant::now() < deadline,
                "the CONNECT never reached the socket"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(io.last_heard().is_none(), "the transport read the CONNECT");
        io.script_peeks(&[std::io::ErrorKind::Interrupted]);
        runtime
            .peer_deadline_check(
                generation,
                accepted + CONNECT_DEADLINE + Duration::from_nanos(1),
                false,
                false,
            )
            .unwrap();
        let closed = ended(runtime, generation);
        assert!(
            !closed,
            "the CONNECT deadline closed a peer whose CONNECT waited in its socket \
             behind an interrupted peek"
        );
        runtime.peers[&generation].io.hold_input_for_test(false);
        let (first, body) = answer(runtime, &mut client, crate::mono::now);
        assert_eq!((first, body), (0x20, vec![0, 0]), "CONNACK");
    });
}
