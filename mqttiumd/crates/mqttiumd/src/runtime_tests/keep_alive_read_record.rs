//! Keep Alive is judged after what the transport took from the socket is
//! recorded heard. With reactor threads the transport reads on its own
//! thread: between its read, which empties the socket, and the record of
//! the packet it framed, the socket holds nothing and the last packet
//! heard is the old one. A coordinator that judges Keep Alive in that
//! interval, as a broker continued after a stall does while its
//! transports read what arrived meanwhile, does not close the peer as
//! silent.
//!
//! The transport runs on a reactor of the test's own, so that stopping it
//! stops no other test's connection, and the deadline is judged on a
//! frozen clock past it, not after real seconds.
use super::*;
use crate::mono::Frozen;
use crate::net::reactor::Reactors;

/// A connection the test made whose transport runs on `pool`.
fn peer_on_pool(runtime: &mut Runtime<'_>, pool: &Reactors) -> (ConnectionGeneration, TcpStream) {
    let (generation, previous_client) = peer(runtime);
    drop(previous_client);
    let (client, socket) = test_connection();
    let io = net::spawn_with_ready_on(
        pool,
        socket,
        runtime.clock.clone(),
        runtime.wake.clone(),
        (runtime.ready_peers.clone(), generation.get()),
        runtime.system_clock,
    )
    .unwrap();
    let previous = std::mem::replace(&mut runtime.peers.get_mut(&generation).unwrap().io, io);
    previous.close();
    runtime.retiring.push(previous);
    (generation, client)
}

#[test]
fn a_packet_read_and_not_yet_recorded_heard_defers_the_keep_alive() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer_on_pool(runtime, &pool);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"read-record")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
        assert!(
            runtime.peers[&generation].io.last_heard().is_none(),
            "the transport heard a packet before the PINGREQ"
        );
        // The transport stops after the read that takes the PINGREQ from
        // the socket, before it records the packet heard.
        let (reached, at_record) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        runtime.peers[&generation].io.before_heard(move || {
            let _ = reached.send(());
            let _ = released.recv_timeout(PATIENCE);
        });
        client.write_all(&[0xC0, 0]).unwrap();
        at_record
            .recv_timeout(PATIENCE)
            .expect("the transport framed the PINGREQ");
        // One and a half Keep Alive and a nanosecond pass since the
        // CONNECT was taken.
        let closed = {
            let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
                + Duration::from_millis(keep_alive_ms(1))
                + Duration::from_nanos(1);
            let clock = Frozen::at(due.max(Instant::now()));
            let checked = runtime.peer_deadline_check(generation, clock.now(), false, false);
            let closed = !runtime.peers.contains_key(&generation)
                || runtime.closing_generations.contains_key(&generation);
            release.send(()).unwrap();
            checked.unwrap();
            closed
        };
        assert!(
            !closed,
            "Keep Alive closed a peer whose PINGREQ its transport had read"
        );
        // Recorded, the PINGREQ is answered.
        until(runtime, |r| r.peers[&generation].io.last_heard().is_some());
        let deadline = Instant::now() + PATIENCE;
        client.set_nonblocking(true).unwrap();
        while client.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.set_nonblocking(false).unwrap();
        assert_eq!(read_frame(&mut client), (0xD0, Vec::new()), "PINGRESP");
    });
}

/// A peek that fails with `Interrupted` says nothing of what the socket
/// holds. The transport holds a PINGREQ the peer sent in time unread in
/// its socket, `reading` clear and nothing recorded heard: the peek, which
/// alone sees the packet, fails `interruptions` times in a row, and Keep
/// Alive is judged past its deadline. The peer is not closed as silent,
/// and once its transport reads, the PINGREQ is answered.
fn an_interrupted_peek_defers(interruptions: usize) {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer_on_pool(runtime, &pool);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"interrupted-peek")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
        let io = &runtime.peers[&generation].io;
        io.hold_input_for_test(true);
        client.write_all(&[0xC0, 0]).unwrap();
        // The PINGREQ is in the socket, unread: a real peek sees it.
        let deadline = Instant::now() + PATIENCE;
        while !io.may_have_heard_since(io.heard_mark()) {
            assert!(
                Instant::now() < deadline,
                "the PINGREQ never reached the socket"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(io.last_heard().is_none(), "the transport read the PINGREQ");
        io.script_peeks(&vec![std::io::ErrorKind::Interrupted; interruptions]);
        let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(1))
            + Duration::from_nanos(1);
        let clock = Frozen::at(due.max(Instant::now()));
        runtime
            .peer_deadline_check(generation, clock.now(), false, false)
            .unwrap();
        let closed = !runtime.peers.contains_key(&generation)
            || runtime.closing_generations.contains_key(&generation);
        assert!(
            !closed,
            "Keep Alive closed a peer whose PINGREQ waited in its socket behind \
             {interruptions} interrupted peek(s)"
        );
        runtime.peers[&generation].io.hold_input_for_test(false);
        until(runtime, |r| r.peers[&generation].io.last_heard().is_some());
        let deadline = Instant::now() + PATIENCE;
        client.set_nonblocking(true).unwrap();
        while client.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.set_nonblocking(false).unwrap();
        assert_eq!(read_frame(&mut client), (0xD0, Vec::new()), "PINGRESP");
    });
}

/// One interrupted peek, the next one answering.
#[test]
fn an_interrupted_peek_is_retried_before_keep_alive_is_judged() {
    an_interrupted_peek_defers(1);
}

/// Every peek interrupted: the answer is that the peer may have been
/// heard, and the deferral's grace bounds the wait.
#[test]
fn a_peek_interrupted_every_time_defers_keep_alive() {
    an_interrupted_peek_defers(4);
}
