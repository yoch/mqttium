//! A TLS client may send its CONNECT with the last flight of its
//! handshake. The transport's handshake turn reads that flight and the
//! CONNECT's record with it: the socket is then empty, and the CONNECT,
//! decrypted, waits in the TLS state for the first input turn of the
//! active phase to frame it. The CONNECT deadline judged between the two
//! turns finds the CONNECT received: it was read, and is recorded heard
//! by the next turn.
use super::*;

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        || runtime.closing_generations.contains_key(&generation)
}

/// The client's handshake up to its last flight, which it has not sent:
/// its ClientHello sent, the server's flight read and processed.
fn up_to_the_last_flight(client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>) {
    while client.conn.wants_write() {
        client.conn.write_tls(&mut client.sock).unwrap();
    }
    while client.conn.is_handshaking() {
        client.conn.read_tls(&mut client.sock).unwrap();
        client.conn.process_new_packets().unwrap();
    }
}

/// The CONNECT is sealed behind the client's Finished and sent with it in
/// one write; the transport stops at the end of the turn that completes
/// the handshake, and the CONNECT deadline is judged there, past its
/// instant. The peer is not closed, and its CONNECT is answered.
#[test]
fn a_connect_sent_with_the_last_handshake_flight_is_received_in_time() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_client(runtime, directory);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        up_to_the_last_flight(&mut client);
        let (reached, at_end) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        runtime.peers[&generation].io.after_read_turn(move || {
            let _ = reached.send(());
            let _ = released.recv_timeout(PATIENCE);
        });
        client
            .conn
            .writer()
            .write_all(&connect_v311(b"tls-pipelined-connect", true))
            .unwrap();
        let mut flight = Vec::new();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut flight).unwrap();
        }
        client.sock.write_all(&flight).unwrap();
        at_end
            .recv_timeout(PATIENCE)
            .expect("the transport ended the handshake");
        let unheard = runtime.peers[&generation].io.last_heard().is_none();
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
        assert!(unheard, "the handshake turn framed the CONNECT");
        assert!(
            !closed,
            "the CONNECT deadline closed a peer whose CONNECT came with its handshake"
        );
        let deadline = Instant::now() + PATIENCE;
        client.sock.set_nonblocking(true).unwrap();
        while client.sock.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.sock.set_nonblocking(false).unwrap();
        assert_eq!(read_frame(&mut client), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// The handshake turn that sent the server's flight and found nothing more
/// to read leaves no read unrecorded: with the socket empty, the transport
/// counts as having heard nothing (the CONNECT deadline then closes a
/// client that never completes its handshake, whose own deadline also
/// ends it).
#[test]
fn a_handshake_turn_waiting_for_the_client_counts_as_no_read() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_client(runtime, directory);
        up_to_the_last_flight(&mut client);
        let deadline = Instant::now() + PATIENCE;
        let io = &runtime.peers[&generation].io;
        while io.may_have_heard_since(io.heard_mark()) {
            assert!(
                Instant::now() < deadline,
                "a handshake waiting for the client counts as reading"
            );
            thread::sleep(Duration::from_millis(1));
        }
    });
}

/// Commands that wait for the store may leave no room for a CONNECT. The
/// end of a handshake takes none: it is taken then, and the client that
/// sends nothing after it has the time of its CONNECT, no more.
#[test]
fn the_end_of_a_handshake_is_taken_without_room_for_a_connect() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_client(runtime, directory);
        let peer = runtime.peers.get_mut(&generation).unwrap();
        peer.created_ns = u64::MAX;
        runtime.listeners[0].arriving += 1;
        runtime.limits.ordinary_inputs = 0;
        up_to_the_last_flight(&mut client);
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        let begun = Instant::now();
        while runtime.peers[&generation].is_arriving() {
            assert!(begun.elapsed() < PATIENCE, "its end waits for room");
            pump(runtime);
        }
        let ended_at = runtime.peers[&generation].created_instant(runtime.started);
        for (late, closed) in [(0, false), (1, true)] {
            let now = ended_at + CONNECT_DEADLINE + Duration::from_nanos(late);
            runtime
                .peer_deadline_check(generation, now, false, false)
                .unwrap();
            assert_eq!(ended(runtime, generation), closed, "{late} ns late");
        }
    });
}
