//! Clients that do not read their output while they keep sending packets
//! the broker answers (PUBREL, refused PUBLISH, PINGREQ): each is owed at
//! most one frame in the owner's shared effect box, so the rest of the
//! broker keeps admitting, routing and ending sessions; a client that
//! reads is never slowed.

use super::*;

/// The next frame `client` is served within `bound`, the run served
/// meanwhile; `None` when none arrived.
fn served_within(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    bound: Duration,
) -> Option<(u8, Vec<u8>)> {
    let deadline = Instant::now() + bound;
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut first = [0u8; 1];
    let arrived = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the connection closed"),
            Ok(_) => break true,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("the connection failed: {error}"),
        }
        if Instant::now() >= deadline {
            break false;
        }
        pump(runtime);
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    arrived.then(|| read_frame(client))
}

/// The frames owed to `connection` that wait in the owner's effect box.
fn owed_frames(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> usize {
    runtime
        .owner
        .outbox()
        .pending()
        .filter(|pending| {
            matches!(
                pending.effect(),
                Effect::EmitFrame { connection: key, .. } if key.generation == connection
            )
        })
        .count()
}

/// `readers` MQTT 5 subscribers of `t` with no Keep Alive whose output is
/// filled and then no longer written to their socket (they do not read),
/// each then sending `burst(index)` on its socket; a healthy subscriber of
/// `u`, a publisher and a detached session exist beside them. Then another
/// client's CONNECT is answered, the publisher's QoS 1 publication to the
/// healthy subscriber is acknowledged and delivered, and the detached
/// session is revoked, each within the CONNECT deadline; no client that
/// does not read is closed. Returns the frames each of them is owed in the
/// effect box once its packets were read.
fn broker_serves_beside_unread_answers(
    readers: usize,
    burst: impl Fn(usize) -> Vec<u8>,
) -> Vec<usize> {
    let mut owed = Vec::new();
    with_runtime(4096, |runtime, _| {
        let mut slow = Vec::new();
        for index in 0..readers {
            let (connection, mut reader) = peer(runtime);
            let mut connect = connect_packet(format!("slow-{index}").as_bytes());
            connect.keep_alive = 0;
            runtime.connect(connection, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut reader).0, 0x20);
            runtime
                .packet(connection, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut reader).0, 0x90);
            slow.push((connection, reader));
        }
        let (healthy, mut receiver) = connected(runtime, b"healthy");
        runtime
            .packet(healthy, 0x82, vec![0, 1, 0, 0, 1, b'u', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"publisher");
        // A session whose client has gone: a revocation ends it later.
        let (gone, _gone_client) = connected(runtime, b"gone");
        let session = |r: &Runtime<'_>| {
            r.owner
                .session_owners()
                .find(|(guard, ..)| {
                    r.owner
                        .session_client(guard.session)
                        .is_some_and(|client| client.as_slice() == b"gone")
                })
                .map(|(guard, _, bound)| (guard, bound))
        };
        runtime.packet(gone, 0xe0, vec![0]).unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&gone)
                && session(r).is_some_and(|(_, bound)| !bound)
                && r.inflight.is_empty()
                && r.inputs.is_empty()
                && r.frames.is_empty()
        });
        let (detached, _) = session(runtime).expect("the detached session");
        // They stop reading: their output queue keeps what it holds.
        for (connection, _) in &slow {
            runtime.peers[connection].io.hold_output(true);
        }
        for index in 0..300u16 {
            let [high, low] = index.to_be_bytes();
            runtime
                .packet(source, 0x30, vec![0, 1, b't', 0, high, low])
                .unwrap();
            runtime.drain_inputs().unwrap();
        }
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        // They keep writing: each packet owes an answer their full output
        // refuses.
        for (index, (_, reader)) in slow.iter_mut().enumerate() {
            reader.write_all(&burst(index)).unwrap();
        }
        for _ in 0..200 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        owed = slow
            .iter()
            .map(|(connection, _)| owed_frames(runtime, *connection))
            .collect();
        let free = runtime.owner.outbox().free_slots();
        let slots = free + runtime.owner.outbox().len();
        let context = format!("free effect slots {free} of {slots}, frames owed {owed:?}");
        // Another client's CONNECT is answered.
        let (late, mut late_client) = peer(runtime);
        runtime.connect(late, connect_packet(b"late")).unwrap();
        let answered = served_within(runtime, &mut late_client, CONNECT_DEADLINE);
        assert_eq!(
            answered
                .as_ref()
                .map(|(first, body)| (*first, body.get(1).copied())),
            Some((0x20, Some(0))),
            "a CONNECT was not answered ({context})"
        );
        // Another client's QoS 1 publication to a healthy subscriber.
        runtime
            .packet(source, 0x32, vec![0, 1, b'u', 0, 1, 0, b'v'])
            .unwrap();
        let acknowledged = served_within(runtime, &mut publisher, CONNECT_DEADLINE);
        assert_eq!(
            acknowledged
                .as_ref()
                .map(|(first, body)| (*first, body.get(..2))),
            Some((0x40, Some(&[0, 1][..]))),
            "a publication was not acknowledged ({context})"
        );
        let delivered = served_within(runtime, &mut receiver, CONNECT_DEADLINE);
        assert_eq!(
            delivered.map(|(first, _)| first & 0xf0),
            Some(0x30),
            "a publication was not delivered ({context})"
        );
        // A session revocation completes.
        runtime
            .queue(Input::EndAbsentSession {
                guard: detached,
                reason: SessionEndReason::PolicyRevoked,
            })
            .unwrap();
        let deadline = Instant::now() + CONNECT_DEADLINE;
        while runtime.owner.session_owner(detached.session).is_some() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.owner.session_owner(detached.session).is_none(),
            "a revocation did not complete ({context})"
        );
        for (connection, _) in &slow {
            assert!(
                runtime
                    .peers
                    .get(connection)
                    .is_some_and(|p| p.closing().is_none()),
                "a client that does not read was closed: {:?}",
                runtime.peers.get(connection).map(|p| p.closing())
            );
        }
        for (connection, _) in &slow {
            runtime.peers[connection].io.hold_output(false);
        }
    });
    owed
}

/// `count` MQTT 5 PUBRELs of identifiers `1..=count`, none of them in
/// flight: each is answered by a PUBCOMP 0x92 at once.
fn unknown_pubrels(count: u16) -> Vec<u8> {
    (1..=count)
        .flat_map(|id| {
            let [high, low] = id.to_be_bytes();
            [0x62, 2, high, low]
        })
        .collect()
}

/// `count` MQTT 5 QoS 1 PUBLISHes on `$SYS/x`, where no client may
/// publish: each is answered by a PUBACK 0x87 at once.
fn refused_publishes(count: u16) -> Vec<u8> {
    (1..=count)
        .flat_map(|id| {
            let [high, low] = id.to_be_bytes();
            let mut packet = vec![0x32, 12, 0, 6];
            packet.extend_from_slice(b"$SYS/x");
            packet.extend_from_slice(&[high, low, 0, b'p']);
            packet
        })
        .collect()
}

/// One client that does not read sends as many PUBRELs of identifiers not
/// in flight as the effect box has slots: they take the acknowledgement
/// path, up to 256 a turn, and each owes a PUBCOMP. It is owed at most one
/// in the box, and the rest of the broker is served.
#[test]
fn a_client_that_does_not_read_cannot_pin_the_effect_box_with_unknown_pubrels() {
    let owed = broker_serves_beside_unread_answers(1, |_| unknown_pubrels(128));
    assert!(
        owed.iter().all(|&owed| owed <= 1),
        "more than one frame owed to a client that does not read: {owed:?}"
    );
}

/// Four clients that do not read each send a window of refused QoS 1 PUBLISHes
/// (the broker's Receive Maximum: one more closes the connection, 0x93):
/// each owes a PUBACK 0x87. Each is owed at most one frame in the box, and
/// the rest of the broker is served.
#[test]
fn clients_that_do_not_read_cannot_pin_the_effect_box_with_refused_publishes() {
    let owed = broker_serves_beside_unread_answers(4, |_| refused_publishes(LAST));
    assert!(
        owed.iter().all(|&owed| owed <= 1),
        "more than one frame owed to a client that does not read: {owed:?}"
    );
}

/// Five clients that do not read, each sending 64 PINGREQs at once: each
/// is owed at most one frame in the box.
#[test]
fn clients_that_do_not_read_are_owed_at_most_one_frame_for_their_pingreqs() {
    let owed = broker_serves_beside_unread_answers(5, |_| [0xc0, 0].repeat(64));
    assert!(
        owed.iter().all(|&owed| owed <= 1),
        "more than one frame owed to a client that does not read: {owed:?}"
    );
}

/// The known limit (product guide, "Bounds and transport"): the room of an
/// output is read when the packets are taken, not reserved. A client whose
/// output is empty sends 32 PINGREQs, all taken in one visit; before their
/// answers are dispatched, other frames to that same connection (QoS 0
/// deliveries; here written directly) take the whole room. The answers then
/// wait in the effect box: the packets of
/// that one visit, until the client reads. Reserving each answer's place
/// in the connection's own output when its packet is taken would close it.
#[test]
#[ignore = "known limit: an answer's place in its own output is not reserved when its packet is taken"]
fn answers_taken_with_room_another_frame_then_takes_pin_the_box() {
    with_runtime(4096, |runtime, _| {
        let (connection, mut client) = connected(runtime, b"racer");
        runtime.peers[&connection].io.hold_output(true);
        client.write_all(&[0xc0, 0].repeat(32)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&connection].io.has_pending_incoming() {
            assert!(Instant::now() < deadline, "nothing was read");
            thread::sleep(Duration::from_millis(1));
        }
        // The transport frames the rest of them meanwhile.
        thread::sleep(Duration::from_millis(50));
        // One visit takes them: the output has all its room.
        runtime.connections().unwrap();
        // Other frames to the same connection take that room.
        let io = &runtime.peers[&connection].io;
        while io
            .try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0x30, 3, 0, 1, b't']),
                payload: None,
                report: net::WriteReport::None,
                live: None,
            })
            .is_ok()
        {}
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let owed = owed_frames(runtime, connection);
        runtime.peers[&connection].io.hold_output(false);
        assert!(owed <= 1, "{owed} answers wait in the effect box");
    });
}
