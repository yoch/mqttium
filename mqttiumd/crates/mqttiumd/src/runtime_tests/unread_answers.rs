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
            .queue(Input::RevokeSession { guard: detached })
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

/// Four clients that do not read each send eight refused QoS 1 PUBLISHes
/// (the broker's Receive Maximum: one more closes the connection, 0x93):
/// each owes a PUBACK 0x87. Each is owed at most one frame in the box, and
/// the rest of the broker is served.
#[test]
fn clients_that_do_not_read_cannot_pin_the_effect_box_with_refused_publishes() {
    let owed = broker_serves_beside_unread_answers(4, |_| refused_publishes(8));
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

/// A client whose output is empty sends 32 PINGREQs, all taken in one
/// visit; before their answers are dispatched, other frames to that same
/// connection (QoS 0 deliveries, a delivery shard's writes; here written
/// directly) try to take the whole room. Each answer's place was reserved
/// when its packet was taken: the other frames stop beside them, and no
/// answer waits in the effect box.
#[test]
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
        let mut others = 0;
        while io
            .try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0x30, 3, 0, 1, b't']),
                payload: None,
                report: net::WriteReport::None,
            })
            .is_ok()
        {
            others += 1;
        }
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let owed = owed_frames(runtime, connection);
        let reserved = runtime.peers[&connection].io.reserved_answers();
        runtime.peers[&connection].io.hold_output(false);
        assert_eq!(owed, 0, "{owed} answers wait in the effect box");
        assert_eq!(
            others,
            net::OUTPUT_SLOTS - 32,
            "the other frames stop beside the answers"
        );
        assert_eq!(reserved, 0, "every reservation was used");
    });
}

/// A connection with a shard route, so that each reservation for its
/// answers and each give-back takes its output's lock, holding `packets`
/// in its full input lane.
fn routed_lane(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    packets: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (connection, mut client) = connected(runtime, client_id);
    let inbox = net::ShardInbox::new(crate::wake::Wake::new(), 1, 1);
    let key = ConnectionKey {
        session: SessionId::new(1),
        generation: connection,
    };
    assert!(
        runtime.peers[&connection]
            .io
            .install_shard_route(net::ShardIoRoute::new(LogicalOwnerId::new(1), key, inbox,))
    );
    runtime.peers[&connection].io.hold_output(true);
    client.write_all(packets).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&connection].io.incoming_len() < net::INPUT_SLOTS {
        assert!(Instant::now() < deadline, "the lane did not fill");
        thread::sleep(Duration::from_millis(1));
    }
    (connection, client)
}

/// One visit to `connection`: the places each of its reservations was
/// granted, and the output locks it took for them.
fn visit_grants(runtime: &mut Runtime<'_>) -> (Vec<usize>, usize) {
    runtime.answer_visit_locks = 0;
    runtime.answer_grants.lock().unwrap().clear();
    runtime.connections().unwrap();
    let grants = runtime.answer_grants.lock().unwrap().clone();
    (grants, runtime.answer_visit_locks)
}

/// A visit that the room of the ordinary lane cuts short reserves once,
/// the places of what it may still take: its takes stop before the last
/// place, and the PINGREQs beyond it wait in the lane, unreserved.
#[test]
fn a_visit_cut_short_by_room_reserves_once_for_what_it_may_take() {
    with_runtime(4096, |runtime, _| {
        let (connection, mut client) =
            routed_lane(runtime, b"cut-short", &[0xc0, 0].repeat(net::INPUT_SLOTS));
        // The visit finds room for 8 packets.
        let lane = runtime.limits.ordinary_inputs;
        runtime.limits.ordinary_inputs = lane - runtime.ordinary_room() + 9;
        let (grants, locks) = visit_grants(runtime);
        runtime.limits.ordinary_inputs = lane;
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let io = &runtime.peers[&connection].io;
        assert_eq!(io.incoming_len(), net::INPUT_SLOTS - 8, "8 PINGREQs taken");
        assert_eq!(grants, [8], "one reservation, for what the visit took");
        assert_eq!(locks, 1, "one lock: nothing is given back");
        assert_eq!(io.reserved_answers(), 0, "every place was used");
        runtime.peers[&connection].io.hold_output(false);
        for _ in 0..net::INPUT_SLOTS {
            assert_eq!(served_frame(runtime, &mut client).0, 0xd0);
        }
    });
}

/// A visit whose first take the budget of its connection cuts short
/// takes the rest of the lane in its next take: its one reservation
/// counts the packets the lane still holds.
#[test]
fn a_visit_past_its_first_take_reserves_once_for_its_lane() {
    with_runtime(4096, |runtime, _| {
        let others: Vec<_> = (0..16u8)
            .map(|index| connected(runtime, &[b'o', b'0' + index / 10, b'0' + index % 10]))
            .collect();
        let pubrels: Vec<u8> = (1..=net::INPUT_SLOTS as u16)
            .flat_map(|id| {
                let [high, low] = id.to_be_bytes();
                [0x62, 2, high, low]
            })
            .collect();
        let (connection, mut client) = routed_lane(runtime, b"two-takes", &pubrels);
        // Beside 16 other connections, a visit takes 30 packets but
        // acknowledgements at a take (`max_non_ack_per_peer`).
        for (other, _) in &others {
            runtime.pending_peers.insert(*other);
        }
        runtime.pending_peers.insert(connection);
        let (grants, locks) = visit_grants(runtime);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let io = &runtime.peers[&connection].io;
        assert_eq!(io.incoming_len(), 0, "the visit took every PUBREL");
        assert_eq!(grants, [net::INPUT_SLOTS], "one reservation, for the lane");
        assert_eq!(locks, 1, "one lock: nothing is given back");
        assert_eq!(io.reserved_answers(), 0, "every place was used");
        runtime.peers[&connection].io.hold_output(false);
        for _ in 0..net::INPUT_SLOTS {
            assert_eq!(served_frame(runtime, &mut client).0, 0x70);
        }
    });
}

/// A PINGREQ and 64 PUBRELs on a routed connection whose output is not
/// empty: a reservation is granted at most a lane's packets, and a take
/// that finds answered packets the lane received since its last grant
/// reserves again; each reservation, and the one giving back, takes one
/// lock. Every answer is sent, in order.
#[test]
fn a_visit_longer_than_its_lane_reserves_once_per_lane_it_finds() {
    with_runtime(4096, |runtime, _| {
        let mut packets = vec![0xc0, 0];
        for id in 1..=64u16 {
            let [high, low] = id.to_be_bytes();
            packets.extend([0x62, 2, high, low]);
        }
        let (connection, mut client) = connected(runtime, b"mixed-visit");
        let key = ConnectionKey {
            session: SessionId::new(1),
            generation: connection,
        };
        let inbox = net::ShardInbox::new(crate::wake::Wake::new(), 1, 1);
        let io = &runtime.peers[&connection].io;
        assert!(io.install_shard_route(net::ShardIoRoute::new(LogicalOwnerId::new(1), key, inbox)));
        io.hold_output(true);
        assert!(
            io.try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0x30, 3, 0, 1, b't']),
                payload: None,
                report: net::WriteReport::None,
            })
            .is_ok()
        );
        client.write_all(&packets).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&connection].io.incoming_len() < net::INPUT_SLOTS {
            assert!(Instant::now() < deadline, "the lane did not fill");
            thread::sleep(Duration::from_millis(1));
        }
        let mut visits = Vec::new();
        while runtime.peers[&connection].io.queued_first_bytes().len() < 66 {
            assert!(Instant::now() < deadline, "not every answer was queued");
            runtime.pending_peers.insert(connection);
            let (grants, locks) = visit_grants(runtime);
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            if !grants.is_empty() {
                visits.push((grants, locks));
            }
            thread::sleep(Duration::from_millis(1));
        }
        for (grants, locks) in &visits {
            assert!(
                grants.iter().all(|granted| *granted <= net::INPUT_SLOTS),
                "a grant beyond a lane: {visits:?}"
            );
            assert!(
                *locks <= grants.len() + 1,
                "more locks than reservations and a giving back: {visits:?}"
            );
        }
        let granted: usize = visits.iter().flat_map(|(grants, _)| grants).sum();
        assert!(granted >= 65, "{granted} places for 65 answers: {visits:?}");
        assert_eq!(runtime.peers[&connection].io.reserved_answers(), 0);
        runtime.peers[&connection].io.hold_output(false);
        assert_eq!(served_frame(runtime, &mut client).0, 0x30);
        assert_eq!(served_frame(runtime, &mut client).0, 0xd0);
        for id in 1..=64u16 {
            let (first, body) = served_frame(runtime, &mut client);
            // PUBCOMP 0x92: no PUBREC of that identifier is outstanding.
            let [high, low] = id.to_be_bytes();
            assert_eq!((first, body), (0x70, vec![high, low, 0x92]));
        }
    });
}

/// The frames to `connection` the effect box holds, by class, in the
/// order they were drafted.
fn held_frames(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> Vec<WireClass> {
    runtime
        .owner
        .outbox()
        .pending()
        .filter(|pending| pending.effect().wire_generation() == Some(connection))
        .filter_map(|pending| pending.effect().wire_class())
        .collect()
}

use mqttiumd_contract::effects::WireClass;

/// Frames that answer no packet, queued to `connection` until its output
/// refuses one: how many it took.
fn fill_output(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> usize {
    let io = &runtime.peers[&connection].io;
    let mut taken = 0;
    while io
        .try_send_outgoing(net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from(vec![0x30, 3, 0, 1, b't']),
            payload: None,
            report: net::WriteReport::None,
        })
        .is_ok()
    {
        taken += 1;
    }
    taken
}

/// Pumps the runtime for a while: what can progress does.
fn settle(runtime: &mut Runtime<'_>) {
    for _ in 0..100 {
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// A client that does not read takes places for answers it is then owed
/// no longer: its connection closes, its session is taken over, or its
/// PUBREC refuses the delivery (no PUBREL answers it). Each time the
/// places come back after the next dispatch, and the output takes as
/// many other frames as it has slots.
#[test]
fn reserved_answers_never_leak_on_error_or_close() {
    with_runtime(4096, |runtime, _| {
        // A close.
        let (closed, mut client) = connected(runtime, b"closed");
        runtime.peers[&closed].io.hold_output(true);
        runtime.hold_effects = true;
        client.write_all(&[0xc0, 0].repeat(8)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&closed].io.reserved_answers() < 8 {
            assert!(Instant::now() < deadline, "the PINGREQs were taken");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;
        runtime.close(closed, "protocol_error").unwrap();
        runtime.dispatch().unwrap();
        if let Some(peer) = runtime.peers.get(&closed) {
            assert_eq!(
                peer.io.reserved_answers(),
                0,
                "a close gives its places back"
            );
            peer.io.hold_output(false);
        }
        // A takeover.
        let (taken, mut client) = connected(runtime, b"taken");
        runtime.peers[&taken].io.hold_output(true);
        runtime.hold_effects = true;
        client.write_all(&[0xc0, 0].repeat(8)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&taken].io.reserved_answers() < 8 {
            assert!(Instant::now() < deadline, "the PINGREQs were taken");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;
        let (_successor, _successor_client) = connected(runtime, b"taken");
        settle(runtime);
        if let Some(peer) = runtime.peers.get(&taken) {
            assert_eq!(
                peer.io.reserved_answers(),
                0,
                "a takeover gives its places back"
            );
            peer.io.hold_output(false);
        }
        // A PUBREC that refuses its delivery: no PUBREL answers it.
        let (subscriber, mut receiver) = connected(runtime, b"refuser");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'q', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"source");
        runtime
            .packet(source, 0x34, vec![0, 1, b'q', 0, 7, 0, b'v'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x50);
        let (first, body) = served_frame(runtime, &mut receiver);
        assert_eq!(first & 0xf6, 0x34, "a QoS 2 delivery");
        let id = [body[3], body[4]];
        runtime.peers[&subscriber].io.hold_output(true);
        receiver.write_all(&[0x50, 3, id[0], id[1], 0x80]).unwrap();
        settle(runtime);
        assert_eq!(
            runtime.peers[&subscriber].io.reserved_answers(),
            0,
            "a refusing PUBREC gives its place back"
        );
        assert_eq!(fill_output(runtime, subscriber), net::OUTPUT_SLOTS);
        runtime.peers[&subscriber].io.hold_output(false);
    });
}

/// A client that does not read sends a QoS 1 PUBLISH whose admission is
/// written to the store: its PUBACK waits for the store's answer across
/// several dispatches, and keeps its place meanwhile. Other frames fill
/// the rest of the output; the PUBACK then takes its place and waits in
/// no effect box.
#[test]
fn persisted_qos1_publish_keeps_reservation_across_dispatches() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"keeper");
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            // A retained QoS 1 PUBLISH: its admission is written.
            client
                .write_all(&[0x33, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            gate.free();
            until(runtime, |r| r.inflight.is_empty());
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(owed, 0, "the PUBACK waits in the effect box");
            assert_eq!(reserved, 0);
            for _ in 0..net::OUTPUT_SLOTS - 1 {
                assert_eq!(read_frame(&mut client).0, 0x30);
            }
            assert_eq!(read_frame(&mut client), (0x40, vec![0, 1, 0x10]));
        },
    );
}

/// A QoS 2 subscriber that reads its output, with a Receive Maximum of
/// 256 and no Keep Alive (it reads 256 deliveries before it answers any),
/// answers 256 deliveries with their PUBRECs at once: every PUBREL is
/// served, none of its packets waits, and no place stays reserved. Each
/// visit reserves the places of its answers once: at most one output
/// lock, whatever the size of the burst.
#[test]
fn healthy_qos2_256_pubrecs_unthrottled() {
    with_runtime(4096, |runtime, _| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(
                subscriber,
                codec::Connect {
                    receive_maximum: 256,
                    keep_alive: 0,
                    ..connect_packet(b"healthy-qos2")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'w', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
        let (source, mut publisher) = peer(runtime);
        let mut connect = connect_packet(b"qos2-source");
        connect.keep_alive = 0;
        runtime.connect(source, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x20);
        let mut ids = Vec::new();
        for index in 1..=256u16 {
            let [high, low] = index.to_be_bytes();
            runtime
                .packet(source, 0x34, vec![0, 1, b'w', high, low, 0, b'v'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x50);
            runtime.packet(source, 0x62, vec![high, low]).unwrap();
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x70);
            let (first, body) = served_frame(runtime, &mut receiver);
            assert_eq!(first & 0xf6, 0x34, "a QoS 2 delivery");
            ids.push([body[3], body[4]]);
        }
        let pubrecs: Vec<u8> = ids.iter().flat_map(|id| [0x50, 2, id[0], id[1]]).collect();
        runtime.answer_visit_locks = 0;
        let locks = runtime.peers[&subscriber].io.answer_locks();
        receiver.write_all(&pubrecs).unwrap();
        for id in &ids {
            let (first, body) = served_frame(runtime, &mut receiver);
            assert_eq!((first, &body[..2]), (0x62, &id[..]), "its PUBREL");
        }
        settle(runtime);
        let peer = &runtime.peers[&subscriber];
        assert_eq!(peer.io.reserved_answers(), 0);
        assert!(
            runtime.answer_visit_locks <= 1,
            "a visit took {} output locks for its places ({} in all)",
            runtime.answer_visit_locks,
            peer.io.answer_locks() - locks,
        );
        assert!(
            peer.cold
                .as_deref()
                .is_none_or(|cold| cold.held_packet.is_none()),
            "a PUBREC waits"
        );
    });
}

/// A client that does not read subscribes to nine filters at once, more
/// than one request of the core holds (`MAX_FILTERS`): the SUBSCRIBE is
/// served as unit requests, and their one SUBACK holds exactly one place
/// while they are applied. Other frames fill the rest, and the SUBACK
/// then takes its place and waits in no effect box.
#[test]
fn multi_unit_subscribe_reserves_one_slot_until_suback() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"nine-filters");
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            let filters = b"abcdefghi";
            assert!(filters.len() > mqttiumd_contract::pubsub::MAX_FILTERS);
            let mut subscribe = vec![0x82, 3 + 4 * 9, 0, 1, 0];
            for &filter in filters {
                subscribe.extend_from_slice(&[0, 1, filter, 1]);
            }
            client.write_all(&subscribe).unwrap();
            until(runtime, |r| {
                r.inflight.len() == 1
                    && r.peers[&connection]
                        .cold
                        .as_deref()
                        .is_some_and(|cold| cold.requests.is_some())
            });
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            gate.free();
            until(runtime, |r| {
                r.inflight.is_empty()
                    && r.peers[&connection]
                        .cold
                        .as_deref()
                        .is_none_or(|cold| cold.requests.is_none())
            });
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(owed, 0, "the SUBACK waits in the effect box");
            assert_eq!(reserved, 0);
            for _ in 0..net::OUTPUT_SLOTS - 1 {
                assert_eq!(read_frame(&mut client).0, 0x30);
            }
            assert_eq!(
                read_frame(&mut client),
                (0x90, vec![0, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1])
            );
        },
    );
}

/// A client that does not read has exchange 7 awaiting its PUBREL. It
/// sends a retained QoS 1 PUBLISH, whose admission waits for the store,
/// then the PUBLISH of 7 again: the repeated PUBREC is held behind the
/// PUBACK (record 0050) and keeps its place across dispatches, as the
/// PUBACK does. Other frames fill the rest of the output; both answers
/// then take their places, in order, and wait in no effect box.
#[test]
fn held_answer_keeps_reservation_until_released() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"held-answer");
            client
                .write_all(&[0x34, 7, 0, 1, b'q', 0, 7, 0, b'v'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client), (0x50, vec![0, 7]));
            until(runtime, |r| r.inflight.is_empty());
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            client
                .write_all(&[0x33, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            client
                .write_all(&[0x3c, 7, 0, 1, b'q', 0, 7, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.owner.has_held_answers());
            for _ in 0..3 {
                pump(runtime);
            }
            assert!(
                runtime.owner.has_held_answers(),
                "the repeated PUBREC is held"
            );
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 2);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 2);
            gate.free();
            until(runtime, |r| {
                r.inflight.is_empty() && !r.owner.has_held_answers()
            });
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(owed, 0, "an answer waits in the effect box");
            assert_eq!(reserved, 0);
            for _ in 0..net::OUTPUT_SLOTS - 2 {
                assert_eq!(read_frame(&mut client).0, 0x30);
            }
            assert_eq!(read_frame(&mut client), (0x40, vec![0, 1, 0x10]));
            assert_eq!(read_frame(&mut client), (0x50, vec![0, 7]));
        },
    );
}

/// A client that does not read releases its QoS 2 PUBLISH: the PUBCOMP
/// waits for the durable termination of the exchange across dispatches
/// and keeps its place meanwhile. Other frames fill the rest of the
/// output; the PUBCOMP then takes its place and waits in no effect box.
#[test]
fn pubrel_awaiting_termination_keeps_reservation() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"releaser");
            client
                .write_all(&[0x34, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client), (0x50, vec![0, 1]));
            until(runtime, |r| r.inflight.is_empty());
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            client.write_all(&[0x62, 2, 0, 1]).unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            gate.free();
            until(runtime, |r| r.inflight.is_empty());
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(owed, 0, "the PUBCOMP waits in the effect box");
            assert_eq!(reserved, 0);
            for _ in 0..net::OUTPUT_SLOTS - 1 {
                assert_eq!(read_frame(&mut client).0, 0x30);
            }
            assert_eq!(read_frame(&mut client).0, 0x70);
        },
    );
}

/// A client whose output is full sends a PINGREQ, held for
/// want of a place. A later pass that moves nothing is no progress, and
/// the loop then waits rather than running another pass at once.
#[test]
fn a_held_answered_packet_is_not_progress() {
    with_runtime(4096, |runtime, _| {
        let (connection, mut client) = connected(runtime, b"full-output");
        runtime.peers[&connection].io.hold_output(true);
        assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS);
        client.write_all(&[0xc0, 0]).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&connection]
            .cold
            .as_deref()
            .is_none_or(|cold| cold.held_packet.is_none())
        {
            assert!(Instant::now() < deadline, "the PINGREQ was never held");
            runtime.turn_at(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        // A pass may still take a reply of the store; the held packet
        // alone moves nothing, so a pass soon moves nothing.
        let mut ends = Vec::new();
        for _ in 0..20 {
            let now = Instant::now();
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let moved = runtime.progress != before;
            ends.push((moved, runtime.after_pass(!moved, true, now)));
            if ends.len() >= 3 && !moved {
                break;
            }
        }
        let (moved, end) = *ends.last().unwrap();
        assert!(
            !moved && !matches!(end, PassEnd::Again(Runnable::Progress)),
            "a pass that moves nothing is no progress and waits: {ends:?}; {}",
            runtime.rest_report()
        );
        assert!(
            !runtime.pending_peers.iter().any(|g| *g == connection),
            "the connection leaves the pending set"
        );
        // The client reads: its output wakes the coordinator, and the
        // PINGREQ is answered.
        runtime.peers[&connection].io.hold_output(false);
        for _ in 0..net::OUTPUT_SLOTS {
            assert_eq!(read_frame(&mut client).0, 0x30);
        }
        assert_eq!(served_frame(runtime, &mut client), (0xd0, vec![]));
    });
}

/// Every place of a client's output is reserved when it sends a PINGREQ:
/// the packet is held and waits unoffered. The reservations are lowered
/// after the dispatch (none is owed): that wakes the connection, and the
/// PINGREQ is answered.
#[test]
fn a_lowered_reservation_wakes_a_held_answered_packet() {
    with_runtime(4096, |runtime, _| {
        let (connection, mut client) = connected(runtime, b"all-reserved");
        let io = &runtime.peers[&connection].io;
        assert_eq!(
            io.reserve_answers(net::OUTPUT_SLOTS, false),
            net::OUTPUT_SLOTS
        );
        runtime.reserved_conns.push(connection);
        runtime
            .peers
            .get_mut(&connection)
            .unwrap()
            .in_reserved_conns = true;
        client.write_all(&[0xc0, 0]).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0xd0, vec![]));
        assert_eq!(runtime.peers[&connection].io.reserved_answers(), 0);
    });
}

/// A client whose output is full sends a PINGREQ, held for want of a
/// place, then closes its connection: the end of its transport wakes the
/// connection, which closes.
#[test]
fn a_transport_end_closes_a_held_answered_packet() {
    with_runtime(4096, |runtime, _| {
        let (connection, mut client) = connected(runtime, b"gone");
        runtime.peers[&connection].io.hold_output(true);
        assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS);
        client.write_all(&[0xc0, 0]).unwrap();
        until(runtime, |r| {
            r.peers[&connection]
                .cold
                .as_deref()
                .is_some_and(|cold| cold.held_packet.is_some())
        });
        drop(client);
        runtime.peers[&connection].io.hold_output(false);
        until(runtime, |r| !r.peers.contains_key(&connection));
    });
}

/// A delivery to a client that reads waits in the effect box, refused
/// while the client's output is full, and the client then sends 256
/// PINGREQs. While the delivery waits, the client's input is not taken
/// (`blocked_output`): no place is reserved behind it. Once the output
/// drains, the delivery and every PINGRESP go out and no place stays
/// reserved.
#[test]
fn a_refused_delivery_reserves_nothing_behind_it() {
    with_runtime(4096, |runtime, _| {
        let (subscriber, mut receiver) = connected(runtime, b"reader");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'q', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"source");
        runtime.peers[&subscriber].io.hold_output(true);
        assert_eq!(fill_output(runtime, subscriber), net::OUTPUT_SLOTS);
        runtime
            .packet(source, 0x32, vec![0, 1, b'q', 0, 1, 0, b'v'])
            .unwrap();
        let delivery_waits = |runtime: &Runtime<'_>| {
            runtime.owner.outbox().pending().any(|pending| {
                matches!(
                    pending.effect(),
                    Effect::EmitPublish { connection, .. } if connection.generation == subscriber
                )
            })
        };
        let deadline = Instant::now() + PATIENCE;
        while !delivery_waits(runtime) {
            assert!(Instant::now() < deadline, "no delivery waits in the box");
            pump(runtime);
        }
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        receiver.write_all(&[0xc0, 0].repeat(256)).unwrap();
        thread::sleep(Duration::from_millis(100));
        runtime.peers[&subscriber].io.hold_output(false);
        thread::sleep(Duration::from_millis(300));
        for _ in 0..20 {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            runtime.peers[&subscriber].io.reserved_answers(),
            0,
            "no place is reserved behind the waiting delivery"
        );
        assert!(delivery_waits(runtime));
        receiver
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        let mut received = 0;
        let mut buffer = [0u8; 65536];
        for _ in 0..400 {
            pump(runtime);
            if let Ok(n) = receiver.read(&mut buffer) {
                received += n;
            }
        }
        let owed = owed_frames(runtime, subscriber);
        let waits = delivery_waits(runtime);
        let reserved = runtime.peers[&subscriber].io.reserved_answers();
        assert!(
            owed == 0 && !waits && reserved == 0,
            "PINGRESPs in the box {owed}, delivery waits {waits}, reserved \
             {reserved}, {received} bytes received; {}",
            runtime.rest_report().chars().take(600).collect::<String>()
        );
    });
}

/// A packet taken after its client ended its input holds no place: its
/// answer is admitted even so, in any free place, here the one a pending
/// PUBACK reserved. The end of the input closes the connection: the
/// PUBACK is no longer owed, nothing owed to it stays in the effect box,
/// and the connection is retired.
#[test]
fn an_answer_after_the_input_ended_pins_nothing() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"half-closed");
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            client
                .write_all(&[0x33, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            client.write_all(&[0xc0, 0]).unwrap();
            client.shutdown(std::net::Shutdown::Write).unwrap();
            let deadline = Instant::now() + PATIENCE;
            while !runtime.peers[&connection].io.input_ended() {
                assert!(Instant::now() < deadline, "the input never ended");
                pump(runtime);
            }
            for _ in 0..20 {
                pump(runtime);
            }
            let reserved_mid = runtime.peers[&connection].io.reserved_answers();
            let closing_mid = runtime
                .peers
                .get(&connection)
                .and_then(|peer| peer.cold.as_deref())
                .is_some_and(|cold| cold.closing.is_some());
            let queued_mid = runtime.peers[&connection].io.queued_first_bytes();
            gate.free();
            until(runtime, |r| r.inflight.is_empty());
            for _ in 0..3 {
                pump(runtime);
            }
            let owed_after = runtime
                .peers
                .contains_key(&connection)
                .then(|| owed_frames(runtime, connection));
            let started = Instant::now();
            while runtime.peers.contains_key(&connection) && started.elapsed() < PATIENCE {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            // The PINGRESP took the last place of the queue, the one the
            // PUBACK had reserved: the queue and the reservations still fit
            // it, and the connection, closing since its input ended, is
            // owed no PUBACK. It is retired once its output is given up.
            assert_eq!(
                (queued_mid.len(), queued_mid.last().copied()),
                (net::OUTPUT_SLOTS, Some(0xd0)),
                "the PINGRESP takes the last place"
            );
            assert_eq!((reserved_mid, closing_mid), (0, true));
            assert_eq!(owed_after, Some(0), "no answer waits for a place");
            assert!(started.elapsed() < PATIENCE, "the connection is retired");
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let alive = runtime.peers.contains_key(&connection);
            if let Some(peer) = runtime.peers.get(&connection) {
                peer.io.hold_output(false);
            }
            assert_eq!(
                owed, 0,
                "a PUBACK is pinned in the box (reserved after the PINGREQ \
                 {reserved_mid}, closing {closing_mid}, alive {alive})"
            );
        },
    );
}

/// A client that does not read, subscribed to `q`, sends a retained QoS 1
/// PUBLISH whose PUBACK the store owes: it holds one place, and other
/// frames fill the rest of its output. A delivery to it then reaches the
/// effect box before that PUBACK (`qos1`: a QoS 1 publication taken
/// before the client's, committed in the same group; otherwise a QoS 0
/// publication while the store is still closed) and is refused for want
/// of room. Once the store answers, the PUBACK still takes its place:
/// nothing owed to the client stays in the box.
fn answer_behind_a_refused_delivery(qos1: bool) {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"subscribed");
            runtime
                .packet(connection, 0x82, vec![0, 1, 0, 0, 1, b'q', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x90);
            let (source, _publisher) = connected(runtime, b"source");
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            if qos1 {
                runtime
                    .packet(source, 0x32, vec![0, 1, b'q', 0, 9, 0, b'd'])
                    .unwrap();
            }
            client
                .write_all(&[0x33, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.peers[&connection].io.reserved_answers() == 1);
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(runtime.peers[&connection].io.reserved_answers(), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            if !qos1 {
                runtime
                    .packet(source, 0x30, vec![0, 1, b'q', 0, b'd'])
                    .unwrap();
                for _ in 0..20 {
                    pump(runtime);
                }
            }
            runtime.hold_effects = true;
            gate.free();
            until(runtime, |r| r.inflight.is_empty());
            for _ in 0..5 {
                pump(runtime);
            }
            let held = held_frames(runtime, connection);
            runtime.hold_effects = false;
            settle(runtime);
            let box_effects: Vec<String> = runtime
                .owner
                .outbox()
                .pending()
                .map(|pending| format!("{:?}", pending.effect()).chars().take(30).collect())
                .collect();
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            let mut order = Vec::new();
            let mut bytes = Vec::new();
            client
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut buffer = [0u8; 65536];
            for _ in 0..100 {
                pump(runtime);
                if let Ok(n) = client.read(&mut buffer) {
                    bytes.extend_from_slice(&buffer[..n]);
                }
            }
            let mut at = 0;
            while at + 1 < bytes.len() {
                let (first, length) = (bytes[at], usize::from(bytes[at + 1]));
                if first != 0x30 || bytes.get(at + 2..at + 2 + length) != Some(&[0, 1, b't'][..]) {
                    order.push(first);
                }
                at += 2 + length;
            }
            assert_eq!(
                (owed, reserved),
                (0, 0),
                "the PUBACK waits in the box behind the refused delivery: {box_effects:?}"
            );
            // The PUBACK is drafted before the delivery, which its
            // output refused: the client reads the PUBACK, then the
            // delivery of QoS 1. A live QoS 0 delivery the output refused
            // is dropped, not kept as a retained replay is.
            assert_eq!(held, [WireClass::Answer], "the box holds the PUBACK");
            if qos1 {
                assert_eq!(order, [0x40, 0x32], "the PUBACK, then the delivery");
            } else {
                assert_eq!(order, [0x40], "the PUBACK, and no QoS 0 delivery");
            }
        },
    );
}

#[test]
fn answer_behind_a_refused_qos1_delivery_keeps_its_place() {
    answer_behind_a_refused_delivery(true);
}

#[test]
fn answer_behind_a_refused_qos0_delivery_keeps_its_place() {
    answer_behind_a_refused_delivery(false);
}

/// A client that does not read, with a Receive Maximum of 1, has one QoS 1
/// delivery in flight and a second waiting for its window. With the store
/// closed it sends a retained QoS 1 PUBLISH, whose PUBACK the store owes
/// (one place reserved), other frames fill the rest of its output, and
/// it acknowledges the first delivery: the second is released, drafted
/// before the store answers, and refused for want of room. The PUBACK
/// the store then answers still takes its reserved place.
fn answer_behind_a_released_delivery(ack_first: bool) {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = peer(runtime);
            runtime
                .connect(
                    connection,
                    codec::Connect {
                        receive_maximum: 1,
                        keep_alive: 0,
                        ..connect_packet(b"window-of-one")
                    },
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            runtime
                .packet(connection, 0x82, vec![0, 1, 0, 0, 1, b'q', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x90);
            let (source, mut publisher) = peer(runtime);
            let mut connect = connect_packet(b"window-source");
            connect.keep_alive = 0;
            runtime.connect(source, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut publisher).0, 0x20);
            for id in 1..=2u8 {
                runtime
                    .packet(source, 0x32, vec![0, 1, b'q', 0, id, 0, b'd'])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
            }
            let (first, body) = served_frame(runtime, &mut client);
            assert_eq!(first & 0xf6, 0x32, "the first delivery");
            let id = [body[3], body[4]];
            settle(runtime);
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            let publish = [0x33, 7, 0, 1, b't', 0, 1, 0, b'v'];
            if ack_first {
                // One place left free for the PUBLISH's answer.
                let io = &runtime.peers[&connection].io;
                assert_eq!(io.reserve_answers(1, false), 1);
                assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
                runtime.peers[&connection]
                    .io
                    .lower_reserved_answers(0, false);
                client.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
                until(runtime, |r| r.inflight.len() == 1);
                client.write_all(&publish).unwrap();
                until(runtime, |r| r.peers[&connection].io.reserved_answers() == 1);
            } else {
                client.write_all(&publish).unwrap();
                until(runtime, |r| r.peers[&connection].io.reserved_answers() == 1);
                for _ in 0..3 {
                    pump(runtime);
                }
                assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
                client.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
            }
            for _ in 0..50 {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            let kinds = |runtime: &Runtime<'_>| -> Vec<String> {
                runtime
                    .owner
                    .outbox()
                    .pending()
                    .map(|pending| format!("{:?}", pending.effect()).chars().take(24).collect())
                    .collect()
            };
            runtime.hold_effects = true;
            gate.free();
            until(runtime, |r| r.inflight.is_empty());
            for _ in 0..5 {
                pump(runtime);
            }
            runtime.hold_effects = false;
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(
                (owed, reserved),
                (0, 0),
                "the PUBACK waits in the box behind the refused delivery: {:?}",
                kinds(runtime)
            );
        },
    );
}

#[test]
fn answer_behind_a_released_refused_delivery_keeps_its_place() {
    answer_behind_a_released_delivery(false);
}

#[test]
fn answer_drafted_after_a_released_refused_delivery_keeps_its_place() {
    answer_behind_a_released_delivery(true);
}

/// As `answer_behind_a_released_delivery`, but the store commits the
/// acknowledgement of the first delivery in a group of its own, and the
/// read of the second delivery (`LoadWork`) waits at the store when the
/// client's retained QoS 1 PUBLISH is taken: the read's answer can then
/// draft the delivery ahead of the PUBACK the commit of the PUBLISH
/// answers (`claim_pending`: the read answered, the delivery's claim
/// waits at the store). The PUBACK still takes its reserved place; drafted
/// behind the refused delivery, it passes it, and the client reads it
/// first.
fn answer_after_a_delivery(claim_pending: bool) {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = peer(runtime);
            runtime
                .connect(
                    connection,
                    codec::Connect {
                        receive_maximum: 1,
                        keep_alive: 0,
                        ..connect_packet(b"split-groups")
                    },
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            runtime
                .packet(connection, 0x82, vec![0, 1, 0, 0, 1, b'q', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x90);
            let (source, mut publisher) = peer(runtime);
            let mut connect = connect_packet(b"split-source");
            connect.keep_alive = 0;
            runtime.connect(source, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut publisher).0, 0x20);
            for id in 1..=2u8 {
                runtime
                    .packet(source, 0x32, vec![0, 1, b'q', 0, id, 0, b'd'])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
            }
            let (first, body) = served_frame(runtime, &mut client);
            assert_eq!(first & 0xf6, 0x32, "the first delivery");
            let id = [body[3], body[4]];
            settle(runtime);
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            let io = &runtime.peers[&connection].io;
            assert_eq!(io.reserve_answers(1, false), 1);
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 1);
            runtime.peers[&connection]
                .io
                .lower_reserved_answers(0, false);
            client.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            gate.grant();
            let deadline = Instant::now() + PATIENCE;
            while !runtime.inflight.is_empty() || runtime.work_reads.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "the read of the second delivery waits at the store: inflight {}, reads {}",
                    runtime.inflight.len(),
                    runtime.work_reads.len()
                );
                pump(runtime);
            }
            if claim_pending {
                // The read answered, the claim of the delivery waits at
                // the store: the delivery is drafted when it commits.
                gate.grant();
                let deadline = Instant::now() + PATIENCE;
                while runtime.inflight.is_empty() || !runtime.work_reads.is_empty() {
                    assert!(Instant::now() < deadline, "the claim waits at the store");
                    pump(runtime);
                }
            }
            client
                .write_all(&[0x33, 7, 0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            until(runtime, |r| r.peers[&connection].io.reserved_answers() == 1);
            for _ in 0..3 {
                pump(runtime);
            }
            let kinds = |runtime: &Runtime<'_>| -> Vec<String> {
                runtime
                    .owner
                    .outbox()
                    .pending()
                    .map(|pending| format!("{:?}", pending.effect()).chars().take(24).collect())
                    .collect()
            };
            runtime.hold_effects = true;
            gate.free();
            let deadline = Instant::now() + PATIENCE;
            while !runtime.inflight.is_empty() || !runtime.work_reads.is_empty() {
                assert!(Instant::now() < deadline, "the store answers");
                pump(runtime);
            }
            for _ in 0..5 {
                pump(runtime);
            }
            let held = held_frames(runtime, connection);
            runtime.hold_effects = false;
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!(
                (owed, reserved),
                (0, 0),
                "the PUBACK waits in the box behind the refused delivery: {:?}",
                kinds(runtime)
            );
            if claim_pending {
                // Drafted behind the refused delivery, the PUBACK passes it.
                assert_eq!(
                    held,
                    [WireClass::Delivery, WireClass::Answer],
                    "the box in draft order"
                );
            } else {
                assert_eq!(held, [WireClass::Answer], "the delivery is drafted after");
            }
            {
                for _ in 0..net::OUTPUT_SLOTS - 1 {
                    assert_eq!(read_frame(&mut client).0, 0x30);
                }
                assert_eq!(read_frame(&mut client), (0x40, vec![0, 1, 0x10]));
                let (first, _) = served_frame(runtime, &mut client);
                assert_eq!(first & 0xf6, 0x32, "the delivery follows its answer");
            }
        },
    );
}

#[test]
fn answer_after_a_delivery_read_keeps_its_place() {
    answer_after_a_delivery(false);
}

#[test]
fn answer_after_a_delivery_claim_keeps_its_place() {
    answer_after_a_delivery(true);
}

/// A QoS 2 subscriber and its source, the subscriber's QoS 2 delivery
/// served: its client, its generation and the delivery's packet
/// identifier.
fn qos2_delivered(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
) -> (ConnectionGeneration, TcpStream, [u8; 2]) {
    let (subscriber, mut receiver) = connected(runtime, client_id);
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'w', 2])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
    let (source, mut publisher) = connected(runtime, b"qos2-origin");
    runtime
        .packet(source, 0x34, vec![0, 1, b'w', 0, 1, 0, b'v'])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut publisher).0, 0x50);
    runtime.packet(source, 0x62, vec![0, 1]).unwrap();
    assert_eq!(served_frame(runtime, &mut publisher).0, 0x70);
    let (first, body) = served_frame(runtime, &mut receiver);
    assert_eq!(first & 0xf6, 0x34, "a QoS 2 delivery");
    (subscriber, receiver, [body[3], body[4]])
}

/// A PUBREL the broker resends with its session after a reconnection
/// answers no packet of the new connection: no place was reserved for it,
/// and it takes a place beside the reservations without using one. The
/// PUBREL that answers the client's PUBREC on its first connection used
/// the place that PUBREC reserved.
#[test]
fn a_pubrel_resent_after_a_reconnection_uses_no_reserved_place() {
    with_runtime(4096, |runtime, _| {
        let (first, mut receiver, id) = qos2_delivered(runtime, b"resumed");
        receiver.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
        let (pubrel, body) = served_frame(runtime, &mut receiver);
        assert_eq!(
            (pubrel, &body[..2]),
            (0x62, &id[..]),
            "the PUBREL answers the PUBREC"
        );
        settle(runtime);
        assert_eq!(runtime.peers[&first].io.reserved_answers(), 0);
        drop(receiver);
        until(runtime, |r| !r.peers.contains_key(&first));
        let (second, mut receiver) = peer(runtime);
        runtime.connect(second, connect_packet(b"resumed")).unwrap();
        // A place reserved for an answer of the new connection, as a
        // packet taken would hold it: the resent PUBREL leaves it.
        assert_eq!(runtime.peers[&second].io.reserve_answers(1, false), 1);
        let (connack, body) = served_frame(runtime, &mut receiver);
        assert_eq!((connack, body[0]), (0x20, 1), "the session is present");
        let (pubrel, body) = served_frame(runtime, &mut receiver);
        assert_eq!(
            (pubrel, &body[..2]),
            (0x62, &id[..]),
            "the release is resent"
        );
        settle(runtime);
        assert_eq!(
            runtime.peers[&second].io.reserved_answers(),
            1,
            "the resent PUBREL used a place reserved for an answer"
        );
    });
}

/// A client acknowledges with PUBREC a QoS 2 delivery its full output
/// refused, before it was sent. The refusal unbound the packet
/// identifier, so that PUBREC releases nothing: no PUBREL of that
/// identifier can pass its PUBLISH, which the client reads first once it
/// reads, and the PUBREC it then sends is answered.
#[test]
fn a_pubrec_for_a_refused_delivery_releases_nothing_ahead_of_it() {
    with_runtime(4096, |runtime, _| {
        let (subscriber, mut receiver, first_id) = qos2_delivered(runtime, b"early-pubrec");
        receiver
            .write_all(&[0x50, 2, first_id[0], first_id[1]])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x62);
        receiver
            .write_all(&[0x70, 2, first_id[0], first_id[1]])
            .unwrap();
        settle(runtime);
        runtime.peers[&subscriber].io.hold_output(true);
        assert_eq!(fill_output(runtime, subscriber), net::OUTPUT_SLOTS);
        let (source, mut publisher) = connected(runtime, b"qos2-second");
        runtime
            .packet(source, 0x34, vec![0, 1, b'w', 0, 2, 0, b'v'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x50);
        runtime.packet(source, 0x62, vec![0, 2]).unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x70);
        let refused = |runtime: &Runtime<'_>| {
            runtime.owner.outbox().pending().find_map(|pending| {
                if let Effect::EmitPublish {
                    connection,
                    packet_id,
                    ..
                } = pending.effect()
                    && connection.generation == subscriber
                {
                    Some(packet_id.get().to_be_bytes())
                } else {
                    None
                }
            })
        };
        until(runtime, |r| refused(r).is_some());
        let id = refused(runtime).unwrap();
        runtime
            .packet(subscriber, 0x50, vec![id[0], id[1]])
            .unwrap();
        for _ in 0..5 {
            pump(runtime);
        }
        let released = runtime.owner.outbox().pending().any(|pending| {
            matches!(
                pending.effect(),
                Effect::EmitFrame {
                    frame: OutboundFrame::Pubrel { .. },
                    ..
                }
            )
        });
        assert!(!released, "a PUBREL waits for a PUBLISH not sent");
        runtime.peers[&subscriber].io.hold_output(false);
        for _ in 0..net::OUTPUT_SLOTS {
            assert_eq!(read_frame(&mut receiver).0, 0x30);
        }
        let (first, body) = served_frame(runtime, &mut receiver);
        assert_eq!(
            (first & 0xf6, [body[3], body[4]]),
            (0x34, id),
            "its PUBLISH"
        );
        assert!(
            served_within(runtime, &mut receiver, Duration::from_millis(200)).is_none(),
            "a PUBREL followed it unasked"
        );
        receiver.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
        let (pubrel, body) = served_frame(runtime, &mut receiver);
        assert_eq!((pubrel, &body[..2]), (0x62, &id[..]));
    });
}

/// An ordinary SUBSCRIBE waits at the store when a SUBSCRIBE of nine
/// filters, split in unit requests, is taken behind it: each holds a
/// place for its SUBACK. Only the units of the split request count as its
/// one frame; the ordinary SUBACK keeps its own place, and both are
/// served from the places reserved for them.
#[test]
fn an_ordinary_subscribe_keeps_its_place_beside_a_split_one() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (connection, mut client) = connected(runtime, b"two-subscribes");
            runtime.peers[&connection].io.hold_output(true);
            gate.close();
            client
                .write_all(&[0x82, 7, 0, 7, 0, 0, 1, b'z', 1])
                .unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            let mut subscribe = vec![0x82, 3 + 4 * 9, 0, 8, 0];
            for &filter in b"abcdefghi" {
                subscribe.extend_from_slice(&[0, 1, filter, 1]);
            }
            client.write_all(&subscribe).unwrap();
            until(runtime, |r| {
                r.peers[&connection]
                    .cold
                    .as_deref()
                    .is_some_and(|cold| cold.requests.is_some())
            });
            for _ in 0..3 {
                pump(runtime);
            }
            assert_eq!(
                runtime.peers[&connection].io.reserved_answers(),
                2,
                "a place for each SUBACK"
            );
            assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS - 2);
            gate.free();
            until(runtime, |r| {
                r.inflight.is_empty()
                    && r.peers[&connection]
                        .cold
                        .as_deref()
                        .is_none_or(|cold| cold.requests.is_none())
            });
            settle(runtime);
            let owed = owed_frames(runtime, connection);
            let reserved = runtime.peers[&connection].io.reserved_answers();
            runtime.peers[&connection].io.hold_output(false);
            assert_eq!((owed, reserved), (0, 0), "a SUBACK waits in the effect box");
            for _ in 0..net::OUTPUT_SLOTS - 2 {
                assert_eq!(read_frame(&mut client).0, 0x30);
            }
            assert_eq!(read_frame(&mut client), (0x90, vec![0, 7, 0, 1]));
            assert_eq!(
                read_frame(&mut client),
                (0x90, vec![0, 8, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1])
            );
        },
    );
}

/// The PUBREC of delivery A is taken on a first connection, which ends
/// while A's release is prepared at the store. The session resumes only
/// once it is: the CONNACK waits for the store, and the resent PUBREL A is
/// drafted with it, before any packet of the new connection is read. The
/// broker sends its PUBRELs in the order it took their PUBRECs
/// (MQTT-4.6.0-6 with MQTT-4.6.0-4): A, then B, whose PUBREC the new
/// connection takes.
#[test]
fn pubrels_keep_the_order_of_their_pubrecs_across_a_resume() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let (subscriber, mut receiver) = connected(runtime, b"ordered-releases");
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'w', 2])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
            let (source, mut publisher) = connected(runtime, b"ordered-origin");
            for id in 1..=2u8 {
                runtime
                    .packet(source, 0x34, vec![0, 1, b'w', 0, id, 0, b'v'])
                    .unwrap();
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x50);
                runtime.packet(source, 0x62, vec![0, id]).unwrap();
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x70);
            }
            let (first, b) = served_frame(runtime, &mut receiver);
            assert_eq!(first & 0xf6, 0x34, "delivery B");
            let b = [b[3], b[4]];
            let (first, a) = served_frame(runtime, &mut receiver);
            assert_eq!(first & 0xf6, 0x34, "delivery A");
            let a = [a[3], a[4]];
            settle(runtime);
            gate.close();
            receiver.write_all(&[0x50, 2, a[0], a[1]]).unwrap();
            until(runtime, |r| r.inflight.len() == 1);
            drop(receiver);
            until(runtime, |r| !r.peers.contains_key(&subscriber));
            let (second, mut receiver) = peer(runtime);
            runtime
                .connect(second, connect_packet(b"ordered-releases"))
                .unwrap();
            receiver
                .set_read_timeout(Some(Duration::from_millis(5)))
                .unwrap();
            for _ in 0..40 {
                pump(runtime);
                assert!(
                    receiver.peek(&mut [0u8; 1]).is_err(),
                    "no CONNACK while A's release is prepared"
                );
            }
            gate.free();
            let (connack, body) = served_frame(runtime, &mut receiver);
            assert_eq!((connack, body[0]), (0x20, 1), "the session is present");
            let mut resent = Vec::new();
            for _ in 0..2 {
                let (first, body) = served_frame(runtime, &mut receiver);
                let id = if first == 0x62 {
                    [body[0], body[1]]
                } else {
                    [body[3], body[4]]
                };
                resent.push((first & 0xf6, id));
            }
            assert!(
                resent.contains(&(0x62, a)) && resent.contains(&(0x34, b)),
                "PUBREL A and delivery B are resent: {resent:x?}"
            );
            receiver.write_all(&[0x50, 2, b[0], b[1]]).unwrap();
            let (first, body) = served_frame(runtime, &mut receiver);
            assert_eq!((first, [body[0], body[1]]), (0x62, b), "then PUBREL B");
            let _ = second;
        },
    );
}

/// Lets the transport of `connection` take one frame of its held output,
/// and waits until it has.
fn release_one(runtime: &mut Runtime<'_>, connection: ConnectionGeneration) {
    runtime.peers[&connection].io.release_held_output(1);
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&connection].io.held_output_release() != 0 {
        assert!(Instant::now() < deadline, "the transport took no frame");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A retained message replayed to a new subscription is refused for want
/// of room. A client that reads one frame at a time, sending a PINGREQ
/// before each read, still receives the retained message: the places its
/// reads free do not all go to the PINGRESPs.
#[test]
#[ignore = "known failure: every place a read frees goes to a PINGRESP while the retained replay waits"]
fn a_retained_replay_refused_for_room_is_sent_beside_answers() {
    with_runtime(4096, |runtime, _| {
        let (publisher, _publisher_client) = connected(runtime, b"retainer");
        runtime
            .packet(publisher, 0x31, vec![0, 1, b'r', 0, b'R'])
            .unwrap();
        settle(runtime);
        let (connection, mut client) = connected(runtime, b"replayed");
        runtime.peers[&connection].io.hold_output(true);
        assert_eq!(fill_output(runtime, connection), net::OUTPUT_SLOTS);
        release_one(runtime, connection);
        client
            .write_all(&[0x82, 7, 0, 1, 0, 0, 1, b'r', 0])
            .unwrap();
        until(runtime, |r| {
            r.peers[&connection].io.queued_first_bytes().last() == Some(&0x90)
        });
        settle(runtime);
        assert!(
            !runtime.retained_output.is_empty(),
            "the retained message waits for a place"
        );
        let mut pingresps = 0;
        for _ in 0..64 {
            if runtime.retained_output.is_empty() {
                break;
            }
            client.write_all(&[0xc0, 0]).unwrap();
            for _ in 0..5 {
                pump(runtime);
            }
            release_one(runtime, connection);
            for _ in 0..5 {
                pump(runtime);
            }
            pingresps = runtime.peers[&connection]
                .io
                .queued_first_bytes()
                .iter()
                .filter(|first| **first == 0xd0)
                .count();
        }
        assert!(
            runtime.retained_output.is_empty(),
            "the retained message still waits after 64 reads, {pingresps} PINGRESPs queued"
        );
        runtime.peers[&connection].io.hold_output(false);
    });
}

/// With one delivery shard: a client's PUBREC is routed to the shard, and
/// the PUBREL it drafts is refused for want of room. A client that reads
/// one frame at a time, sending a PINGREQ before each read, still receives
/// the PUBREL: the places its reads free do not all go to the PINGRESPs.
#[test]
fn a_shard_pubrel_refused_for_room_is_sent_beside_answers() {
    with_runtime_layout(
        4096,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, _| {
            let (subscriber, mut receiver, id) = qos2_delivered(runtime, b"shard-release");
            assert!(runtime.peers[&subscriber].io.has_shard_route());
            runtime.peers[&subscriber].io.hold_output(true);
            assert_eq!(fill_output(runtime, subscriber), net::OUTPUT_SLOTS);
            receiver.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
            settle(runtime);
            let pubrel = |runtime: &Runtime<'_>| {
                runtime.peers[&subscriber]
                    .io
                    .queued_first_bytes()
                    .contains(&0x62)
            };
            assert!(!pubrel(runtime), "the PUBREL waits for a place");
            let mut reads = 0;
            while !pubrel(runtime) && reads < 64 {
                receiver.write_all(&[0xc0, 0]).unwrap();
                for _ in 0..5 {
                    pump(runtime);
                }
                release_one(runtime, subscriber);
                for _ in 0..5 {
                    pump(runtime);
                }
                reads += 1;
            }
            assert!(
                pubrel(runtime),
                "the PUBREL still waits after {reads} reads"
            );
            runtime.peers[&subscriber].io.hold_output(false);
        },
    );
}

/// With one delivery shard and a full output: the shard's delivery D is
/// refused, then the PUBREL R it drafts behind it, which may pass D, is
/// refused too. Each is journaled as retained once, however many times
/// the shard tries them again while the output stays full.
#[test]
fn a_shard_journals_each_refused_frame_once() {
    with_runtime_layout(
        4096,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, directory| {
            let (subscriber, mut receiver, id) = qos2_delivered(runtime, b"shard-retained");
            let (other, _other_client) = connected(runtime, b"shard-other");
            runtime
                .packet(other, 0x82, vec![0, 1, 0, 0, 1, b'x', 0])
                .unwrap();
            settle(runtime);
            runtime.peers[&subscriber].io.hold_output(true);
            assert_eq!(fill_output(runtime, subscriber), net::OUTPUT_SLOTS);
            let (source, _source_client) = connected(runtime, b"shard-source");
            runtime
                .packet(source, 0x32, vec![0, 1, b'w', 0, 9, 0, b'd'])
                .unwrap();
            settle(runtime);
            receiver.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
            settle(runtime);
            // The shard dispatches again for each delivery to the other
            // subscriber.
            for _ in 0..8 {
                runtime
                    .packet(source, 0x30, vec![0, 1, b'x', 0, b'n'])
                    .unwrap();
                settle(runtime);
            }
            let events = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
            let connection = subscriber.get().to_string();
            let retained: Vec<String> = events
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|event| {
                    event["kind"] == "effect_retained" && event["connection"] == connection.as_str()
                })
                .map(|event| event["details"]["packet_kind"].to_string())
                .collect();
            runtime.peers[&subscriber].io.hold_output(false);
            assert_eq!(
                retained,
                ["\"PUBLISH\"", "\"PUBREL\""],
                "one retention per refused frame"
            );
        },
    );
}
