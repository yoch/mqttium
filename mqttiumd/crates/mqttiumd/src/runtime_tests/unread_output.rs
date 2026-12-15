//! Clients that do not read their output while they keep writing: what
//! they may hold of the owner's shared effect box stays bounded, so the
//! rest of the broker keeps admitting, opening and ending sessions.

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

/// The PINGRESPs owed to `connection` that wait in the owner's effect box.
fn owed_pingresps(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> usize {
    runtime
        .owner
        .outbox()
        .pending()
        .filter(|pending| {
            matches!(
                pending.effect(),
                Effect::EmitFrame {
                    connection: key,
                    frame: OutboundFrame::Pingresp,
                    ..
                } if key.generation == connection
            )
        })
        .count()
}

/// `readers` subscribers of `t` with no Keep Alive that stop reading once
/// their output is full, each then writing `pings` PINGREQs on its socket;
/// a healthy subscriber of `u`, a publisher and a detached session exist
/// beside them. Then another client's CONNECT is answered, the publisher's
/// QoS 1 publication to the healthy subscriber is acknowledged and
/// delivered, and the detached session is revoked, each within the
/// CONNECT deadline; no client that does not read is closed (no deadline
/// of its own is due). Returns the PINGRESPs each of them is owed in the
/// effect box once its PINGREQs were read.
fn broker_serves_beside_clients_that_do_not_read(readers: usize, pings: usize) -> Vec<usize> {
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
        // They stop reading: nothing drains their output from now on.
        let mut _lanes = Vec::new();
        for (connection, _) in &slow {
            let (lane, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
            let original = std::mem::replace(
                &mut runtime.peers.get_mut(connection).unwrap().io.outgoing,
                lane.into(),
            );
            _lanes.push((held, original));
        }
        for index in 0..300u16 {
            let [high, low] = index.to_be_bytes();
            runtime
                .packet(source, 0x30, vec![0, 1, b't', 0, high, low])
                .unwrap();
            runtime.drain_inputs().unwrap();
        }
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        // They keep writing: each PINGREQ owes a PINGRESP its full output
        // refuses.
        for (_, reader) in &mut slow {
            reader.write_all(&[0xc0, 0].repeat(pings)).unwrap();
        }
        for _ in 0..200 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        owed = slow
            .iter()
            .map(|(connection, _)| owed_pingresps(runtime, *connection))
            .collect();
        let free = runtime.owner.outbox().free_slots();
        let slots = free + runtime.owner.outbox().len();
        let context = format!("free effect slots {free} of {slots}, PINGRESPs owed {owed:?}");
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
                "a client that does not read was closed"
            );
        }
    });
    owed
}

/// One client that does not read and sends four times as many PINGREQs
/// as the box has slots: once one frame of it is refused, nothing more of
/// it is read while that frame waits, so the rest of the broker is served.
#[test]
fn a_client_that_does_not_read_cannot_fill_the_effect_box_with_pingreqs() {
    broker_serves_beside_clients_that_do_not_read(1, 4 * 128);
}

/// Five clients that do not read, each sending 64 PINGREQs at once: each
/// is owed at most ONE PINGRESP in the shared effect box, whatever it
/// sends, so a few of them cannot take all of its slots.
#[test]
#[ignore = "defect: before a client's first refused frame is seen a turn reads up to 32 of its packets, each PINGREQ among them owing a PINGRESP its full output refuses; four such clients fill a 128-slot effect box (runtime.rs connections_at)"]
fn clients_that_do_not_read_are_owed_at_most_one_pingresp_each() {
    let owed = broker_serves_beside_clients_that_do_not_read(5, 64);
    assert!(
        owed.iter().all(|&owed| owed <= 1),
        "more than one PINGRESP owed to a client that does not read: {owed:?}"
    );
}
