//! A CONNECT takes a session over while packets of the old connection are
//! already framed and wait for the coordinator: a PUBACK and a normal
//! DISCONNECT the client sent before it connected again on a new socket.
//! Those packets precede the takeover; they are applied first, in their
//! order: the PUBACK retires its delivery, the DISCONNECT 0x00 cancels the
//! Will (MQTT-3.14.4-3). What the old connection's task frames after the
//! takeover is not read: its delivery is sent again with DUP, and the
//! connection's end is a loss, which publishes its Will.
//!
//! The runtime is the real one, with its SQLite writer; the old
//! connection's packets are framed by its real task while the test holds
//! the coordinator.
use super::*;

const CLIENT: &[u8] = b"framed-takeover";

struct World {
    old: ConnectionGeneration,
    old_client: TcpStream,
    will: OperationId,
    packet_id: [u8; 2],
}

/// W, with a Will and a session that never expires, subscribed to `t`;
/// a publisher sends m0 at QoS 1, which W reads and leaves unacknowledged.
fn world(runtime: &mut Runtime<'_>) -> World {
    let (old, mut old_client) = peer(runtime);
    runtime
        .connect(old, will_connect(CLIENT, SessionExpiry::Never))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut old_client).0, 0x20);
    let will = runtime.peers[&old].opened_by(runtime.origin()).unwrap();
    runtime
        .packet(old, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut old_client).0, 0x90);
    let (publisher, mut sender) = peer(runtime);
    runtime
        .connect(publisher, connect_packet(b"framed-publisher"))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut sender).0, 0x20);
    runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
    let (header, body) = served_frame(runtime, &mut old_client);
    assert_eq!(header, 0x32, "m0, first sent");
    World {
        old,
        old_client,
        will,
        packet_id: [body[3], body[4]],
    }
}

/// Writes `bytes` on the old connection and waits, without serving the
/// runtime, until its task has framed `packets` packets for the
/// coordinator.
fn framed(runtime: &Runtime<'_>, world: &mut World, bytes: &[u8], packets: usize) {
    world.old_client.write_all(bytes).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&world.old].io.framed_waiting() < packets {
        assert!(Instant::now() < deadline, "the packets were never framed");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The CONNECT of the same client on a new connection, processed by the
/// coordinator before anything else of the old one.
fn connect_again(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (new, client) = peer(runtime);
    runtime
        .connect(new, will_connect(CLIENT, SessionExpiry::Never))
        .unwrap();
    (new, client)
}

/// The new connection's CONNACK, with its session, then the first frame
/// it reads once the runtime has nothing left to do, if one comes.
fn after_connack(
    runtime: &mut Runtime<'_>,
    world: &World,
    client: &mut TcpStream,
) -> Option<(u8, Vec<u8>)> {
    let (header, body) = served_frame(runtime, client);
    assert_eq!(header, 0x20);
    assert_eq!(body[0], 1, "session present");
    until(runtime, |r| {
        !r.peers.contains_key(&world.old)
            && !r.owner.session_status().lifecycle_pending
            && r.owner.will_dispatch().is_none()
            && r.inputs.is_empty()
            && r.closing_inputs.is_empty()
    });
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_millis(300);
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the new connection closed"),
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                break Some(read_frame(client));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("peek failed: {err:?}"),
        }
        if Instant::now() >= deadline {
            break None;
        }
        pump(runtime);
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    frame
}

/// The Will publications of `will` the store committed.
fn published(directory: &Path, will: OperationId) -> usize {
    let state =
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
    state
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { will: w, .. })
                    if w == will
            )
        })
        .count()
}

fn redelivered(frame: Option<(u8, Vec<u8>)>) -> bool {
    frame.is_some_and(|(header, _)| header == 0x3a)
}

/// PUBACK then DISCONNECT 0x00, both framed before the takeover: m0 is
/// not sent again, and the Will the client cancelled is not published.
#[test]
fn a_puback_and_a_disconnect_framed_before_a_takeover_are_applied_first() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        let [high, low] = world.packet_id;
        framed(runtime, &mut world, &[0x40, 2, high, low, 0xe0, 0], 2);
        let (_, mut client) = connect_again(runtime);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(
            frame.is_none(),
            "a delivery its client acknowledged before the takeover is sent again: {frame:?}"
        );
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
    });
}

/// DISCONNECT 0x00 alone, framed before the takeover: m0, never
/// acknowledged, is sent again with DUP; no Will.
#[test]
fn a_disconnect_framed_before_a_takeover_cancels_the_will() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        framed(runtime, &mut world, &[0xe0, 0], 1);
        let (_, mut client) = connect_again(runtime);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(redelivered(frame.clone()), "{frame:?}");
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
    });
}

/// PUBACK and DISCONNECT sent after the takeover began: the old connection
/// is no longer read. m0 is sent again with DUP and the end of the old
/// connection is a loss: its Will is published once.
#[test]
fn packets_after_the_takeover_cutoff_are_not_applied() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        let (_, mut client) = connect_again(runtime);
        let [high, low] = world.packet_id;
        let _ = world.old_client.write_all(&[0x40, 2, high, low, 0xe0, 0]);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(redelivered(frame.clone()), "{frame:?}");
        until(runtime, |_| published(directory, world.will) == 1);
    });
}

/// Fills the ordinary input lane with PINGREQs of an idle connection until
/// exactly one place remains.
fn leave_one_ordinary_place(runtime: &mut Runtime<'_>) {
    let (filler, mut client) = peer(runtime);
    runtime
        .connect(filler, connect_packet(b"framed-filler"))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut order = 100;
    while runtime.ordinary_room() > 1 {
        runtime
            .queue(Input::Packet {
                connection: filler,
                ingress_order: order,
                packet: InboundPacket::Pingreq,
            })
            .unwrap();
        order += 1;
    }
    assert_eq!(runtime.ordinary_room(), 1);
}

/// A DISCONNECT 0x00 with a Session Expiry Interval, framed before the
/// takeover while one ordinary input place remains. The DISCONNECT needs
/// no ordinary place: it is applied, its expiry override is kept for the
/// session's end, and the Will the client cancelled is not published.
#[test]
fn a_framed_disconnect_is_applied_before_a_takeover_with_one_ordinary_place() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        leave_one_ordinary_place(runtime);
        // DISCONNECT 0x00, Session Expiry Interval 100 s.
        framed(
            runtime,
            &mut world,
            &[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 100],
            1,
        );
        let old = world.old;
        let (_, mut client) = connect_again(runtime);
        let override_kept = runtime
            .peers
            .get(&old)
            .and_then(|peer| peer.cold.as_deref())
            .is_some_and(|cold| {
                cold.closing.and_then(|facts| facts.expiry) == Some(SessionExpiry::After(100))
            })
            || runtime.closing_inputs.iter().any(|input| {
                matches!(input,
                    Input::EndSessionWill {
                        connection,
                        expiry: SessionExpiry::After(100),
                        publish: false,
                        ..
                    } if connection.generation == old)
            });
        let _ = after_connack(runtime, &world, &mut client);
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
        assert!(
            override_kept,
            "the Session Expiry Interval of the DISCONNECT is lost"
        );
    });
}

/// A malformed fixed header framed before the takeover: the old
/// connection's refusal is recorded and answered as on the ordinary path
/// (DISCONNECT 0x81), not turned into a takeover close (0x8e).
#[test]
fn a_refusal_framed_before_a_takeover_keeps_its_cause_and_reason() {
    with_runtime(128, |runtime, _| {
        let mut world = world(runtime);
        // A non-canonical Remaining Length.
        framed(runtime, &mut world, &[0xc0, 0x80, 0], 1);
        let old = world.old;
        let (_, _client) = connect_again(runtime);
        let cause = runtime
            .peers
            .get(&old)
            .and_then(|peer| peer.closing())
            .map(|(code, _)| code);
        let (header, body) = served_frame(runtime, &mut world.old_client);
        assert_eq!(
            (header, body.first().copied()),
            (0xe0, Some(0x81)),
            "the refusal is answered with the reason of a takeover"
        );
        assert_eq!(cause, Some("malformed_header"));
    });
}
