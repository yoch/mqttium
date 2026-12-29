//! A reconnect of a Will's ClientID waits behind that Will while it is
//! deferred for its fan-out (record 0037): when a destination leaves, the
//! Will is admitted at once and the reconnect is answered right after,
//! well within the CONNECT deadline, not at the Will's retry deadline.
//! On the real writer and durable store, one admission limited to two
//! destinations.
use super::*;

const TOPIC: &[u8] = b"atelier/presence/status";
/// The destinations of one admission.
pub(super) const LIMIT: u32 = 2;

/// The first frame `client` reads within `budget` while the runtime is
/// served, or none.
fn frame_within(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    budget: Duration,
) -> Option<(u8, Vec<u8>)> {
    client
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    let deadline = Instant::now() + budget;
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the connection closed"),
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

/// A connected session of `name` subscribed to `TOPIC` at QoS 1.
fn subscriber(runtime: &mut Runtime<'_>, name: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(name)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
    subscribe.extend_from_slice(TOPIC);
    subscribe.push(1);
    runtime.packet(generation, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    (generation, client)
}

/// Three destinations for two: the retained Will of `presence` is
/// deferred for its fan-out (its connection lost), and nothing else is
/// owed. The three destinations.
pub(super) fn deferred_will(runtime: &mut Runtime<'_>) -> Vec<(ConnectionGeneration, TcpStream)> {
    let destinations: Vec<_> = [b"dest-a".as_slice(), b"dest-b", b"dest-c"]
        .into_iter()
        .map(|name| subscriber(runtime, name))
        .collect();
    let (dying, mut dying_client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: true,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(TOPIC, 1024).unwrap(),
            payload: SharedBytes::copy_from(b"offline", 1024).unwrap(),
            properties: Default::default(),
        }),
        ..connect_packet(b"presence")
    };
    runtime.connect(dying, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut dying_client).0, 0x20);
    runtime.close(dying, "test_close").unwrap();
    let fanout = std::cell::Cell::new(false);
    until(runtime, |r| {
        let status = r.owner.will_status();
        if matches!(
            status.deferred,
            Some((_, mqttiumd_core::owner::WillDeferredReason::Fanout))
        ) {
            fanout.set(true);
        }
        fanout.get()
            && !r.owner.will_discovery_owed()
            && !status.reading
            && !status.admission_pending
    });
    destinations
}

/// Three destinations for two: the retained Will of `presence` is
/// deferred for its fan-out, and `presence` reconnects behind it. One
/// destination unsubscribes: the reconnect is answered within a second,
/// after the Will reached the two destinations left.
#[test]
fn a_reconnect_behind_a_will_deferred_for_its_fanout_is_answered_once_a_destination_leaves() {
    ADMISSION_TARGETS.with(|targets| targets.set(Some(LIMIT)));
    with_runtime(128, |runtime, _| {
        let mut destinations = deferred_will(runtime);
        // `presence` reconnects: its CONNECT waits behind the Will.
        let (reconnect, mut reconnect_client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            clean_start: true,
            ..connect_packet(b"presence")
        };
        runtime.connect(reconnect, connect).unwrap();
        until(runtime, |r| {
            r.will_connects
                .get(&reconnect)
                .is_some_and(|waiting| waiting.reported_pending)
        });
        assert!(
            frame_within(runtime, &mut reconnect_client, Duration::from_millis(300)).is_none(),
            "the reconnect overtook its pending Will"
        );
        // One destination leaves.
        let (leaving, mut leaving_client) = destinations.pop().unwrap();
        let mut unsubscribe = vec![0, 2, 0, 0, TOPIC.len() as u8];
        unsubscribe.extend_from_slice(TOPIC);
        runtime.packet(leaving, 0xa2, unsubscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut leaving_client).0, 0xb0);
        let left = Instant::now();
        let answer = frame_within(runtime, &mut reconnect_client, Duration::from_secs(1));
        assert!(
            matches!(&answer, Some((0x20, body)) if body[..2] == [0, 0]),
            "the reconnect waiting behind its Will was not answered within a second of the \
             UNSUBACK ({:?}): {answer:?}",
            left.elapsed()
        );
        for (_, client) in &mut destinations {
            let (first, body) = frame_within(runtime, client, PATIENCE).expect("the Will");
            assert_eq!(first >> 4, 3);
            assert_eq!(&body[2..2 + TOPIC.len()], TOPIC);
        }
    });
    ADMISSION_TARGETS.with(|targets| targets.set(None));
}

/// While the Will of `presence` is deferred for its fan-out, a CONNECT of
/// another ClientID does not wait behind it: it is answered at once.
#[test]
fn another_client_connects_while_a_will_is_deferred_for_its_fanout() {
    ADMISSION_TARGETS.with(|targets| targets.set(Some(LIMIT)));
    with_runtime(128, |runtime, _| {
        let _destinations = deferred_will(runtime);
        let (other, mut other_client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            clean_start: true,
            ..connect_packet(b"presence-neighbour")
        };
        runtime.connect(other, connect).unwrap();
        let answer = frame_within(runtime, &mut other_client, Duration::from_secs(1));
        assert!(
            matches!(&answer, Some((0x20, body)) if body[..2] == [0, 0]),
            "another ClientID waited behind the deferred Will: {answer:?}"
        );
        assert!(!runtime.will_connects.contains_key(&other));
    });
    ADMISSION_TARGETS.with(|targets| targets.set(None));
}
