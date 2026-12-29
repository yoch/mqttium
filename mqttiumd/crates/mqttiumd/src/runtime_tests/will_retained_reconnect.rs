//! A reconnect of a Will's ClientID waits behind that Will while the store
//! refuses it for a full retained inventory (record 0037): when a retained
//! topic is cleared, the Will is read again at once, not at its retry
//! deadline (record 0071), and the reconnect is answered right after,
//! within the CONNECT deadline. On the real writer and durable store, its
//! retained inventory filled to its last topic.
use super::*;

const TOPIC: &[u8] = b"atelier/presence/status";
/// The topics of a full retained inventory.
const TOPICS: usize = 64;
/// The connections that fill it, eight publications each at a time.
const FILLERS: usize = 8;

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

/// A connected MQTT 5 session of `name` without Keep Alive: the filling
/// lasts longer than one.
fn client(runtime: &mut Runtime<'_>, name: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(name)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// The body of a retained QoS 1 PUBLISH of MQTT 5.
fn retained(topic: &[u8], packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = u16::try_from(topic.len()).unwrap().to_be_bytes().to_vec();
    body.extend_from_slice(topic);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0);
    body.extend_from_slice(payload);
    body
}

/// Fills the retained inventory, eight publications per connection at a
/// time, each acknowledged. The connection that wrote `inventory/0`.
fn fill(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let mut fillers: Vec<_> = (0..FILLERS)
        .map(|index| client(runtime, format!("filler-{index}").as_bytes()))
        .collect();
    let mut next = 0;
    while next < TOPICS {
        let mut sent = [0u16; FILLERS];
        for (index, (generation, _)) in fillers.iter().enumerate() {
            while sent[index] < 8 && next < TOPICS {
                sent[index] += 1;
                let topic = format!("inventory/{next}");
                runtime
                    .packet(
                        *generation,
                        0x33,
                        retained(topic.as_bytes(), sent[index], b"v"),
                    )
                    .unwrap();
                next += 1;
            }
        }
        for (index, (_, socket)) in fillers.iter_mut().enumerate() {
            for packet_id in 1..=sent[index] {
                let (first, body) = served_frame(runtime, socket);
                assert_eq!(first, 0x40, "PUBACK expected");
                assert_eq!(body[..2], packet_id.to_be_bytes());
                assert!(
                    body.get(2).is_none_or(|code| *code < 0x80),
                    "retained publication refused before the inventory is full: {body:?}"
                );
            }
        }
    }
    fillers.swap_remove(0)
}

/// The retained inventory full: the retained Will of `presence`, on a new
/// topic, is refused by the store (its connection lost), and `presence`
/// reconnects behind it. A retained topic is cleared: the reconnect is
/// answered within a second, after the Will reached `watcher`.
#[test]
fn a_reconnect_behind_a_will_refused_for_the_retained_inventory_is_answered_once_a_topic_is_cleared()
 {
    let directory = Directory::new();
    let writer = TestWriter::Retains(TOPICS as u32);
    with_runtime_at(
        &directory.0,
        128,
        128,
        writer,
        Hooks::default(),
        |runtime, _| {
            let (filler, mut filler_socket) = fill(runtime);
            let (watcher, mut watching) = client(runtime, b"watcher");
            let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
            subscribe.extend_from_slice(TOPIC);
            subscribe.push(1);
            runtime.packet(watcher, 0x82, subscribe).unwrap();
            assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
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
            let refused = std::cell::Cell::new(false);
            until(runtime, |r| {
                let status = r.owner.will_status();
                if matches!(
                    status.deferred,
                    Some((_, mqttiumd_core::owner::WillDeferredReason::StoreRefusal))
                ) {
                    refused.set(true);
                }
                refused.get()
                    && !r.owner.will_discovery_owed()
                    && !status.reading
                    && !status.admission_pending
            });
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
            // One retained topic is cleared.
            runtime
                .packet(filler, 0x33, retained(b"inventory/0", 9, b""))
                .unwrap();
            let (first, body) = served_frame(runtime, &mut filler_socket);
            assert_eq!((first, &body[..2]), (0x40, &[0, 9][..]));
            let cleared = Instant::now();
            let answer = frame_within(runtime, &mut reconnect_client, Duration::from_secs(1));
            assert!(
                matches!(&answer, Some((0x20, body)) if body[..2] == [0, 0]),
                "the reconnect waiting behind its Will was not answered within a second of the \
             clear ({:?}): {answer:?}",
                cleared.elapsed()
            );
            let (first, body) = frame_within(runtime, &mut watching, PATIENCE).expect("the Will");
            assert_eq!(first >> 4, 3);
            assert_eq!(&body[2..2 + TOPIC.len()], TOPIC);
        },
    );
}
