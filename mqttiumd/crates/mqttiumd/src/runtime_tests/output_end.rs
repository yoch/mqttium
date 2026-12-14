//! An ended output lane is a failure of the transport (record 0076): the
//! transport decoded the client's normal DISCONNECT, then failed; before
//! the core reads that DISCONNECT, a delivery to the client by the
//! coordinator's sink meets the ended output. The close follows what the
//! transport decoded: it is the client's, and the Will is not published.
use super::*;

const WILL_TOPIC: &[u8] = b"ended/will";

/// A connected MQTT 5 session subscribed to `topic` at QoS `qos`.
fn subscribed(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
    topic: &[u8],
    qos: u8,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, topic.len() as u8];
    subscribe.extend_from_slice(topic);
    subscribe.push(qos);
    runtime.packet(generation, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    (generation, client)
}

/// The close code `generation` recorded.
fn close_code(directory: &Path, generation: ConnectionGeneration) -> Option<String> {
    let events = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
    events.lines().find_map(|line| {
        let event: serde_json::Value = serde_json::from_str(line).ok()?;
        (event["kind"] == "connection_closed"
            && event["connection"].as_str() == Some(&generation.get().to_string()))
        .then(|| {
            event["details"]["code"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
    })
}

/// The DISCONNECT, then a reset, decoded and ended by the client's
/// transport; then `meet` makes something meet the ended output before the
/// core reads the client's transport.
fn ended_output(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    meet: impl Fn(&mut Runtime<'_>, ConnectionGeneration, ConnectionGeneration),
) {
    let (_, mut watcher) = subscribed(runtime, connect_packet(b"ended-watcher"), WILL_TOPIC, 0);
    let (victim, mut client) = subscribed(
        runtime,
        codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(WILL_TOPIC, 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            }),
            ..connect_packet(b"ended-victim")
        },
        b"v",
        1,
    );
    let (publisher, mut publishing) = peer(runtime);
    runtime
        .connect(publisher, connect_packet(b"ended-publisher"))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut publishing).0, 0x20);
    client.write_all(&[0xe0, 0]).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&victim].io.queued_for_core().0.last() != Some(&0xe0) {
        assert!(
            Instant::now() < deadline,
            "set-up: the DISCONNECT was not read"
        );
        thread::sleep(Duration::from_millis(1));
    }
    let socket = socket2::Socket::from(client);
    socket.set_linger(Some(Duration::ZERO)).unwrap();
    drop(socket);
    while !runtime.peers[&victim].io.is_finished() {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport did not fail"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        runtime.peers[&victim].io.queued_for_core().0.last(),
        Some(&0xe0),
        "set-up: the DISCONNECT was lost with the failure"
    );
    meet(runtime, publisher, victim);
    until(runtime, |r| !r.peers.contains_key(&victim));
    assert_eq!(
        close_code(directory, victim).as_deref(),
        Some("client_disconnect")
    );
    watcher
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut first = [0u8; 1];
    while Instant::now() < deadline {
        match watcher.peek(&mut first) {
            Ok(_) => panic!("the Will was published: {:02x?}", read_frame(&mut watcher)),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("{error:?}"),
        }
        pump(runtime);
    }
}

/// A publication to the client's topic, served without reading the
/// transports until the client's close is decided: the coordinator's
/// delivery meets the ended output.
fn coordinator_delivery(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    victim: ConnectionGeneration,
) {
    runtime
        .packet(publisher, 0x32, vec![0, 1, b'v', 0, 1, 0, b'm'])
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime
        .peers
        .get(&victim)
        .is_some_and(|peer| peer.closing().is_none())
    {
        assert!(Instant::now() < deadline, "the delivery never met the end");
        runtime.writer_results().unwrap();
        runtime.discover_work();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_delivery_by_the_coordinator_meeting_the_ended_output_closes_as_the_transport_decoded() {
    with_runtime(128, |runtime, directory| {
        ended_output(runtime, directory, coordinator_delivery);
    });
}

/// A delivery shard's notice that the client's output lane has ended, as a
/// shard sends it when its emission meets that end
/// (`ShardSink`, `TrySendError::Disconnected`), taken by the coordinator
/// before it reads the client's transport. A shard checks that the output
/// is closing before it sends, so it reaches that notice only when the
/// transport ends between that check and its send.
#[test]
fn a_shards_notice_of_the_ended_output_closes_as_the_transport_decoded() {
    with_runtime(128, |runtime, directory| {
        ended_output(
            runtime,
            directory,
            |runtime: &mut Runtime<'_>, _: ConnectionGeneration, victim: ConnectionGeneration| {
                runtime
                    .shard_close(victim, "outgoing_queue_full", None, true)
                    .unwrap();
            },
        );
    });
}

/// The connections a close loop found with an ended output belong to that
/// loop's close list: another close loop run in between, as a nested
/// drain runs one while the first loop closes a connection, leaves them.
#[test]
fn a_close_loop_leaves_the_ended_outputs_of_another_close_list() {
    with_runtime(128, |runtime, _| {
        let pending = ConnectionGeneration::new(1_000_001);
        runtime.sink_output_ended.push(pending);
        runtime
            .inline_closes(
                vec![(ConnectionGeneration::new(1_000_000), "protocol_error")],
                Vec::new(),
            )
            .unwrap();
        assert_eq!(runtime.sink_output_ended, vec![pending]);
    });
}
