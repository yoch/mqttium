//! An ended output lane is a failure of the transport (record 0076): the
//! transport decoded the client's normal DISCONNECT, then failed; before
//! the core reads that DISCONNECT, a delivery to the client by the
//! coordinator's sink meets the ended output. The close follows what the
//! transport decoded: it is the client's, and the Will is not published.
use super::*;

const WILL_TOPIC: &[u8] = b"ended/will";

/// Connects an MQTT 5 session subscribed to `topic` at QoS `qos`. A read of
/// `client` waits a little only.
fn subscribe(
    runtime: &mut Runtime<'_>,
    (generation, client): (ConnectionGeneration, &mut impl Read),
    connect: codec::Connect,
    topic: &[u8],
    qos: u8,
) {
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(client).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, topic.len() as u8];
    subscribe.extend_from_slice(topic);
    subscribe.push(qos);
    runtime.packet(generation, 0x82, subscribe).unwrap();
    let deadline = Instant::now() + PATIENCE;
    let (first, _) = loop {
        match try_read_frame(client) {
            Ok(frame) => break frame,
            Err(error) => assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) && Instant::now() < deadline,
                "no SUBACK: {error:?}"
            ),
        }
        pump(runtime);
    };
    assert_eq!(first, 0x90);
}

/// The close code `generation` recorded.
fn close_code(directory: &Path, generation: ConnectionGeneration) -> Option<String> {
    let events = super::journal_file_text(directory.join("events.jsonl"));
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

/// The DISCONNECT of `victim`, then a reset of its `stream`, decoded and ended
/// by its transport; then `meet` makes something meet the ended output before
/// the core reads the client's transport.
fn ended_output<C: Read + Write>(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    (victim, mut client): (ConnectionGeneration, C),
    stream: impl Fn(&C) -> &TcpStream,
    meet: impl Fn(&mut Runtime<'_>, ConnectionGeneration, ConnectionGeneration),
) {
    let brief = Some(Duration::from_millis(20));
    let (watching, mut watcher) = peer(runtime);
    watcher.set_read_timeout(brief).unwrap();
    stream(&client).set_read_timeout(brief).unwrap();
    subscribe(
        runtime,
        (watching, &mut watcher),
        connect_packet(b"ended-watcher"),
        WILL_TOPIC,
        0,
    );
    subscribe(
        runtime,
        (victim, &mut client),
        codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(WILL_TOPIC, 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
                properties: Default::default(),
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
    socket2::SockRef::from(stream(&client))
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client);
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
        let victim = peer(runtime);
        ended_output(
            runtime,
            directory,
            victim,
            |client| client,
            coordinator_delivery,
        );
    });
    with_runtime(128, |runtime, directory| {
        let victim = tls_test_peer(runtime, directory);
        ended_output(
            runtime,
            directory,
            victim,
            |client| &client.sock,
            coordinator_delivery,
        );
    });
}

/// A TLS client sends its CONNECT and a SUBSCRIBE, then resets before its
/// CONNACK left: the CONNACK meets the ended output. The connection closes for
/// what its transport tells, at once, and holds no frame of another client,
/// which has its PINGRESP.
#[test]
fn a_tls_client_gone_before_its_connack_keeps_no_other_client_waiting() {
    with_runtime(128, |runtime, directory| {
        let (stays, mut quiet) = peer(runtime);
        runtime.connect(stays, connect_packet(b"stays")).unwrap();
        assert_eq!(served_frame(runtime, &mut quiet).0, 0x20);
        let (gone, mut client) = tls_test_peer(runtime, directory);
        let mut sent = connect_v311(b"leaves", true);
        sent.extend([0x82, 6, 0, 1, 0, 1, b's', 1]);
        client.write_all(&sent).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&gone].io.queued_for_core().0.last() != Some(&0x82) {
            assert!(
                Instant::now() < deadline,
                "set-up: the SUBSCRIBE was not read"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let socket = socket2::Socket::from(client.into_parts().1);
        socket.set_linger(Some(Duration::ZERO)).unwrap();
        drop(socket);
        while !runtime.peers[&gone].io.is_finished() {
            assert!(
                Instant::now() < deadline,
                "set-up: the transport did not fail"
            );
            thread::sleep(Duration::from_millis(1));
        }
        // The session of the CONNECT is open: its CONNACK has met the output.
        until(runtime, |r| {
            r.peers
                .get(&gone)
                .is_none_or(|peer| peer.session.is_some() && r.session_requests.is_empty())
        });
        pump(runtime);
        quiet.write_all(&[0xc0, 0]).unwrap();
        assert_eq!(served_frame(runtime, &mut quiet).0, 0xd0);
        until(runtime, |r| !r.peers.contains_key(&gone));
        assert_eq!(
            close_code(directory, gone).as_deref(),
            Some("tls_read_io"),
            "the connection waited for something else than its transport"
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
        runtime.handed.output_ended.push(pending);
        runtime
            .dispatched_closes(
                vec![(ConnectionGeneration::new(1_000_000), "protocol_error")],
                Vec::new(),
            )
            .unwrap();
        assert_eq!(runtime.handed.output_ended, vec![pending]);
    });
}
