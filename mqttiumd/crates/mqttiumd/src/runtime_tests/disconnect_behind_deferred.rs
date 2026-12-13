//! A normal DISCONNECT read behind a publication that waits for a slot of
//! the receive window, and the end of the peer's stream right after it:
//! the DISCONNECT is the client's decision to close, read before the end,
//! and keeps its own facts. The Will is discarded, and an MQTT 5
//! DISCONNECT's Session Expiry Interval applies.
use super::*;
use std::net::Shutdown;

const WILL_TOPIC: &[u8] = b"behind/will";

/// How the peer's stream ends right after its DISCONNECT.
#[derive(Clone, Copy)]
enum End {
    /// A FIN: the transport stays open for output (`Incoming::InputEnded`).
    Fin,
    /// A reset once the core has kept the DISCONNECT behind the waiting
    /// publication: the transport fails.
    Reset,
}

/// A connected MQTT 5 session subscribed to the Will topic at QoS 0.
fn watcher(runtime: &mut Runtime<'_>) -> TcpStream {
    let (generation, mut client) = peer(runtime);
    runtime
        .connect(generation, connect_packet(b"behind-watcher"))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, WILL_TOPIC.len() as u8];
    subscribe.extend_from_slice(WILL_TOPIC);
    subscribe.push(0);
    runtime.packet(generation, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    client
}

fn will() -> Option<mqttiumd_contract::will::WillSpec> {
    Some(mqttiumd_contract::will::WillSpec {
        retain: false,
        topic: SharedBytes::copy_from(WILL_TOPIC, 1024).unwrap(),
        payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
    })
}

/// A PUBLISH packet on the wire: topic `t`, `qos`, identifier `id`.
fn wire_publish(qos: u8, id: u16, v5: bool) -> Vec<u8> {
    let mut body = vec![0, 1, b't'];
    body.extend_from_slice(&id.to_be_bytes());
    if v5 {
        body.push(0);
    }
    body.push(b'v');
    let mut packet = vec![0x30 | (qos << 1), body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

/// The code the close of `generation` recorded.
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

/// Ends the client's stream as `end` says.
fn end_stream(client: TcpStream, end: End) {
    match end {
        End::Fin => client.shutdown(Shutdown::Write).unwrap(),
        End::Reset => {
            let socket = socket2::Socket::from(client);
            socket.set_linger(Some(Duration::ZERO)).unwrap();
            drop(socket);
        }
    }
}

/// Serves the runtime for `budget` and returns the first frame `client`
/// reads meanwhile, if any.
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
            Ok(0) => panic!("the watcher's connection closed"),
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
        thread::sleep(Duration::from_millis(1));
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    frame
}

/// Writes `burst`, which ends with a DISCONNECT, and waits until the
/// transport of `generation` has queued all of it for the core. Before a
/// reset the core reads it first, the DISCONNECT kept behind the waiting
/// publication; a FIN comes with the packets unread. Then ends the stream
/// as `end` says and waits until the transport has met the end.
fn burst_then_end(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    mut client: TcpStream,
    burst: &[u8],
    end: End,
) {
    client.write_all(burst).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&generation].io.queued_for_core().0.last() != Some(&0xe0) {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never read the DISCONNECT: {:02x?}",
            runtime.peers[&generation].io.queued_for_core().0
        );
        thread::sleep(Duration::from_millis(1));
    }
    if matches!(end, End::Reset) {
        let parked = |runtime: &Runtime<'_>| {
            runtime.peers[&generation]
                .cold
                .as_deref()
                .is_some_and(|cold| cold.behind.iter().any(|(first, ..)| *first == 0xe0))
        };
        while !parked(runtime) {
            assert!(
                Instant::now() < deadline,
                "set-up: the DISCONNECT was not kept behind the waiting publication"
            );
            runtime.connections().unwrap();
        }
    }
    end_stream(client, end);
    let io = &runtime.peers[&generation].io;
    while !io.queued_for_core().2 {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never met the end"
        );
        thread::sleep(Duration::from_millis(1));
    }
    if matches!(end, End::Fin) {
        assert_eq!(
            io.queued_for_core().0.last(),
            Some(&0xe0),
            "set-up: the DISCONNECT was lost with the end"
        );
    }
}

/// MQTT 3.1.1: the window of eight QoS 2 exchanges is full, a ninth
/// publication waits for a slot, and the DISCONNECT and the end follow it
/// in one burst.
fn mqtt311_disconnect_behind_a_waiting_publication(end: End) {
    with_runtime(128, |runtime, directory| {
        let mut watcher = watcher(runtime);
        let (source, mut client) = peer(runtime);
        runtime
            .connect(
                source,
                codec::Connect {
                    version: codec::Version::V311,
                    keep_alive: 0,
                    will: will(),
                    ..connect_packet(b"behind-311")
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        let window = crate::receiving::MAXIMUM as u16;
        for id in 1..=window {
            runtime
                .packet(source, 0x34, vec![0, 1, b't', 0, id as u8, b'v'])
                .unwrap();
        }
        for id in 1..=window {
            assert_eq!(
                served_frame(runtime, &mut client),
                (0x50, id.to_be_bytes().to_vec())
            );
        }
        let mut burst = wire_publish(2, window + 1, false);
        burst.extend_from_slice(&[0xe0, 0]);
        burst_then_end(runtime, source, client, &burst, end);
        until(runtime, |r| !r.peers.contains_key(&source));
        assert_eq!(
            close_code(directory, source).as_deref(),
            Some("client_disconnect")
        );
        let published = frame_within(runtime, &mut watcher, Duration::from_secs(1));
        assert!(
            published.is_none(),
            "the Will was published after a normal DISCONNECT: {published:?}"
        );
    });
}

#[test]
fn a_3_1_1_disconnect_behind_a_waiting_publication_and_a_fin_discards_the_will() {
    mqtt311_disconnect_behind_a_waiting_publication(End::Fin);
}

#[test]
fn a_3_1_1_disconnect_behind_a_waiting_publication_and_a_reset_discards_the_will() {
    mqtt311_disconnect_behind_a_waiting_publication(End::Reset);
}

/// MQTT 5: seven QoS 2 exchanges and a QoS 1 PUBACK the client has read
/// before its transport published the progress; an eighth identifier waits
/// for that progress, and the DISCONNECT 0x00 with a Session Expiry
/// Interval of zero and the end follow it in one burst. The Will is
/// discarded and the session ends with the connection.
fn mqtt5_disconnect_behind_a_waiting_publication(end: End) {
    with_runtime(128, |runtime, directory| {
        let mut watcher = watcher(runtime);
        let persistent = || codec::Connect {
            keep_alive: 0,
            expiry: SessionExpiry::After(60),
            ..connect_packet(b"behind-5")
        };
        let (source, mut client) = peer(runtime);
        runtime
            .connect(
                source,
                codec::Connect {
                    will: will(),
                    ..persistent()
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        let session = runtime.peers[&source].session.unwrap();
        for id in 1..=7 {
            runtime.packet(source, 0x34, publish_body(id)).unwrap();
            until(runtime, |r| {
                r.owner
                    .exchange(session, InboundPacketId::new(id).unwrap())
                    .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
            });
            assert_eq!(read_frame(&mut client), (0x50, id.to_be_bytes().to_vec()));
        }
        until(runtime, |r| r.frames.is_empty());
        runtime.peers[&source].io.pause_wire_progress(true);
        runtime.packet(source, 0x32, publish_body(8)).unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(8)));
        let mut burst = wire_publish(1, 9, true);
        // DISCONNECT 0x00, Session Expiry Interval 0.
        burst.extend_from_slice(&[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 0]);
        burst_then_end(runtime, source, client, &burst, end);
        until(runtime, |r| !r.peers.contains_key(&source));
        assert_eq!(
            close_code(directory, source).as_deref(),
            Some("client_disconnect")
        );
        let published = frame_within(runtime, &mut watcher, Duration::from_secs(1));
        assert!(
            published.is_none(),
            "the Will was published after a normal DISCONNECT: {published:?}"
        );
        let (resumed, mut client) = peer(runtime);
        runtime.connect(resumed, persistent()).unwrap();
        let (kind, body) = served_frame(runtime, &mut client);
        assert_eq!(
            (kind, &body[..2]),
            (0x20, &[0, 0][..]),
            "the DISCONNECT's Session Expiry Interval of zero was lost"
        );
    });
}

#[test]
fn an_mqtt5_disconnect_behind_a_waiting_publication_and_a_fin_keeps_its_facts() {
    mqtt5_disconnect_behind_a_waiting_publication(End::Fin);
}

#[test]
fn an_mqtt5_disconnect_behind_a_waiting_publication_and_a_reset_keeps_its_facts() {
    mqtt5_disconnect_behind_a_waiting_publication(End::Reset);
}
