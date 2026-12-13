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
    /// A reset before the core has read any of the burst: the transport
    /// fails with the burst decoded and queued for the core.
    ResetUnread,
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
        End::Reset | End::ResetUnread => {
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

/// Writes `burst`, whose last packet begins with `last`, and waits until the
/// transport of `generation` has queued all of it for the core. Before a
/// reset the core reads it first, the DISCONNECT kept behind the waiting
/// publication; a FIN and an unread reset come with the packets unread. Then ends the stream
/// as `end` says and waits until the transport has met the end.
fn burst_then_end(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    mut client: TcpStream,
    burst: &[u8],
    last: u8,
    end: End,
) {
    client.write_all(burst).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&generation].io.queued_for_core().0.last() != Some(&last) {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never read the last packet: {:02x?}",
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
    if matches!(end, End::Fin | End::ResetUnread) {
        assert_eq!(
            io.queued_for_core().0.last(),
            Some(&last),
            "set-up: the last packet was lost with the end"
        );
    }
}

/// The client's state before its burst.
#[derive(Clone, Copy)]
enum Setup {
    /// MQTT 3.1.1, the window full of eight QoS 2 exchanges: the burst's
    /// first packet, a ninth QoS 2 publication, waits for a slot.
    Legacy,
    /// MQTT 5, seven QoS 2 exchanges and a QoS 1 PUBACK the client has read
    /// before its transport published the progress: the burst's first
    /// packet, a QoS 1 publication of identifier 9, waits for that progress.
    PendingTerminal,
    /// MQTT 5, the window full of eight QoS 2 exchanges whose PUBRECs are
    /// written: the burst's first packet, a QoS 1 publication of identifier
    /// 9, exceeds the Receive Maximum.
    Exceeding,
    /// `PendingTerminal` with a Session Expiry Interval of zero.
    PendingTerminalEnding,
}

/// The persistent MQTT 5 CONNECT of `behind-5`, Session Expiry 60 s.
fn persistent_5() -> codec::Connect {
    codec::Connect {
        keep_alive: 0,
        expiry: SessionExpiry::After(60),
        ..connect_packet(b"behind-5")
    }
}

/// How the connection of a burst ended: its close code, and the Will the
/// watcher received within a second, if any.
struct Outcome {
    session: SessionId,
    code: Option<String>,
    will: Option<(u8, Vec<u8>)>,
    watcher: TcpStream,
}

/// Connects a client with a Will as `setup` says, then sends one burst:
/// the waiting (or exceeding) publication, `between`, `last`, and ends
/// its stream as `end` says. Serves the runtime until the connection is
/// closed.
fn burst_after(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    setup: Setup,
    between: &[u8],
    last: &[u8],
    end: End,
) -> Outcome {
    let mut watcher = watcher(runtime);
    let (source, mut client) = peer(runtime);
    let v5 = !matches!(setup, Setup::Legacy);
    let connect = if v5 {
        let expiry = match setup {
            Setup::PendingTerminalEnding => SessionExpiry::OnDisconnect,
            _ => SessionExpiry::After(60),
        };
        codec::Connect {
            will: will(),
            expiry,
            ..persistent_5()
        }
    } else {
        codec::Connect {
            version: codec::Version::V311,
            keep_alive: 0,
            will: will(),
            ..connect_packet(b"behind-311")
        }
    };
    runtime.connect(source, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    let session = runtime.peers[&source].session.unwrap();
    let qos2 = match setup {
        Setup::PendingTerminal | Setup::PendingTerminalEnding => 7,
        _ => crate::receiving::MAXIMUM as u16,
    };
    for id in 1..=qos2 {
        let body = if v5 {
            publish_body(id)
        } else {
            vec![0, 1, b't', 0, id as u8, b'v']
        };
        runtime.packet(source, 0x34, body).unwrap();
        until(runtime, |r| {
            r.owner
                .exchange(session, InboundPacketId::new(id).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
        });
        assert_eq!(
            served_frame(runtime, &mut client),
            (0x50, id.to_be_bytes().to_vec())
        );
    }
    until(runtime, |r| r.frames.is_empty());
    let mut burst = match setup {
        Setup::Legacy => wire_publish(2, qos2 + 1, false),
        Setup::PendingTerminal | Setup::PendingTerminalEnding => {
            runtime.peers[&source].io.pause_wire_progress(true);
            runtime.packet(source, 0x32, publish_body(8)).unwrap();
            until(runtime, |r| {
                r.frames.values().any(|p| p.kind == FrameKind::Puback)
            });
            assert_eq!(read_frame(&mut client), (0x40, unmatched(8)));
            wire_publish(1, 9, true)
        }
        Setup::Exceeding => wire_publish(1, 9, true),
    };
    burst.extend_from_slice(between);
    burst.extend_from_slice(last);
    burst_then_end(runtime, source, client, &burst, last[0], end);
    until(runtime, |r| !r.peers.contains_key(&source));
    let will = frame_within(runtime, &mut watcher, Duration::from_secs(1));
    Outcome {
        session,
        code: close_code(directory, source),
        will,
        watcher,
    }
}

/// A normal DISCONNECT ends the burst: the close is the client's and the
/// Will is discarded.
fn normal_disconnect(setup: Setup, last: &[u8], end: End) {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(runtime, directory, setup, &[], last, end);
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(
            outcome.will.is_none(),
            "the Will was published after a normal DISCONNECT: {:?}",
            outcome.will
        );
        if matches!(setup, Setup::PendingTerminal) {
            let (resumed, mut client) = peer(runtime);
            runtime.connect(resumed, persistent_5()).unwrap();
            let (kind, body) = served_frame(runtime, &mut client);
            assert_eq!(
                (kind, &body[..2]),
                (0x20, &[0, 0][..]),
                "the DISCONNECT's Session Expiry Interval of zero was lost"
            );
        }
    });
}

/// The close of a burst is decided by `code` and the Will is published.
fn will_published(setup: Setup, between: &[u8], last: &[u8], end: End, code: &str) {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(runtime, directory, setup, between, last, end);
        assert_eq!(outcome.code.as_deref(), Some(code));
        // A machine busy with other work may take longer than the second.
        let (first, body) = outcome
            .will
            .or_else(|| frame_within(runtime, &mut outcome.watcher, PATIENCE))
            .expect("the Will was not published");
        assert_eq!(first >> 4, 3);
        assert_eq!(&body[2..2 + WILL_TOPIC.len()], WILL_TOPIC);
    });
}

/// DISCONNECT 0x00, Session Expiry Interval 0.
const DISCONNECT_5: &[u8] = &[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 0];
/// MQTT 3.1.1 DISCONNECT.
const DISCONNECT_311: &[u8] = &[0xe0, 0];
/// A PINGREQ with a payload: a malformed packet.
const MALFORMED_PINGREQ: &[u8] = &[0xc0, 1, 0];

#[test]
fn a_3_1_1_disconnect_behind_a_waiting_publication_and_a_fin_discards_the_will() {
    normal_disconnect(Setup::Legacy, DISCONNECT_311, End::Fin);
}

#[test]
fn a_3_1_1_disconnect_behind_a_waiting_publication_and_a_reset_discards_the_will() {
    normal_disconnect(Setup::Legacy, DISCONNECT_311, End::Reset);
}

#[test]
fn an_mqtt5_disconnect_behind_a_waiting_publication_and_a_fin_keeps_its_facts() {
    normal_disconnect(Setup::PendingTerminal, DISCONNECT_5, End::Fin);
}

#[test]
fn an_mqtt5_disconnect_behind_a_waiting_publication_and_a_reset_keeps_its_facts() {
    normal_disconnect(Setup::PendingTerminal, DISCONNECT_5, End::Reset);
}

/// The transport fails with the burst decoded and none of it read by the
/// core: the DISCONNECT the transport received decides the close.
#[test]
fn a_3_1_1_disconnect_decoded_before_a_reset_discards_the_will() {
    normal_disconnect(Setup::Legacy, DISCONNECT_311, End::ResetUnread);
}

#[test]
fn an_mqtt5_disconnect_decoded_before_a_reset_keeps_its_facts() {
    normal_disconnect(Setup::PendingTerminal, DISCONNECT_5, End::ResetUnread);
}

/// A malformed packet received before the DISCONNECT ends the connection
/// first: the close is the refusal's and the Will is published, whether
/// the end is a FIN or a failure of the transport.
#[test]
fn a_malformed_packet_before_the_disconnect_publishes_the_will() {
    will_published(
        Setup::Legacy,
        MALFORMED_PINGREQ,
        DISCONNECT_311,
        End::Fin,
        "packet_refused",
    );
}

#[test]
fn a_malformed_packet_decoded_before_a_reset_publishes_the_will() {
    will_published(
        Setup::Legacy,
        MALFORMED_PINGREQ,
        DISCONNECT_311,
        End::ResetUnread,
        "packet_refused",
    );
}

/// A second CONNECT received before the DISCONNECT ends the connection
/// first.
#[test]
fn a_second_connect_before_the_disconnect_publishes_the_will() {
    let mut connect = vec![0x10, 12, 0, 4, b'M', b'Q', b'T', b'T', 4, 0x02, 0, 0, 0, 0];
    connect[1] = (connect.len() - 2) as u8;
    will_published(
        Setup::Legacy,
        &connect,
        DISCONNECT_311,
        End::Fin,
        "second_connect",
    );
}

/// An MQTT 5 publication beyond the Receive Maximum, decoded before the
/// DISCONNECT and before the transport failed, ends the connection first.
#[test]
fn a_publication_beyond_the_receive_maximum_decoded_before_a_reset_publishes_the_will() {
    will_published(
        Setup::Exceeding,
        &[],
        DISCONNECT_5,
        End::ResetUnread,
        "receive_maximum",
    );
}

/// A DISCONNECT with Reason Code 0x04 (Disconnect with Will Message)
/// decides the close with its facts: the Will is published.
#[test]
fn a_disconnect_with_will_decoded_before_a_reset_publishes_the_will() {
    will_published(
        Setup::PendingTerminal,
        &[],
        &[0xe0, 2, 0x04, 0],
        End::ResetUnread,
        "client_disconnect",
    );
}

/// Without a DISCONNECT in what the transport decoded, its failure decides
/// the close as before.
#[test]
fn a_reset_without_a_disconnect_publishes_the_will() {
    with_runtime(128, |runtime, directory| {
        // A PINGREQ stands last, where the burst's end is checked.
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            &[],
            &[0xc0, 0],
            End::ResetUnread,
        );
        assert_ne!(outcome.code.as_deref(), Some("client_disconnect"));
        let will = outcome
            .will
            .or_else(|| frame_within(runtime, &mut outcome.watcher, PATIENCE));
        assert!(will.is_some(), "the Will was not published");
    });
}

/// A DISCONNECT that sets a Session Expiry Interval where the CONNECT's
/// was zero is a protocol error, as on the ordinary path: the close is a
/// refusal and the Will is published.
#[test]
fn a_disconnect_raising_a_zero_expiry_decoded_before_a_reset_publishes_the_will() {
    will_published(
        Setup::PendingTerminalEnding,
        &[],
        &[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 60],
        End::ResetUnread,
        "packet_refused",
    );
}

/// A PUBREL of an exchange already owned, read in the prefix behind the
/// waiting publication (after a PUBLISH of its identifier), is not
/// applied: the exchange stays awaiting it. The session resumes, the
/// client sends the PUBREL again, and the exchange completes once.
#[test]
fn a_pubrel_in_the_prefix_leaves_its_exchange_to_complete_on_resume() {
    with_runtime(128, |runtime, directory| {
        let mut between = vec![0x3c, 6, 0, 1, b't', 0, 1, b'v'];
        between.extend_from_slice(&[0x62, 2, 0, 1]);
        let outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            &between,
            DISCONNECT_311,
            End::Fin,
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(outcome.will.is_none(), "{:?}", outcome.will);
        let one = InboundPacketId::new(1).unwrap();
        assert!(
            runtime
                .owner
                .exchange(outcome.session, one)
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
            "the PUBREL in the prefix was applied"
        );
        let (resumed, mut client) = peer(runtime);
        runtime
            .connect(
                resumed,
                codec::Connect {
                    version: codec::Version::V311,
                    keep_alive: 0,
                    ..connect_packet(b"behind-311")
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![1, 0]));
        runtime.packet(resumed, 0x62, vec![0, 1]).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x70, vec![0, 1]));
        until(runtime, |r| {
            r.owner.exchange(outcome.session, one).is_none()
        });
    });
}
