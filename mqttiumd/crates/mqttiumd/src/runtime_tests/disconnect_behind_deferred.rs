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
    /// A FIN, the waiting publication read by the core in a visit of its
    /// own before the rest of the burst arrives: the rest is read by the
    /// visit of a connection that already waits (the other reading loop).
    FinAfterWaiting,
    /// No end: the client keeps its connection open.
    Open,
    /// No end, the waiting publication read by the core in a visit of its
    /// own before the rest of the burst arrives (the other reading loop).
    OpenAfterWaiting,
    /// No end, and the progress of the pending PUBACK is published once
    /// the burst is queued: the burst is read the ordinary way.
    OpenWithProgress,
    /// No end, and the progress of the pending PUBACK is published once
    /// the close is decided: what the close writes reaches the client.
    OpenProgressAtClose,
    /// A FIN, and the progress of the pending PUBACK published once the
    /// close is decided: what the close writes reaches the client.
    FinProgressAtClose,
    /// No end; once the burst's last packet is kept behind the waiting
    /// publication (or at once, for `Own::ShutdownUnread`), the broker
    /// closes the connection for a reason of its own.
    OpenThen(Own),
}

/// A close the broker decides for a reason of its own (`Runtime::close_decided`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Own {
    /// The stop of the broker.
    Shutdown,
    /// The stop of the broker before the core has read any of the burst.
    ShutdownUnread,
    /// The stop of the broker once the PUBCOMP of an applied PUBREL is
    /// queued: a second answer that may free a slot.
    ShutdownAfterRelease,
    /// A second CONNECT with the client's identifier.
    Takeover,
    /// A delivery over the client's maximum packet size, through the
    /// sink's close list.
    SinkOversized,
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
        qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(WILL_TOPIC, 1024).unwrap(),
        payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
        properties: Default::default(),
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

/// Ends the client's stream as `end` says.
fn end_stream(client: TcpStream, end: End) {
    match end {
        End::Fin | End::FinAfterWaiting | End::FinProgressAtClose => {
            client.shutdown(Shutdown::Write).unwrap()
        }
        End::Open
        | End::OpenAfterWaiting
        | End::OpenWithProgress
        | End::OpenProgressAtClose
        | End::OpenThen(_) => {
            unreachable!("no end")
        }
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
) -> Option<TcpStream> {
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
    if matches!(
        end,
        End::Open
            | End::OpenAfterWaiting
            | End::OpenWithProgress
            | End::OpenProgressAtClose
            | End::OpenThen(_)
    ) {
        if matches!(end, End::OpenWithProgress) {
            runtime.peers[&generation].io.pause_wire_progress(false);
        }
        return Some(client);
    }
    let kept = match end {
        End::Fin | End::FinAfterWaiting | End::FinProgressAtClose => {
            client.shutdown(Shutdown::Write).unwrap();
            Some(client)
        }
        _ => {
            end_stream(client, end);
            None
        }
    };
    let io = &runtime.peers[&generation].io;
    while !io.queued_for_core().2 {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never met the end"
        );
        thread::sleep(Duration::from_millis(1));
    }
    if matches!(end, End::Fin | End::FinProgressAtClose | End::ResetUnread) {
        assert_eq!(
            io.queued_for_core().0.last(),
            Some(&last),
            "set-up: the last packet was lost with the end"
        );
    }
    kept
}

/// The client's state before its burst.
#[derive(Clone, Copy)]
enum Setup {
    /// MQTT 3.1.1, the window full of QoS 2 exchanges: the burst's first
    /// packet, one more QoS 2 publication, waits for a slot.
    Legacy,
    /// MQTT 5, all places but one with a QoS 2 exchange, and a QoS 1 PUBACK the
    /// client has read before its transport published the progress: the burst's
    /// first packet, the QoS 1 publication `OVER`, waits for that progress.
    PendingTerminal,
    /// `PendingTerminal`, `OVER` at QoS 2: once it has the place, every place
    /// waits for a PUBREL.
    PendingTerminalQos2,
    /// MQTT 5, the window full of QoS 2 exchanges whose PUBRECs are written:
    /// the burst's first packet, the QoS 1 publication `OVER`, exceeds the
    /// Receive Maximum.
    Exceeding,
    /// `PendingTerminal` with a Session Expiry Interval of zero.
    PendingTerminalEnding,
    /// `Legacy`, the session first subscribed to `x` at QoS 1.
    LegacySubscribed,
    /// `Legacy` with a Keep Alive of 3 s.
    LegacyKeepAlive,
    /// `PendingTerminalQos2`, the client taking packets of 64 bytes at most.
    PendingTerminalSmall,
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
    /// The client's end of the connection, unless it reset it.
    client: Option<TcpStream>,
    /// The client of the second CONNECT of a take-over.
    successor: Option<TcpStream>,
    /// The subscriber of the burst's topic, when asked for.
    topic_watcher: Option<TcpStream>,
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
    burst_after_watching(runtime, directory, setup, between, last, end, false)
}

/// `burst_after`, with a subscriber of the burst's topic `t` connected
/// right before the burst when `watch_topic`: it receives a publication of
/// the burst only if one is admitted.
fn burst_after_watching(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    setup: Setup,
    between: &[u8],
    last: &[u8],
    end: End,
    watch_topic: bool,
) -> Outcome {
    let mut watcher = watcher(runtime);
    let (source, mut client) = peer(runtime);
    let v5 = !matches!(
        setup,
        Setup::Legacy | Setup::LegacySubscribed | Setup::LegacyKeepAlive
    );
    let connect = if v5 {
        let expiry = match setup {
            Setup::PendingTerminalEnding => SessionExpiry::OnDisconnect,
            _ => SessionExpiry::After(60),
        };
        let persistent = persistent_5();
        codec::Connect {
            will: will(),
            expiry,
            max_packet_size: match setup {
                Setup::PendingTerminalSmall => 64,
                _ => persistent.max_packet_size,
            },
            ..persistent
        }
    } else {
        codec::Connect {
            version: codec::Version::V311,
            keep_alive: if matches!(setup, Setup::LegacyKeepAlive) {
                3
            } else {
                0
            },
            will: will(),
            ..connect_packet(b"behind-311")
        }
    };
    let successor_connect = codec::Connect {
        will: None,
        ..connect.clone()
    };
    runtime.connect(source, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    let session = runtime.peers[&source].session.unwrap();
    if matches!(setup, Setup::LegacySubscribed) {
        runtime
            .packet(source, 0x82, vec![0, 1, 0, 1, b'x', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x90, vec![0, 1, 1]));
    }
    let qos2 = match setup {
        Setup::PendingTerminal
        | Setup::PendingTerminalQos2
        | Setup::PendingTerminalEnding
        | Setup::PendingTerminalSmall => LAST - 1,
        _ => LAST,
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
        Setup::Legacy | Setup::LegacySubscribed | Setup::LegacyKeepAlive => {
            wire_publish(2, qos2 + 1, false)
        }
        Setup::PendingTerminal
        | Setup::PendingTerminalQos2
        | Setup::PendingTerminalEnding
        | Setup::PendingTerminalSmall => {
            runtime.peers[&source].io.pause_wire_progress(true);
            // Retained, on a topic that nobody reads.
            let mut last = publish_body(LAST);
            last[2] = b'l';
            runtime.packet(source, 0x33, last).unwrap();
            until(runtime, |r| {
                r.frames.values().any(|p| p.kind == FrameKind::Puback)
            });
            assert_eq!(read_frame(&mut client), (0x40, unmatched(LAST)));
            wire_publish(
                1 + u8::from(matches!(
                    setup,
                    Setup::PendingTerminalQos2 | Setup::PendingTerminalSmall
                )),
                OVER,
                true,
            )
        }
        Setup::Exceeding => wire_publish(1, OVER, true),
    };
    let topic_watcher = watch_topic.then(|| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"behind-topic-watcher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        client
    });
    let end = if matches!(end, End::FinAfterWaiting | End::OpenAfterWaiting) {
        client.write_all(&burst).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&source].deferred_publish().is_none() {
            assert!(
                Instant::now() < deadline,
                "set-up: the publication never waited"
            );
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        burst.clear();
        if matches!(end, End::FinAfterWaiting) {
            End::Fin
        } else {
            End::Open
        }
    } else {
        end
    };
    burst.extend_from_slice(between);
    burst.extend_from_slice(last);
    let client = burst_then_end(runtime, source, client, &burst, last[0], end);
    if matches!(end, End::OpenProgressAtClose | End::FinProgressAtClose) {
        let deadline = Instant::now() + PATIENCE;
        while runtime
            .peers
            .get(&source)
            .is_some_and(|peer| peer.closing().is_none())
        {
            assert!(Instant::now() < deadline, "the close was not decided");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        if let Some(peer) = runtime.peers.get(&source) {
            peer.io.pause_wire_progress(false);
        }
    }
    let mut successor = None;
    let mut stopped = false;
    if let End::OpenThen(own) = end {
        if own != Own::ShutdownUnread {
            let parked = |runtime: &Runtime<'_>| {
                runtime.peers[&source].cold.as_deref().is_some_and(|cold| {
                    cold.behind
                        .iter()
                        .next_back()
                        .is_some_and(|(first, ..)| *first == last[0])
                })
            };
            let deadline = Instant::now() + PATIENCE;
            while !parked(runtime) {
                assert!(
                    Instant::now() < deadline,
                    "set-up: the burst's last packet was not kept behind"
                );
                runtime.connections().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
        }
        if own == Own::ShutdownAfterRelease {
            until(runtime, |r| {
                r.frames
                    .values()
                    .any(|frame| frame.kind == FrameKind::Pubcomp && frame.packet_id == Some(1))
            });
        }
        match own {
            Own::Shutdown | Own::ShutdownUnread | Own::ShutdownAfterRelease => {
                runtime.shutdown_within(PATIENCE).unwrap();
                stopped = true;
            }
            Own::Takeover => {
                let (next, next_client) = peer(runtime);
                runtime.connect(next, successor_connect).unwrap();
                successor = Some(next_client);
            }
            Own::SinkOversized => {
                runtime
                    .dispatched_closes(vec![(source, "outgoing_packet_limit")], Vec::new())
                    .unwrap();
            }
        }
    }
    if !stopped {
        until(runtime, |r| !r.peers.contains_key(&source));
    }
    // The stop closes the watcher too.
    let will = if stopped {
        None
    } else {
        frame_within(runtime, &mut watcher, Duration::from_secs(1))
    };
    Outcome {
        successor,
        client,
        topic_watcher,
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
/// A SUBSCRIBE of one byte: a malformed packet, which waits behind.
const MALFORMED_SUBSCRIBE: &[u8] = &[0x82, 1, 0];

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
        MALFORMED_SUBSCRIBE,
        DISCONNECT_311,
        End::Fin,
        "packet_refused",
    );
}

#[test]
fn a_malformed_packet_decoded_before_a_reset_publishes_the_will() {
    will_published(
        Setup::Legacy,
        MALFORMED_SUBSCRIBE,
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

/// Publications at QoS 1 past the Receive Maximum, decoded with the
/// DISCONNECT behind them: each would have a place in its turn, so none of
/// them ends the connection before the client does.
#[test]
fn publications_at_qos_1_past_the_window_leave_the_close_to_the_disconnect() {
    let mut between = Vec::new();
    for id in OVER + 1..OVER + 4 {
        between.extend_from_slice(&wire_publish(1, id, true));
    }
    for end in [End::Fin, End::ResetUnread] {
        with_runtime(128, |runtime, directory| {
            let outcome = burst_after(
                runtime,
                directory,
                Setup::PendingTerminal,
                &between,
                DISCONNECT_5,
                end,
            );
            assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
            assert!(outcome.will.is_none(), "the Will was published");
        });
    }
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
/// waiting publication (after a PUBLISH of its identifier): applied when the
/// client ended its input, not when the transport failed, and then the
/// exchange stays awaiting it. The session resumes, the client sends the
/// PUBREL again, and is answered; the exchange completes once.
fn a_pubrel_in_the_prefix(end: End, applied: bool) {
    with_runtime(128, |runtime, directory| {
        let mut between = vec![0x3c, 6, 0, 1, b't', 0, 1, b'v'];
        between.extend_from_slice(&[0x62, 2, 0, 1]);
        let outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            &between,
            DISCONNECT_311,
            end,
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(outcome.will.is_none(), "{:?}", outcome.will);
        let one = InboundPacketId::new(1).unwrap();
        if applied {
            until(runtime, |r| {
                r.owner.exchange(outcome.session, one).is_none()
            });
        } else {
            assert!(
                runtime
                    .owner
                    .exchange(outcome.session, one)
                    .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
                "the PUBREL in the prefix was applied"
            );
        }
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

#[test]
fn a_pubrel_in_the_prefix_of_a_reset_leaves_its_exchange_to_complete_on_resume() {
    a_pubrel_in_the_prefix(End::Reset, false);
}

#[test]
fn a_pubrel_received_before_the_end_of_the_input_is_applied() {
    a_pubrel_in_the_prefix(End::Fin, true);
}

/// MQTT 3.1.1 PUBREL of identifier zero: a malformed packet.
const PUBREL_ZERO: &[u8] = &[0x62, 2, 0, 0];

/// A packet read after the DISCONNECT, even one allowed to pass the
/// waiting publication (a PUBREL of another identifier), does not overtake
/// it: the DISCONNECT came first and decides the close. Both reading
/// loops: the burst read whole, and the rest read once the publication
/// waits.
fn nothing_overtakes_the_disconnect(end: End) {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            DISCONNECT_311,
            PUBREL_ZERO,
            end,
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(
            outcome.will.is_none(),
            "a packet read after the DISCONNECT decided the close: {:?}",
            outcome.will
        );
    });
}

#[test]
fn a_pubrel_read_after_the_disconnect_does_not_overtake_it() {
    nothing_overtakes_the_disconnect(End::Fin);
}

#[test]
fn a_pubrel_read_after_the_disconnect_by_a_waiting_connection_does_not_overtake_it() {
    nothing_overtakes_the_disconnect(End::FinAfterWaiting);
}

/// A PUBREL read after a malformed packet kept behind the waiting
/// publication is not applied ahead of it: the malformed packet ends the
/// connection first, and the exchange of the PUBREL stays awaiting it.
fn nothing_overtakes_an_earlier_error(end: End) {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            MALFORMED_SUBSCRIBE,
            &[0x62, 2, 0, 1],
            end,
        );
        assert_eq!(outcome.code.as_deref(), Some("packet_refused"));
        assert!(
            runtime
                .owner
                .exchange(outcome.session, InboundPacketId::new(1).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
            "a PUBREL read after a malformed packet was applied"
        );
    });
}

#[test]
fn a_pubrel_read_after_a_malformed_packet_is_not_applied_ahead_of_it() {
    nothing_overtakes_an_earlier_error(End::Fin);
}

#[test]
fn a_pubrel_read_after_a_malformed_packet_by_a_waiting_connection_is_not_applied_ahead_of_it() {
    nothing_overtakes_an_earlier_error(End::FinAfterWaiting);
}

/// One answer that may free a slot excuses one publication over the
/// window, not two: with the PUBACK's progress pending, publications `OVER`
/// and the next exceed the MQTT 5 Receive Maximum.
#[test]
fn one_pending_release_excuses_one_publication_over_the_window() {
    will_published(
        Setup::PendingTerminalQos2,
        &wire_publish(1, OVER + 1, true),
        DISCONNECT_5,
        End::Fin,
        "receive_maximum",
    );
}

/// A packet held behind a CONNECT whose Open is pending is decoded with
/// the rest of the prefix: a malformed one, before the DISCONNECT, ends
/// the connection first. Once the Open completes, the session closes as a
/// loss and the Will is published.
#[test]
fn a_malformed_packet_held_behind_an_open_decides_the_close() {
    with_runtime(128, |runtime, directory| {
        let mut watcher = watcher(runtime);
        let (source, client) = peer(runtime);
        runtime
            .connect(
                source,
                codec::Connect {
                    version: codec::Version::V311,
                    keep_alive: 0,
                    will: will(),
                    ..connect_packet(b"behind-open")
                },
            )
            .unwrap();
        // The store's answer to the Open, taken from the writer and held.
        let opened = next_control_reply(runtime);
        let mut burst = MALFORMED_SUBSCRIBE.to_vec();
        burst.extend_from_slice(DISCONNECT_311);
        burst_then_end(runtime, source, client, &burst, 0xe0, End::ResetUnread);
        let deadline = Instant::now() + PATIENCE;
        while runtime
            .peers
            .get(&source)
            .is_some_and(|peer| peer.closing().is_none())
        {
            assert!(Instant::now() < deadline, "the close was not decided");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        runtime.apply_control_response(opened).unwrap();
        until(runtime, |r| !r.peers.contains_key(&source));
        assert_eq!(
            close_code(directory, source).as_deref(),
            Some("packet_refused")
        );
        let (first, body) =
            frame_within(runtime, &mut watcher, PATIENCE).expect("the Will was not published");
        assert_eq!(first >> 4, 3);
        assert_eq!(&body[2..2 + WILL_TOPIC.len()], WILL_TOPIC);
    });
}

/// An UNSUBSCRIBE decoded behind the waiting publication, before the
/// DISCONNECT. When the client ended its input it is applied: a later
/// publication to its topic has no receiver. When the transport failed it is
/// not, and the subscription remains: the publication is stored for the
/// session and delivered on resume.
fn an_unsubscribe_in_the_prefix(end: End, applied: bool) {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::LegacySubscribed,
            // Its identifier is free: the QoS 2 messages have the first ones.
            &[0xa2, 5, 0, 99, 0, 1, b'x'],
            DISCONNECT_311,
            end,
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"behind-publisher"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x20);
        runtime
            .packet(publisher, 0x33, vec![0, 1, b'x', 0, 1, 0, b'm'])
            .unwrap();
        let answer = served_frame(runtime, &mut publishing);
        if applied {
            assert_eq!(answer, (0x40, unmatched(1)));
            return;
        }
        assert_eq!(answer.0, 0x40);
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
        let (first, body) = served_frame(runtime, &mut client);
        assert_eq!(first & 0xf0, 0x30, "{first:02x} {body:02x?}");
        assert_eq!(&body[..3], &[0, 1, b'x']);
    });
}

#[test]
fn an_unsubscribe_in_the_prefix_of_a_reset_is_not_applied_and_the_subscription_remains() {
    an_unsubscribe_in_the_prefix(End::Reset, false);
}

#[test]
fn an_unsubscribe_received_before_the_end_of_the_input_is_applied() {
    an_unsubscribe_in_the_prefix(End::Fin, true);
}

/// MQTT 5 PUBREL of identifier 1.
const PUBREL_ONE: &[u8] = &[0x62, 2, 0, 1];

/// A PUBREL that cannot pass a packet kept behind the waiting publication
/// because that packet ends the connection makes it end now: a malformed
/// packet, then a valid PUBREL, the connection left open with no Keep
/// Alive. Without it nothing could free the window and the connection
/// would wait without end.
#[test]
fn a_pubrel_blocked_by_a_malformed_packet_ends_the_open_connection_now() {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            MALFORMED_SUBSCRIBE,
            &[0x62, 2, 0, 1],
            End::Open,
        );
        assert_eq!(outcome.code.as_deref(), Some("packet_refused"));
        assert!(
            runtime
                .owner
                .exchange(outcome.session, InboundPacketId::new(1).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
            "the PUBREL was applied"
        );
        let will = outcome
            .will
            .or_else(|| frame_within(runtime, &mut outcome.watcher, PATIENCE));
        assert!(will.is_some(), "the Will was not published");
    });
}

/// A publication kept behind the waiting one that already exceeds what
/// the MQTT 5 window can become (one release pending, publications
/// `OVER` and the next) ends the connection before a PUBREL read after it can free a slot.
#[test]
fn a_pubrel_does_not_overtake_a_publication_beyond_the_receive_maximum() {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminalQos2,
            &wire_publish(1, OVER + 1, true),
            PUBREL_ONE,
            End::Fin,
        );
        assert_eq!(outcome.code.as_deref(), Some("receive_maximum"));
        assert!(
            runtime
                .owner
                .exchange(outcome.session, InboundPacketId::new(1).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
            "the PUBREL overtook the violation"
        );
    });
}

/// The close code of the same burst, a DISCONNECT its last packet but one: read
/// in order (the PUBACK's progress published), and judged ahead (that progress
/// is pending, and a PINGREQ behind them would go before them). A FIN instead of
/// the PINGREQ, the progress still pending, waits for what came before it.
fn both_readings(between: &[u8]) -> (Option<String>, Option<String>) {
    both_readings_of(Setup::PendingTerminalQos2, between)
}

fn both_readings_of(setup: Setup, between: &[u8]) -> (Option<String>, Option<String>) {
    let read = |between: &[u8], last: &[u8], end: End| {
        let mut code = None;
        prefix::DECIDED.with(|decided| decided.set(0));
        with_runtime(128, |runtime, directory| {
            code = burst_after(runtime, directory, setup, between, last, end).code;
        });
        (code, prefix::DECIDED.with(std::cell::Cell::get))
    };
    let (ordinary, decided) = read(between, DISCONNECT_5, End::OpenWithProgress);
    assert_eq!(decided, 0, "read ahead of its turn");
    let (fin, _) = read(between, DISCONNECT_5, End::Fin);
    assert_eq!(fin, ordinary, "a FIN changes what the packets decide");
    let between = [between, DISCONNECT_5].concat();
    let (ahead, decided) = read(&between, &[0xc0, 0], End::OpenProgressAtClose);
    assert_ne!(decided, 0, "not read ahead of its turn");
    (ordinary, ahead)
}

/// Each packet that ends a connection by itself ends it with the same code in
/// its turn and ahead, and before the DISCONNECT behind it.
#[test]
fn each_packet_refused_is_refused_alike_in_both_readings() {
    for (packet, code) in [
        // A second CONNECT.
        (
            &[0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 0][..],
            "second_connect",
        ),
        // AUTH, never negotiated.
        (&[0xf0, 0], "packet_refused"),
        // A SUBSCRIBE without a filter.
        (&[0x82, 3, 0, 9, 0], "packet_refused"),
        // An empty topic without an alias.
        (&[0x30, 4, 0, 0, 0, 1], "packet_refused"),
    ] {
        let (ordinary, ahead) = both_readings(packet);
        assert_eq!(ordinary.as_deref(), Some(code), "{packet:02x?}");
        assert_eq!(ahead, ordinary, "{packet:02x?}");
    }
}

/// The one release (PUBACK `LAST`) admits publication `OVER` in its place: a
/// fresh publication reusing identifier `LAST` then needs a slot of its own, and
/// exceeds the window. The ordinary reading and the closing scan agree.
#[test]
fn a_reused_identifier_after_the_release_it_left_agrees_in_both_readings() {
    let (ordinary, scan) = both_readings(&wire_publish(1, LAST, true));
    assert_eq!(ordinary.as_deref(), Some("receive_maximum"));
    assert_eq!(
        scan, ordinary,
        "the judgement ahead departs from the window"
    );
}

/// A publication repeating the identifier of the waiting one takes no slot
/// more once that one is admitted. The ordinary reading and the closing
/// scan agree.
#[test]
fn a_repeated_identifier_agrees_in_both_readings() {
    let (ordinary, scan) = both_readings(&wire_publish(2, OVER, true));
    assert_eq!(
        scan, ordinary,
        "the judgement ahead departs from the window"
    );
}

/// A PUBLISH that does not decode (an empty topic) whose raw identifier is
/// 1, kept behind the waiting publication, then PUBREL 1, the connection
/// left open with no Keep Alive: the PUBREL may not pass the PUBLISH of
/// its identifier, and that PUBLISH ends the connection now. Both reading
/// loops.
fn a_pubrel_behind_a_malformed_publish_of_its_identifier(end: End) {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::Legacy,
            &[0x32, 4, 0, 0, 0, 1],
            &[0x62, 2, 0, 1],
            end,
        );
        assert_eq!(outcome.code.as_deref(), Some("packet_refused"));
        assert!(
            runtime
                .owner
                .exchange(outcome.session, InboundPacketId::new(1).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel),
            "the PUBREL was applied"
        );
        let will = outcome
            .will
            .or_else(|| frame_within(runtime, &mut outcome.watcher, PATIENCE));
        assert!(will.is_some(), "the Will was not published");
    });
}

#[test]
fn a_pubrel_behind_a_malformed_publish_of_its_identifier_ends_the_open_connection_now() {
    a_pubrel_behind_a_malformed_publish_of_its_identifier(End::Open);
}

#[test]
fn a_pubrel_behind_a_malformed_publish_of_its_identifier_read_by_a_waiting_connection_ends_it_now()
{
    a_pubrel_behind_a_malformed_publish_of_its_identifier(End::OpenAfterWaiting);
}

/// The frames the client reads until the broker ends the stream.
fn frames_to_end(client: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut frames = Vec::new();
    while let Ok(frame) = try_read_frame(client) {
        frames.push(frame);
    }
    frames
}

/// A PUBREL that ends the connection now on the decision of a packet kept
/// behind writes the refusal the ordinary reading writes for that packet,
/// the connection writable: the MQTT 5 DISCONNECT with its reason.
fn refused_with(between: &[u8], code: &str, refusal: Vec<u8>) {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminalQos2,
            between,
            PUBREL_ONE,
            End::OpenProgressAtClose,
        );
        assert_eq!(outcome.code.as_deref(), Some(code));
        let mut client = outcome.client.take().expect("the client's end");
        let frames = frames_to_end(&mut client);
        let expected = (refusal[0], refusal[2..].to_vec());
        assert!(
            frames.contains(&expected),
            "no refusal {expected:02x?} before the end: {frames:02x?}"
        );
    });
}

#[test]
fn a_pubrel_that_ends_the_connection_on_the_receive_maximum_writes_its_refusal() {
    refused_with(
        &wire_publish(1, OVER + 1, true),
        "receive_maximum",
        codec::disconnect_reason(0x93),
    );
}

#[test]
fn a_pubrel_that_ends_the_connection_on_a_malformed_packet_writes_its_refusal() {
    let reason = codec::decode_for(codec::Version::V5, 0x82, &[0], BOUNDS)
        .expect_err("a SUBSCRIBE of one byte does not decode")
        .reason_code();
    refused_with(
        MALFORMED_SUBSCRIBE,
        "packet_refused",
        codec::disconnect_reason(reason),
    );
}

/// No publication waiting behind the connection's refusal is admitted
/// after it: an early decision on a packet read after the waiting
/// publication writes its refusal and flushes; the answer the waiting
/// publication waits for is written during that flush, which frees its
/// slot. The subscriber of its topic receives nothing.
#[test]
fn a_waiting_publication_is_not_admitted_after_the_refusal_of_a_later_packet() {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after_watching(
            runtime,
            directory,
            Setup::PendingTerminalQos2,
            &wire_publish(1, OVER + 1, true),
            PUBREL_ONE,
            End::OpenProgressAtClose,
            true,
        );
        assert_eq!(outcome.code.as_deref(), Some("receive_maximum"));
        let mut topic_watcher = outcome.topic_watcher.take().unwrap();
        let published = frame_within(runtime, &mut topic_watcher, Duration::from_secs(1));
        assert!(
            published.is_none(),
            "a publication was admitted after the connection's refusal: {published:?}"
        );
    });
}

/// On a half-close the output still writes: the closing scan's decision
/// on a packet that does not decode writes the refusal the ordinary
/// reading writes for it, the MQTT 5 DISCONNECT with the decoder's reason.
#[test]
fn the_closing_scan_writes_the_refusal_of_its_decision_on_a_half_close() {
    let reason = codec::decode_for(codec::Version::V5, 0x82, &[0], BOUNDS)
        .expect_err("a SUBSCRIBE of one byte does not decode")
        .reason_code();
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminal,
            MALFORMED_SUBSCRIBE,
            DISCONNECT_5,
            End::FinProgressAtClose,
        );
        assert_eq!(outcome.code.as_deref(), Some("packet_refused"));
        let mut client = outcome.client.take().expect("the client's end");
        let frames = frames_to_end(&mut client);
        assert!(
            frames.contains(&(0xe0, vec![reason, 0])),
            "no refusal before the end: {frames:02x?}"
        );
    });
}

/// MQTT 3.1.1, the packets kept behind the waiting publication at their
/// bound, the first of them a packet that does not decode, and a held
/// packet that neither fits nor passes: the connection ends on the first
/// protocol error in reception order, not on the bound.
#[test]
fn a_full_lookahead_ends_on_the_first_protocol_error_it_holds() {
    with_runtime(128, |runtime, directory| {
        let (source, mut client) = peer(runtime);
        runtime
            .connect(
                source,
                codec::Connect {
                    version: codec::Version::V311,
                    keep_alive: 0,
                    ..connect_packet(b"behind-lookahead")
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        let window = crate::capacities::DEFAULT_INFLIGHT;
        for id in 1..=window + 1 {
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
        let waiting = runtime.peers.get_mut(&source).unwrap();
        assert!(waiting.deferred_publish().is_some());
        let observed = Ok(MessageTime { logical: 0 });
        waiting
            .keep_behind((0x82, vec![0].into(), observed))
            .unwrap();
        for _ in 1..BEHIND_PACKETS {
            waiting
                .keep_behind((0x30, vec![0, 1, b't'].into(), observed))
                .unwrap();
        }
        waiting.cold_mut().held_packet = Some((0x30, vec![0, 1, b't'].into(), observed));
        until(runtime, |r| !r.peers.contains_key(&source));
        assert_eq!(
            close_code(directory, source).as_deref(),
            Some("packet_refused")
        );
    });
}

/// MQTT 3.1.1 with a Will, the window full of exchanges waiting for the
/// client's PUBREL, a publication waiting, the packets kept behind it at
/// their bound (all of them valid), and `held` the packet that found no
/// room behind: the close of the full lookahead, and the Will the watcher
/// received within a second.
fn full_lookahead_holding(held: (u8, Vec<u8>)) -> (Option<String>, Option<(u8, Vec<u8>)>) {
    let mut result = (None, None);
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
                    ..connect_packet(b"behind-held")
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        let window = crate::capacities::DEFAULT_INFLIGHT;
        for id in 1..=window + 1 {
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
        let waiting = runtime.peers.get_mut(&source).unwrap();
        assert!(waiting.deferred_publish().is_some());
        let observed = Ok(MessageTime { logical: 0 });
        for _ in 0..BEHIND_PACKETS {
            waiting
                .keep_behind((0x30, vec![0, 1, b't'].into(), observed))
                .unwrap();
        }
        let (first, body) = held;
        assert!(
            waiting
                .keep_behind((first, body.clone().into(), observed))
                .is_err(),
            "set-up: the packet found room behind"
        );
        waiting.cold_mut().held_packet = Some((first, body.into(), observed));
        until(runtime, |r| !r.peers.contains_key(&source));
        result = (
            close_code(directory, source),
            frame_within(runtime, &mut watcher, Duration::from_secs(1)),
        );
    });
    result
}

/// The DISCONNECT the client sent after the packets kept behind, held for
/// want of room: the full lookahead's close is the client's, its Will
/// discarded, as at a failure of the transport from the same state.
#[test]
fn a_full_lookahead_holding_a_disconnect_closes_as_the_client_decided() {
    let (code, will) = full_lookahead_holding((0xe0, Vec::new()));
    assert_eq!(code.as_deref(), Some("client_disconnect"));
    assert!(will.is_none(), "the Will was published: {will:?}");
}

/// A held packet that does not decode: the close is its refusal, the
/// first protocol error in reception order, not the bound.
#[test]
fn a_full_lookahead_holding_a_malformed_packet_closes_on_its_refusal() {
    let (code, _) = full_lookahead_holding((0x82, vec![0]));
    assert_eq!(code.as_deref(), Some("packet_refused"));
}

/// A close the broker decides for a reason of its own, with a decoded
/// DISCONNECT kept behind the waiting publication: the close is the
/// client's and its Will is discarded, never the reason's own code with
/// the Will.
fn own_close_behind_a_disconnect(setup: Setup, last: &[u8], own: Own) -> Outcome {
    let mut result = None;
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(runtime, directory, setup, &[], last, End::OpenThen(own));
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(
            outcome.will.is_none(),
            "the Will was published: {:?}",
            outcome.will
        );
        result = Some(outcome);
    });
    result.unwrap()
}

/// Keep Alive: the 3.1.1 client sends its burst and nothing more, its
/// Keep Alive of 3 s runs out while the DISCONNECT is kept behind.
#[test]
fn keep_alive_behind_a_disconnect_closes_as_the_client_decided() {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::LegacyKeepAlive,
            &[],
            DISCONNECT_311,
            End::Open,
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(outcome.will.is_none(), "{:?}", outcome.will);
    });
}

/// Keep Alive with a packet that does not decode kept behind before the
/// DISCONNECT: the close is that packet's refusal.
#[test]
fn keep_alive_behind_a_malformed_packet_closes_on_its_refusal() {
    with_runtime(128, |runtime, directory| {
        let outcome = burst_after(
            runtime,
            directory,
            Setup::LegacyKeepAlive,
            MALFORMED_SUBSCRIBE,
            DISCONNECT_311,
            End::Open,
        );
        assert_eq!(outcome.code.as_deref(), Some("packet_refused"));
    });
}

/// The stop of the broker while the DISCONNECT is kept behind. (The stop
/// closes the watcher too: the close code carries the Will decision.)
#[test]
fn a_shutdown_behind_a_disconnect_closes_as_the_client_decided() {
    own_close_behind_a_disconnect(Setup::Legacy, DISCONNECT_311, Own::Shutdown);
}

/// A take-over (MQTT 5) while the old connection's DISCONNECT is kept
/// behind: the old connection's close is its client's, decided before any
/// notice, so the old connection receives no DISCONNECT 0x8E; its
/// DISCONNECT's Session Expiry Interval of zero ends the session, and the
/// second CONNECT opens without Session Present.
#[test]
fn a_takeover_behind_a_disconnect_closes_as_the_client_decided() {
    with_runtime(128, |runtime, directory| {
        let mut outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminal,
            &[],
            DISCONNECT_5,
            End::OpenThen(Own::Takeover),
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
        assert!(outcome.will.is_none(), "{:?}", outcome.will);
        let mut old = outcome.client.take().expect("the old client's end");
        let frames = frames_to_end(&mut old);
        assert!(
            frames.iter().all(|(first, _)| *first != 0xe0),
            "the old connection received a DISCONNECT: {frames:02x?}"
        );
        let mut next = outcome.successor.take().expect("the second CONNECT");
        let (kind, body) = served_frame(runtime, &mut next);
        assert_eq!((kind, &body[..2]), (0x20, &[0, 0][..]));
    });
}

/// A delivery over the client's maximum packet size closes through the
/// sink's close list (`outgoing_packet_limit`). The owner discards such a
/// delivery before it is emitted (its size is checked exactly), so the
/// sink's close is a guard: the test hands the close list to its loop.
#[test]
fn an_oversized_delivery_close_behind_a_disconnect_closes_as_the_client_decided() {
    own_close_behind_a_disconnect(Setup::Legacy, DISCONNECT_311, Own::SinkOversized);
}

/// The model's `reach-excused` for a close of the broker's own reason:
/// MQTT 5, PUBACK `LAST` pending, `OVER` waits, PUBREL 1 goes ahead and is
/// applied (its PUBCOMP, queued, is a second release), the publication after
/// `OVER` and the DISCONNECT are kept behind; the stop: these two publications
/// take the two releases, the close is the client's.
#[test]
fn an_own_close_after_an_applied_pubrel_excuses_both_publications() {
    with_runtime(128, |runtime, directory| {
        let mut between = PUBREL_ONE.to_vec();
        between.extend_from_slice(&wire_publish(1, OVER + 1, true));
        let outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminalQos2,
            &between,
            DISCONNECT_5,
            End::OpenThen(Own::ShutdownAfterRelease),
        );
        assert_eq!(outcome.code.as_deref(), Some("client_disconnect"));
    });
}

/// The model's `reach-refused` for a close of the broker's own reason: the
/// same burst, the stop before the core has read any of it: PUBREL 1 is
/// not applied, `OVER` takes the one release, the next publication exceeds the
/// Receive Maximum.
#[test]
fn an_own_close_before_the_pubrel_is_applied_refuses_the_second_publication() {
    with_runtime(128, |runtime, directory| {
        let mut between = PUBREL_ONE.to_vec();
        between.extend_from_slice(&wire_publish(1, OVER + 1, true));
        let outcome = burst_after(
            runtime,
            directory,
            Setup::PendingTerminalQos2,
            &between,
            DISCONNECT_5,
            End::OpenThen(Own::ShutdownUnread),
        );
        assert_eq!(outcome.code.as_deref(), Some("receive_maximum"));
    });
}

/// An MQTT 5 PUBLISH at QoS 0 of one byte, with a Topic Alias.
fn with_alias(topic: &[u8], alias: u8, payload: u8) -> Vec<u8> {
    let mut packet = vec![0x30, 7 + topic.len() as u8, 0, topic.len() as u8];
    packet.extend_from_slice(topic);
    packet.extend_from_slice(&[3, 0x23, 0, alias, payload]);
    packet
}

/// A Topic Alias read behind the waiting publication names what the packets
/// before it have left it, whether that publication is taken first or a later
/// packet decides the close: the two readings agree.
#[test]
fn the_topic_aliases_behind_a_waiting_publication_agree_in_both_readings() {
    let (a, b) = (with_alias(b"a", 1, 1), with_alias(b"b", 1, 2));
    let (used, other) = (with_alias(b"", 1, 3), with_alias(b"", 2, 4));
    for (between, code) in [
        ([&a[..], &used, &b, &used].concat(), "client_disconnect"),
        ([&used[..], &a].concat(), "packet_refused"),
        ([&a[..], &other].concat(), "packet_refused"),
    ] {
        let (ordinary, scan) = both_readings(&between);
        assert_eq!(ordinary.as_deref(), Some(code), "{between:02x?}");
        assert_eq!(scan, ordinary, "{between:02x?}");
    }
}

/// An UNSUBSCRIBE whose acknowledgement is longer than what the client takes
/// ends the connection, before the DISCONNECT behind it: the Will is published,
/// whichever way the two are read.
#[test]
fn an_answer_too_long_for_the_client_agrees_in_both_readings() {
    let mut body = vec![0, 9, 0];
    for n in 0..64 {
        body.extend_from_slice(&[0, 2, b'a' + n / 26, b'a' + n % 26]);
    }
    let length = body.len();
    let mut unsubscribe = vec![0xa2, (length % 128) as u8 | 0x80, (length / 128) as u8];
    unsubscribe.extend_from_slice(&body);
    let (ordinary, scan) = both_readings_of(Setup::PendingTerminalSmall, &unsubscribe);
    assert_eq!(ordinary.as_deref(), Some("outgoing_packet_limit"));
    assert_eq!(
        scan, ordinary,
        "the judgement ahead departs from the reading"
    );
    // A PINGREQ behind them asks what they decide before it goes ahead.
    let between = [&unsubscribe[..], DISCONNECT_5].concat();
    for end in [End::OpenWithProgress, End::OpenProgressAtClose] {
        with_runtime(128, |runtime, directory| {
            let mut outcome = burst_after(
                runtime,
                directory,
                Setup::PendingTerminalSmall,
                &between,
                &[0xc0, 0],
                end,
            );
            assert_eq!(outcome.code.as_deref(), Some("outgoing_packet_limit"));
            let will = outcome
                .will
                .or_else(|| frame_within(runtime, &mut outcome.watcher, PATIENCE));
            assert!(will.is_some(), "the Will was not published");
        });
    }
}

/// The refusal of a packet that names its topic by an alias given behind the
/// waiting publication is that of the packet, not of an alias unknown to a
/// connection that has not read what came before.
#[test]
fn a_refusal_behind_an_alias_given_before_it_keeps_its_reason() {
    let mut between = with_alias(b"a", 1, 1);
    // Payload Format Indicator 1, a payload that is not UTF-8.
    between.extend_from_slice(&[0x30, 9, 0, 0, 5, 1, 1, 0x23, 0, 1, 0xff]);
    refused_with(&between, "packet_refused", codec::disconnect_reason(0x99));
}

/// The aliases given behind the waiting publication are those of the
/// connection only once their packets are read again after it. Until then they
/// are judged from the ones that the judged packets left, and change nothing.
#[test]
fn a_topic_alias_waits_with_its_packet() {
    with_runtime(128, |runtime, directory| {
        let (reading, mut reader) = peer(runtime);
        runtime
            .connect(reading, connect_packet(b"behind-reader"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut reader).0, 0x20);
        let both = vec![0, 1, 0, 0, 1, b'a', 0, 0, 1, b'b', 0];
        runtime.packet(reading, 0x82, both).unwrap();
        assert_eq!(served_frame(runtime, &mut reader).0, 0x90);

        let (source, mut client) = peer(runtime);
        runtime.connect(source, persistent_5()).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        for id in 1..LAST {
            runtime.packet(source, 0x34, publish_body(id)).unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x50);
        }
        until(runtime, |r| r.frames.is_empty());
        runtime.peers[&source].io.pause_wire_progress(true);
        runtime.packet(source, 0x32, publish_body(LAST)).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x40, unmatched(LAST)));
        client.write_all(&wire_publish(1, OVER, true)).unwrap();
        until(runtime, |r| r.peers[&source].deferred_publish().is_some());

        let one = std::num::NonZeroU16::new(1).unwrap();
        let kept = |r: &Runtime<'_>| {
            r.peers[&source]
                .cold
                .as_deref()
                .unwrap()
                .behind
                .iter()
                .count()
        };
        let mut count = 0;
        for (packets, ends) in [
            (vec![with_alias(b"a", 1, 1), with_alias(b"", 1, 2)], None),
            (vec![with_alias(b"", 1, 3), with_alias(b"b", 1, 4)], None),
            (vec![with_alias(b"", 1, 5), with_alias(b"", 2, 6)], Some(5)),
        ] {
            client.write_all(&packets.concat()).unwrap();
            count += packets.len();
            until(runtime, |r| kept(r) == count);
            let decided = runtime.blocking_decision(source);
            assert_eq!(decided.map(|(at, _)| at), ends);
            assert!(runtime.peers[&source].aliases.topic(one).is_none());
        }

        runtime.peers[&source].io.pause_wire_progress(false);
        until(runtime, |r| !r.peers.contains_key(&source));
        assert_eq!(
            close_code(directory, source).as_deref(),
            Some("packet_refused")
        );
        for (topic, payload) in [(b'a', 1), (b'a', 2), (b'a', 3), (b'b', 4), (b'b', 5)] {
            let read = frame_within(runtime, &mut reader, PATIENCE);
            assert_eq!(read, Some((0x30, vec![0, 1, topic, 0, payload])));
        }
    });
}
