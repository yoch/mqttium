//! The end of a peer's input on a transport that stays open for output:
//! what the core queued for the connection before it took the end, an
//! ordinary reply or a closing one, is written before the close.
use super::*;
use mqttiumd_contract::outcome::RejectReason;
use std::net::Shutdown;

/// Waits until the transport of `generation` has queued the end of its
/// peer's input behind what it read before.
fn end_queued(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while !runtime.peers[&generation].io.input_ended() {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never met the end"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Serves the runtime until `generation` is closed.
fn closed(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    until(runtime, |r| !r.peers.contains_key(&generation));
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

/// A PINGREQ and the peer's end, read together and taken in one pass while
/// the output waits: the PINGRESP the pass queued is written, then the
/// stream ends, and the close records the end.
#[test]
fn a_reply_queued_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"ping-then-end");
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        client.write_all(&[0xc0, 0]).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime.connections().unwrap();
        pause.hold_output(false);
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0xd0, ref body)) if body.is_empty()),
            "the PINGRESP queued with the end was lost: {reply:?}"
        );
        closed(runtime, generation);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
        assert_eq!(close_code(directory, generation).as_deref(), Some("eof"));
    });
}

/// The same on TLS: the PINGRESP, then close_notify.
#[test]
fn a_tls_reply_queued_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(generation, connect_packet(b"tls-ping-then-end"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        client.sock.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime.connections().unwrap();
        pause.hold_output(false);
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0xd0, ref body)) if body.is_empty()),
            "the PINGRESP queued with the end was lost: {reply:?}"
        );
        closed(runtime, generation);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
        assert_eq!(
            close_code(directory, generation).as_deref(),
            Some("tls_eof")
        );
    });
}

/// A CONNECT whose Open the store refused, the refusal not yet applied
/// when the pass takes the peer's end: applying it queues the refusal
/// CONNACK, which is written before the close.
#[test]
fn a_refusal_applied_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        runtime
            .connect(generation, connect_packet(b"refused-then-end"))
            .unwrap();
        // The store's answer to the Open, taken from the writer and given
        // as the refusal of a store at capacity: queued, not applied.
        let ControlResponse::Lifecycle {
            effect,
            operation,
            permit,
            ..
        } = next_control_reply(runtime)
        else {
            panic!("set-up: the store's answer to the Open")
        };
        client.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime
            .apply_control_response(ControlResponse::Lifecycle {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::SessionCapacityExceeded,
                )),
                permit,
            })
            .unwrap();
        runtime.connections().unwrap();
        pause.hold_output(false);
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0x20, ref body)) if body.get(1) == Some(&0x97)),
            "the refusal applied with the end was lost: {reply:?}"
        );
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&generation) {
            assert!(Instant::now() < deadline, "the refused connection stayed");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
    });
}

/// The kinds of every frame `client` reads until the end of its stream.
fn frames_to_end(client: &mut TcpStream) -> Vec<u8> {
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut kinds = Vec::new();
    while let Ok((kind, _)) = try_read_frame(client) {
        kinds.push(kind);
    }
    kinds
}

/// Waits until the transport of `generation` holds a frame whose first
/// byte, masked with `mask`, is `kind` in its output queue.
fn queued(runtime: &mut Runtime<'_>, generation: ConnectionGeneration, kind: u8, mask: u8) {
    until(runtime, |r| {
        r.peers[&generation]
            .io
            .queued_first_bytes()
            .iter()
            .any(|first| first & mask == kind)
    });
}

/// Model transport-credit, mutation CoordOnlyCutoff. The connection's own
/// QoS 1 subscription receives what it published; the PUBACK and the
/// delivery, a PUBLISH the product sends without a receipt
/// (`WriteReport::None`), are queued while the output waits, then the peer
/// ends its input. Both are written before the end of the stream.
#[test]
fn an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"untracked-then-end");
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        runtime
            .packet(generation, 0x32, vec![0, 1, b't', 0, 1, 0, b'v'])
            .unwrap();
        queued(runtime, generation, 0x32, 0xf6);
        queued(runtime, generation, 0x40, 0xff);
        client.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime.connections().unwrap();
        pause.hold_output(false);
        let kinds = frames_to_end(&mut client);
        assert!(
            kinds.contains(&0x40) && kinds.iter().any(|kind| kind & 0xf6 == 0x32),
            "what was queued before the end was lost: {kinds:02x?}"
        );
        closed(runtime, generation);
        assert_eq!(close_code(directory, generation).as_deref(), Some("eof"));
    });
}

/// Model transport-credit, mutation CoordOnlyCutoff, the second producer:
/// a delivery shard's PUBREL, queued while the subscriber's output waits,
/// then the subscriber ends its input. The PUBREL is written before the end
/// of the stream.
#[test]
fn a_shard_pubrel_queued_before_the_peers_end_is_written_before_the_close() {
    use crate::delivery_shard::ShardTest;
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, directory| {
            let (subscriber, mut subscribed) = connected(runtime, b"pubrel-sub");
            let (publisher, mut publishing) = connected(runtime, b"pubrel-pub");
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90);
            // The shard applied the subscriber's attach.
            let (reply, replied) = std::sync::mpsc::sync_channel(1);
            runtime
                .shards
                .as_mut()
                .unwrap()
                .send_for_test(0, ShardTest::PendingInline(reply));
            replied.recv_timeout(PATIENCE).unwrap();
            runtime
                .packet(publisher, 0x34, vec![0, 1, b't', 0, 1, 0, b'v'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x50);
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(kind & 0xf6, 0x34, "set-up: not a QoS 2 PUBLISH: {kind:#x}");
            let packet_id = [body[3], body[4]];
            let pause = runtime.peers[&subscriber].io.wire_pause();
            pause.hold_output(true);
            subscribed
                .write_all(&[0x50, 2, packet_id[0], packet_id[1]])
                .unwrap();
            queued(runtime, subscriber, 0x62, 0xff);
            subscribed.shutdown(Shutdown::Write).unwrap();
            end_queued(runtime, subscriber);
            runtime.connections().unwrap();
            pause.hold_output(false);
            let kinds = frames_to_end(&mut subscribed);
            assert!(
                kinds.contains(&0x62),
                "the shard's PUBREL queued before the end was lost: {kinds:02x?}"
            );
            closed(runtime, subscriber);
            assert_eq!(close_code(directory, subscriber).as_deref(), Some("eof"));
        },
    );
}

/// Model transport-credit, mutation SingleChunkBeforeSweep. A QoS 0
/// delivery is written while the receipt lane holds `WRITTEN_SLOTS`
/// receipts the core has not read: its completion waits in the task, and
/// goes past the lane's slots when the task ends. The close then reads the
/// lane to its end before it refuses anything: the frame is reported
/// written, never refused.
#[test]
fn a_qos0_completion_past_the_lanes_slots_is_collected_before_the_close() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"qos0-past-slots");
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        until(runtime, |r| {
            r.frames.is_empty() && !r.peers[&generation].io.has_pending_written()
        });
        // Receipts the core does not read: the lane fills.
        let before = runtime.peers[&generation].io.written_published();
        let mut sent = 0;
        let deadline = Instant::now() + PATIENCE;
        while sent < net::WRITTEN_SLOTS {
            assert!(Instant::now() < deadline, "set-up: the lane never filled");
            match runtime.peers[&generation].io.try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0xd0, 0]),
                payload: None,
                report: net::WriteReport::Complete,
            }) {
                Ok(()) => sent += 1,
                Err(_) => thread::sleep(Duration::from_millis(1)),
            }
        }
        while runtime.peers[&generation].io.written_published() - before < net::WRITTEN_SLOTS {
            assert!(Instant::now() < deadline, "set-up: the lane never filled");
            thread::sleep(Duration::from_millis(1));
        }
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        for _ in 0..8 {
            runtime.drain_inputs().unwrap();
            if runtime
                .frames
                .values()
                .any(|f| f.kind == FrameKind::Publish0)
            {
                break;
            }
        }
        let effect = runtime
            .frames
            .iter()
            .find(|(_, f)| f.kind == FrameKind::Publish0)
            .expect("set-up: the QoS 0 delivery")
            .0;
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        loop {
            let (kind, _) = read_frame(&mut client);
            if kind == 0x30 {
                break;
            }
            assert_eq!(kind, 0xd0, "set-up: an unexpected frame");
        }
        // The task ends with the completion waiting for room; it publishes
        // it past the lane's slots.
        runtime.peers[&generation].io.close();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.is_finished() {
            assert!(Instant::now() < deadline, "set-up: the task never finished");
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.frames.contains_key(&effect), "set-up: collected");
        runtime.close(generation, "shutdown").unwrap();
        let refused = |lane: &VecDeque<Input>| {
            lane.iter()
                .any(|i| matches!(i, Input::Qos0EmitRefused { effect: e, .. } if *e == effect))
        };
        assert!(
            !refused(&runtime.terminal_inputs) && !refused(&runtime.inputs),
            "a QoS 0 frame the transport wrote was reported refused"
        );
        assert!(!runtime.frames.contains_key(&effect));
        runtime.drain_inputs().unwrap();
    });
}

/// Model transport-credit, mutation UnlatchedRefusalObservedAt. A session
/// with a finite expiry; the broker refuses a header and queues its
/// DISCONNECT while the output waits; the session clock moves on before
/// the DISCONNECT is written. The session's expiry runs from the instant
/// of the refusal, not from the end of the flush.
#[test]
fn a_refusals_close_instant_is_the_decision_not_the_end_of_its_flush() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [76; 32],
        tick,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"refused-expiry");
        connect.expiry = SessionExpiry::After(60);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[b"refused-expiry".as_slice()].id;
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        client
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        until(runtime, |r| r.peers[&generation].closing().is_some());
        let decided = runtime.session_now().unwrap();
        // The flush lasts: the session clock moves on ten seconds.
        clock.set(sample(100 + 10_000_000_000));
        pause.hold_output(false);
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        assert_eq!(read_frame(&mut client), (0xe0, vec![0x81, 0]));
        closed(runtime, generation);
        until(runtime, |r| !r.owner.session_status().lifecycle_pending);
        let durable =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        let detached = durable.sessions[&session]
            .detached
            .expect("the session is detached");
        assert_eq!(
            Some(detached.deadline),
            SessionExpiry::After(60).deadline(decided),
            "the session's expiry moved with the flush"
        );
    });
}

/// Model transport-credit, mutation TimeoutOverwritesCause. The broker
/// refuses a header and queues its DISCONNECT behind output the peer does
/// not read: the write budget ends the transport during the flush. The
/// close records the refusal's code, the first decision, not the
/// transport's failure.
#[test]
fn a_write_timeout_during_the_flush_keeps_the_latched_close_code() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"refused-slow-reader");
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        // More than the socket buffers of both ends take.
        for _ in 0..16 {
            runtime.peers[&generation]
                .io
                .try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from(vec![0x30; 1 << 20]),
                    payload: None,
                    report: net::WriteReport::None,
                })
                .unwrap();
        }
        client
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        until(runtime, |r| r.peers[&generation].closing().is_some());
        pause.hold_output(false);
        closed(runtime, generation);
        assert_eq!(
            close_code(directory, generation).as_deref(),
            Some("malformed_header"),
            "the write's failure replaced the latched close code"
        );
    });
}
