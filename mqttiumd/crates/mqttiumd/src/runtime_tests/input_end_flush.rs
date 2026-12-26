//! The end of a peer's input on a transport that stays open for output:
//! what the core queued for the connection before it took the end, an
//! ordinary reply or a closing one, is written before the close. And the
//! facts of a close: its code and its session clock are those of its
//! decision, and a frame the transport wrote is not failed by it.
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

/// Model transport-credit, mutation EndFactsAfterDrain. The same refusal,
/// applied while the core takes the peer's end, and the transport writes
/// its CONNACK before the refusal's flush is armed: that flush is done at
/// once and the retirement begins inside the drain. The refusal is
/// written, and the close records the end, the decision taken first.
#[test]
fn a_refusal_written_before_its_flush_is_armed_keeps_the_ends_close_code() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"refused-written-then-end"))
            .unwrap();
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
        runtime.peers[&generation].io.write_before_arm(true);
        runtime.connections().unwrap();
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0x20, ref body)) if body.get(1) == Some(&0x97)),
            "the refusal applied with the end was lost: {reply:?}"
        );
        closed(runtime, generation);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
        assert_eq!(
            close_code(directory, generation).as_deref(),
            Some("eof"),
            "the refusal's flush replaced the end's decision"
        );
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
    with_runtime(128, |runtime, directory| {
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
                live: None,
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
        super::given_live(runtime, generation);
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
        runtime.close(generation, "shutdown").unwrap();
        super::gone(runtime, generation);
        assert_eq!(super::qos0_drops(directory), 0, "it was written");
        assert!(frame_written(directory, generation, "PUBLISH"));
    });
}

/// More answers of one connection than its transport keeps receipts for, and
/// a core kept away before it takes the first: the transport waits for it,
/// and the client is served to the end.
#[test]
fn a_core_kept_away_with_the_receipt_lane_full_costs_no_client_its_connection() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"core-kept-away");
        until(runtime, |r| {
            r.frames.is_empty() && !r.peers[&generation].io.has_pending_written()
        });
        let before = runtime.peers[&generation].io.written_published();
        super::fill_ordinary_inputs(runtime, generation);
        let pings = runtime.inputs.len();
        assert!(pings > net::WRITTEN_SLOTS);
        // Steps of the core that visit no connection.
        let deadline = Instant::now() + PATIENCE;
        while runtime.frames.len() < pings
            || runtime.peers[&generation].io.written_published() - before < net::WRITTEN_SLOTS
        {
            assert!(Instant::now() < deadline, "set-up: the lane never filled");
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(300));
        client.write_all(&[0xc0, 0]).unwrap();
        for _ in 0..=pings {
            assert_eq!(served_frame(runtime, &mut client), (0xd0, vec![]));
        }
        assert!(runtime.peers.contains_key(&generation));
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
        civil: 0,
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
                    live: None,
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

/// Whether the journal records a `frame_written` of `kind` on `generation`.
pub(super) fn frame_written(
    directory: &Path,
    generation: ConnectionGeneration,
    kind: &str,
) -> bool {
    let events = super::journal_file_text(directory.join("events.jsonl"));
    events.lines().any(|line| {
        serde_json::from_str::<serde_json::Value>(line).is_ok_and(|event| {
            event["kind"] == "frame_written"
                && event["connection"].as_str() == Some(&generation.get().to_string())
                && event["details"]["packet_kind"] == kind
        })
    })
}

/// Model transport-credit, mutation CloseWaitsForPublicationsOnly. A
/// PUBREL the broker sends on plain TCP, without a delivery shard: the
/// socket takes it whole and the task still holds its receipt when the
/// core closes the connection. No publication of the connection is
/// pending; the close waits for the transport all the same, and the owner
/// learns that the PUBREL was written, not that it failed.
#[test]
fn a_pubrel_written_before_the_close_is_complete_at_its_owner() {
    with_runtime(128, |runtime, directory| {
        let (subscriber, mut subscribed) = connected(runtime, b"pubrel-subscriber");
        let (publisher, mut publishing) = connected(runtime, b"pubrel-publisher");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90);
        runtime
            .packet(publisher, 0x34, vec![0, 1, b't', 0, 7, 0, b'A'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x50);
        runtime.packet(publisher, 0x62, vec![0, 7]).unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x70);
        let (kind, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(kind & 0xf6, 0x34, "set-up: a QoS 2 PUBLISH");
        let id = body[3..5].to_vec();
        // The task writes the PUBREL whole and keeps its receipt.
        runtime.peers[&subscriber].io.pause_wire_progress(true);
        runtime.packet(subscriber, 0x50, id.clone()).unwrap();
        let (kind, released) = served_frame(runtime, &mut subscribed);
        assert_eq!(
            (kind, &released[..2]),
            (0x62, &id[..]),
            "set-up: the PUBREL"
        );
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&subscriber].io.wire_progress_is_waiting() {
            assert!(Instant::now() < deadline, "set-up: the receipt is not held");
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime
                .frames
                .values()
                .any(|frame| frame.connection.generation == subscriber
                    && frame.kind == FrameKind::Pubrel),
            "set-up: the PUBREL waits for its receipt"
        );
        runtime.close(subscriber, "test_close").unwrap();
        closed(runtime, subscriber);
        assert!(
            frame_written(directory, subscriber, "PUBREL"),
            "the PUBREL the peer received was failed by the close"
        );
    });
}

/// Model transport-credit, mutation ReplyClockAtNextVisit. A session with
/// a finite expiry is taken over: the CONNECT of its client on another
/// connection queues the incumbent's DISCONNECT and decides its close.
/// The session clock moves on before the incumbent's next visit. The
/// close's session clock is that of the decision.
#[test]
fn a_takeovers_session_clock_is_the_decision_not_the_incumbents_next_visit() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [77; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (old, mut client) = peer(runtime);
        let mut connect = connect_packet(b"taken-over-expiry");
        connect.expiry = SessionExpiry::After(60);
        runtime.connect(old, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| !r.peers[&old].io.has_pending_written());
        // The incumbent's DISCONNECT stays queued: its flush lasts.
        let pause = runtime.peers[&old].io.wire_pause();
        pause.hold_output(true);
        let (new, _new_client) = peer(runtime);
        let mut again = connect_packet(b"taken-over-expiry");
        again.clean_start = false;
        again.expiry = SessionExpiry::After(60);
        runtime.connect(new, again).unwrap();
        assert!(
            runtime.peers[&old].closing().is_some(),
            "set-up: the CONNECT decided the incumbent's close"
        );
        let decided = runtime.session_now().unwrap();
        clock.set(sample(100 + 10_000_000_000));
        until(runtime, |r| {
            r.peers[&old]
                .cold
                .as_ref()
                .and_then(|cold| cold.closing)
                .is_some_and(|facts| facts.observed_at.is_some())
        });
        let facts = runtime.peers[&old].cold.as_ref().unwrap().closing.unwrap();
        pause.hold_output(false);
        assert_eq!(
            facts.observed_at,
            Some(decided),
            "the close's session clock is the incumbent's next visit"
        );
        until(runtime, |r| !r.peers.contains_key(&old));
    });
}

/// The fallback of a closing flush (`CLOSE_FLUSH_FALLBACK`), on this
/// thread's frozen clock: the broker refuses a header and queues its
/// DISCONNECT, which the peer's transport never writes. Two seconds after
/// the decision the connection still waits for its flush; one nanosecond
/// later the retirement begins, under the refusal's code.
#[test]
fn a_closing_flush_falls_back_two_seconds_after_its_decision() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"flush-fallback-frozen");
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        let clock = crate::mono::Frozen::at(Instant::now());
        client
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        until(runtime, |r| r.peers[&generation].closing().is_some());
        let (_, decided) = runtime.peers[&generation].closing().unwrap();
        clock.advance(decided + CLOSE_FLUSH_FALLBACK - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime.peers.contains_key(&generation),
            "retired at two seconds, before its fallback"
        );
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_none_or(|peer| peer.retire_code().is_some()),
            "a flush past its fallback still waits"
        );
        until(runtime, |r| !r.peers.contains_key(&generation));
        assert_eq!(
            close_code(directory, generation).as_deref(),
            Some("malformed_header")
        );
        drop(clock);
        pause.hold_output(false);
    });
}

/// A session clock that reads `now` once more, then `later` for good: the
/// next sample is the one before the clock moves on.
struct MovesAfterNextRead {
    readings: std::sync::Mutex<(SessionClockReading, Option<SessionClockReading>)>,
}

impl MovesAfterNextRead {
    fn new(now: SessionClockReading) -> Self {
        Self {
            readings: std::sync::Mutex::new((now, None)),
        }
    }

    fn move_after_next_read(&self, later: SessionClockReading) {
        self.readings.lock().unwrap().1 = Some(later);
    }
}

impl crate::session_time::SessionClock for MovesAfterNextRead {
    fn read(&self) -> Result<SessionClockReading, crate::session_time::TimeError> {
        let mut readings = self.readings.lock().unwrap();
        let now = readings.0;
        if let Some(later) = readings.1.take() {
            readings.0 = later;
        }
        Ok(now)
    }
}

/// The durable deadline of the session `session`, once the store has
/// detached it.
fn detached_deadline(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    session: SessionId,
) -> Option<u64> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let durable =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        if let Some(detached) = durable.sessions[&session].detached {
            return detached.deadline;
        }
        assert!(Instant::now() < deadline, "the session was never detached");
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// A session with a finite expiry whose publication waits for a credit;
/// the peer ends its input, and the waiting publication is applied while
/// the core applies what was queued before the end: the last credit wait
/// is cleared during the end's drain. The session clock moves on after
/// the end is decided and before its flush is armed. The end's reserved
/// facts survive the collection of the connection's cold part: the
/// session's expiry counts from the end, not from the later sample.
#[test]
fn a_credit_wait_cleared_during_the_ends_drain_keeps_the_ends_session_clock() {
    let sample = |tick| SessionClockReading {
        domain: [78; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(MovesAfterNextRead::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"credit-wait-then-end");
        connect.expiry = SessionExpiry::After(60);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| {
            r.inputs.is_empty() && r.deferred_inputs.is_empty()
        });
        let session = runtime.sessions[b"credit-wait-then-end".as_slice()].id;
        // The publication that waits for a credit: its connection's wait,
        // the only state of its cold part, and the packet, queued.
        let peer = runtime.peers.get_mut(&generation).unwrap();
        assert!(peer.cold.is_none(), "set-up: nothing else in the cold part");
        peer.cold_mut().capacity_wait = Some(crate::mono::now());
        runtime.capacity_waiters += 1;
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        let decided = runtime.session_now().unwrap();
        // The end's sample is the next read; every later one is ten
        // seconds on.
        clock.move_after_next_read(sample(100 + 10_000_000_000));
        runtime.on_input_ended(generation, "eof").unwrap();
        assert_eq!(
            runtime.capacity_waiters, 0,
            "set-up: the wait was not cleared during the drain"
        );
        closed(runtime, generation);
        assert_eq!(close_code(directory, generation).as_deref(), Some("eof"));
        assert_eq!(
            Some(detached_deadline(runtime, directory, session)),
            SessionExpiry::After(60).deadline(decided),
            "the session's expiry counts from a sample after the end"
        );
    });
}

/// Model transport-credit, mutation ReplyClockAtNextVisit, the refused
/// header's path. A session with a finite expiry; its connection sends a
/// header the broker refuses, framed by its transport and not yet read by
/// the core, when a CONNECT of the same client on another connection
/// takes the session over. The take-over applies the refused header
/// first: its DISCONNECT is queued and decides the incumbent's close. The
/// session clock moves on before the incumbent's next visit. The close's
/// session clock is that of the decision.
#[test]
fn a_header_refused_during_a_takeover_latches_the_session_clock_of_the_decision() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [79; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (old, mut client) = peer(runtime);
        let mut connect = connect_packet(b"refused-in-takeover");
        connect.expiry = SessionExpiry::After(60);
        runtime.connect(old, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| !r.peers[&old].io.has_pending_written());
        let (new, _new_client) = peer(runtime);
        // The incumbent's DISCONNECT stays queued: its flush lasts.
        let pause = runtime.peers[&old].io.wire_pause();
        pause.hold_output(true);
        client
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&old].io.framed_waiting() == 0 {
            assert!(
                Instant::now() < deadline,
                "set-up: the refused header was never framed"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let mut again = connect_packet(b"refused-in-takeover");
        again.clean_start = false;
        again.expiry = SessionExpiry::After(60);
        runtime.connect(new, again).unwrap();
        assert_eq!(
            runtime.peers[&old].closing().map(|(code, _)| code),
            Some("malformed_header"),
            "set-up: the take-over applied the refused header"
        );
        let decided = runtime.session_now().unwrap();
        clock.set(sample(100 + 10_000_000_000));
        until(runtime, |r| {
            r.peers[&old]
                .cold
                .as_ref()
                .and_then(|cold| cold.closing)
                .is_some_and(|facts| facts.observed_at.is_some())
        });
        let facts = runtime.peers[&old].cold.as_ref().unwrap().closing.unwrap();
        pause.hold_output(false);
        assert_eq!(
            facts.observed_at,
            Some(decided),
            "the close's session clock is the incumbent's next visit"
        );
        until(runtime, |r| !r.peers.contains_key(&old));
    });
}

/// A closing flush begun by a dispatch (`sink_marked_pending`) that is done
/// at once closes its connection and drains the inputs again while the
/// same dispatch holds a close of another connection: the nested step's
/// inline dispatch must find the sink's vectors empty.
#[test]
fn a_closing_flush_from_a_dispatch_drains_with_the_outer_sink_vectors_empty() {
    with_runtime(128, |runtime, _| {
        // Fill cap-g0's session QoS 2 cap (`max_inflight_messages`), then reconnect so g0's
        // fresh receiving window admits one more QoS 2 PUBLISH to the core (CapacityExceeded).
        let (first, mut first_client) = connected(runtime, b"cap-g0");
        for id in 1..=crate::settings::DEFAULT_INFLIGHT {
            runtime.packet(first, 0x34, publish_body(id)).unwrap();
            assert_eq!(served_frame(runtime, &mut first_client).0, 0x50);
        }
        runtime.close(first, "test_lost").unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&first)
                && r.closing_facts() == 0
                && r.owner.lifecycle_count() == 0
        });
        let (g0, mut c0) = connected(runtime, b"cap-g0");
        let (g1, mut c1) = connected(runtime, b"proto-g1");
        let (g2, mut c2) = connected(runtime, b"ping-g2");
        // Put g1's id=1 at AwaitPubrel so QoS 1 with id=1 triggers CloseReason::ProtocolError.
        runtime.packet(g1, 0x34, publish_body(1)).unwrap();
        assert_eq!(served_frame(runtime, &mut c1).0, 0x50);
        until(runtime, |r| r.frames.is_empty());

        // Give g0 a tracked PINGRESP in self.frames whose Written receipt waits uncollected.
        runtime.packet(g0, 0xc0, Vec::new()).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(read_frame(&mut c0).0, 0xd0);
        assert!(
            runtime
                .frames
                .values()
                .any(|f| f.connection.generation == g0)
        );

        // Stage CloseConnection(g0, CapacityExceeded) + CloseConnection(g1, ProtocolError).
        runtime.hold_effects = true;
        let one_more = crate::settings::DEFAULT_INFLIGHT + 1;
        runtime.packet(g0, 0x34, publish_body(one_more)).unwrap();
        runtime.packet(g1, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.packet(g2, 0xc0, Vec::new()).unwrap(); // queued for nested inline dispatch

        runtime.peers[&g0].io.write_before_arm(true);
        runtime.hold_effects = false;
        // One dispatch: g0's closing flush is done at once, its close
        // collects the PINGRESP's receipt and drains again, and the nested
        // drain steps g2's PINGREQ, whose inline dispatch must find the
        // outer dispatch's vectors empty.
        runtime.dispatch().unwrap();
        let pingreq_queued = |r: &Runtime<'_>| {
            r.inputs.all().any(|input| {
                matches!(input, Input::Packet { connection, packet: InboundPacket::Pingreq, .. } if *connection == g2)
            })
        };
        assert!(
            !pingreq_queued(runtime),
            "g2's PINGREQ was not stepped in the nested drain; {}",
            runtime.rest_report()
        );
        let closing = |r: &Runtime<'_>, g: ConnectionGeneration| {
            r.peers
                .get(&g)
                .is_none_or(|peer| peer.retire_code().is_some())
        };
        assert!(
            closing(runtime, g0) && closing(runtime, g1),
            "the dispatch did not close both g0 and g1; {}",
            runtime.rest_report()
        );
        // g2's PINGRESP was submitted then: it reaches g2 without any
        // later pass.
        assert_eq!(read_frame(&mut c2).0, 0xd0, "g2's PINGRESP");
    });
}
