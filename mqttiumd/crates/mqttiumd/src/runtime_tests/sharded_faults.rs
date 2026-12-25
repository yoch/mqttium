//! What a fault of a delivery shard leaves for the coordinator.
use super::*;
use crate::delivery_shard::ShardTest;
use std::sync::mpsc;

fn sharded(test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    sharded_on(2, test);
}

fn sharded_on(shards: usize, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(shards).unwrap()),
        Hooks::default(),
        test,
    );
}

/// The coordinator's next notice after `deadline`, or the failure a shard
/// reported.
fn reported_failure(runtime: &mut Runtime<'_>, within: Duration) -> Option<Failure> {
    let deadline = Instant::now() + within;
    let mut notices = Vec::new();
    while Instant::now() < deadline {
        if let Err(failure) = runtime.shards.as_mut().unwrap().drain_notices(&mut notices) {
            return Some(failure);
        }
        thread::sleep(Duration::from_millis(1));
    }
    None
}

/// A shard that panics stops serving its sessions. The coordinator learns
/// it at once, as it learns any fault of a shard, and the broker stops,
/// rather than leaving the sessions of that shard without deliveries until
/// it happens to write to the shard again.
#[test]
fn a_shard_that_panics_is_reported_to_the_coordinator() {
    sharded(|runtime, _| {
        runtime
            .shards
            .as_mut()
            .unwrap()
            .send_for_test(0, ShardTest::Panic);
        let failure =
            reported_failure(runtime, PATIENCE).expect("the panic of a shard was never reported");
        assert_eq!(failure.code, "delivery_shard_panicked");
        let shards = runtime.take_shards().unwrap();
        let stopped = shards.shutdown(PATIENCE);
        assert_eq!(
            stopped.err().map(|failure| failure.code),
            Some("delivery_shard_panicked")
        );
    });
}

/// The stop of a shard is not lost when its lane is full: the shard ends
/// once it has read what was sent before the stop, within the budget.
#[test]
fn a_shard_whose_lane_is_full_still_stops() {
    sharded(|runtime, _| {
        let shards = runtime.shards.as_mut().unwrap();
        let (release, paused) = mpsc::channel();
        shards.send_for_test(0, ShardTest::Pause(paused));
        let mut queued = 0usize;
        while shards.try_send_for_test(0, ShardTest::Nothing) {
            queued += 1;
        }
        assert!(queued > 0, "the lane took nothing");
        let shards = runtime.take_shards().unwrap();
        // The shard reads its lane again once the stop was asked for.
        let releaser = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            let _ = release.send(());
        });
        let stopped = shards.shutdown(PATIENCE);
        releaser.join().unwrap();
        assert!(
            stopped.is_ok(),
            "a stop asked while the lane was full: {:?}",
            stopped.err().map(|failure| failure.code)
        );
    });
}

/// A shard with nothing to do waits, at most `IDLE_TICK`, without holding
/// the reactors' wake-ups: a hold kept through the wait suppresses the
/// kick of a producer that holds nothing, such as a reactor thread giving
/// back acknowledgement credit, until some holder releases or the reactor's
/// own poll times out. Test builds make a shard panic where it would wait
/// while holding, and a panic is reported as a fault.
#[test]
fn an_idle_shard_waits_without_holding_the_reactors_wake_ups() {
    sharded(|runtime, _| {
        let fault = reported_failure(runtime, Duration::from_millis(200));
        assert!(
            fault.is_none(),
            "an idle shard failed: {:?}",
            fault.map(|failure| failure.code)
        );
    });
}

/// Why `generation` is closing, or was closed: a peer whose transport has
/// finished and whose shard has detached leaves the table at once, and its
/// close is then read from the journal.
fn closing_code(
    runtime: &Runtime<'_>,
    directory: &Path,
    generation: ConnectionGeneration,
) -> Option<String> {
    if let Some(peer) = runtime.peers.get(&generation) {
        return peer.closing().map(|(code, _)| code.to_owned());
    }
    let journal = super::journal_file_text(directory.join("events.jsonl"));
    journal
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|event| {
            event["kind"] == "connection_closed"
                && event["connection"]
                    .as_str()
                    .and_then(|text| text.parse::<u64>().ok())
                    == Some(generation.get())
        })
        .find_map(|event| event["details"]["code"].as_str().map(str::to_owned))
}

/// A connection whose session revision the coordinator does not know
/// cannot be attached to its shard. It is closed and says why, rather than
/// left open with no shard to deliver to it.
#[test]
fn a_connection_whose_revision_is_unknown_is_closed_at_attach() {
    sharded(|runtime, directory| {
        let (generation, _client) = connected(runtime, b"attach-unknown");
        let session = runtime.peers[&generation].session.unwrap();
        runtime.session_revisions.remove(&session);
        let _ = runtime.attach_ready_shards(&[ConnectionKey {
            session,
            generation,
        }]);
        assert_eq!(
            closing_code(runtime, directory, generation).as_deref(),
            Some("shard_attach_without_revision")
        );
    });
}

/// One generation is attached once. A second attach would keep the first
/// route of the connection and send the shard a second `Attach`; the
/// connection is closed instead.
#[test]
fn a_connection_attached_twice_is_closed() {
    sharded(|runtime, directory| {
        let (generation, _client) = connected(runtime, b"attach-twice");
        let session = runtime.peers[&generation].session.unwrap();
        let _ = runtime.attach_ready_shards(&[ConnectionKey {
            session,
            generation,
        }]);
        assert_eq!(
            closing_code(runtime, directory, generation).as_deref(),
            Some("shard_attached_twice")
        );
    });
}

/// A message enqueued by the coordinator after the shard observed `Empty`
/// and before the coordinator sets the atomic `stop` flag MUST still run
/// before the shard exits cleanly.
#[cfg(feature = "test-hooks")]
#[test]
fn a_shard_drains_a_message_enqueued_between_empty_and_stop() {
    sharded(|runtime, _| {
        let shards = runtime.shards.as_mut().unwrap();
        let stop_flag = shards.stop_flag_for_test(0);
        let (reached_tx, reached_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::channel();
        let marker = Arc::new(AtomicBool::new(false));

        shards.send_for_test(
            0,
            ShardTest::ArmAfterEmpty {
                reached: reached_tx,
                release: release_rx,
            },
        );
        reached_rx
            .recv_timeout(PATIENCE)
            .expect("shard must reach Empty barrier");

        shards.send_for_test(0, ShardTest::Mark(Arc::clone(&marker)));
        let shards = runtime.take_shards().unwrap();
        let shutdown_thread = thread::spawn(move || shards.shutdown(PATIENCE));

        let deadline = Instant::now() + PATIENCE;
        while !stop_flag.load(crate::sync::Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            stop_flag.load(Ordering::Acquire),
            "shutdown must publish stop flag"
        );
        release_tx.send(()).unwrap();

        let stopped = shutdown_thread.join().expect("shutdown thread");
        assert!(
            stopped.is_ok(),
            "shard shutdown must succeed cleanly: {:?}",
            stopped.err().map(|f| f.code)
        );
        assert!(
            marker.load(Ordering::Acquire),
            "final coordinator message queued before stop must run before clean shard join"
        );
    });
}

/// Review R5: a volatile QoS 0 delivery parked in the shard's line behind
/// `NeedCapacity` at shutdown MUST NOT turn clean shutdown into
/// `shard_shutdown_deadline`; the shard sheds it with an explicit
/// `qos0_dropped` journal entry and exits cleanly.
#[test]
fn a_shard_sheds_pending_qos0_behind_need_capacity_on_shutdown() {
    sharded(|runtime, directory| {
        let origin = mqttiumd_contract::pubsub::LiveOrigin::Volatile {
            publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                source: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                ingress_order: 42,
            },
        };
        let target = SessionId::new(9);
        runtime
            .shards
            .as_mut()
            .unwrap()
            .send_for_test(0, ShardTest::ParkQos0BehindNeedCapacity { origin, target });
        // Give the shard one turn to park the item behind NeedCapacity before stop.
        thread::sleep(Duration::from_millis(30));

        let shards = runtime.take_shards().unwrap();
        let stopped = shards.shutdown(Duration::from_millis(400));
        assert!(
            stopped.is_ok(),
            "shutdown with a message behind NeedCapacity must exit cleanly, got {:?}",
            stopped.err().map(|f| f.code)
        );

        let journal = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
        let dropped: Vec<serde_json::Value> = journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|e| e["kind"] == "qos0_dropped" && e["details"]["target"] == "9")
            .collect();
        assert_eq!(
            dropped.len(),
            1,
            "a parked message shed at shutdown must emit one qos0_dropped entry: {dropped:?}"
        );
    });
}

/// Review follow-up P1: more QoS 0 deliveries parked behind `NeedCapacity`
/// than one drain pass sheds (1,024), with the broker's cancellation set
/// before the shards are stopped, as production sets it. The shard sheds
/// every one of them with its own `qos0_dropped` entry before it exits: a
/// clean stop leaves no delivery unaccounted for.
#[test]
fn a_cancelled_shard_sheds_every_parked_qos0_beyond_one_drain_budget() {
    const PARKED: u64 = 1_025;
    sharded(|runtime, directory| {
        let shards = runtime.shards.as_mut().unwrap();
        for ingress_order in 0..PARKED {
            let origin = mqttiumd_contract::pubsub::LiveOrigin::Volatile {
                publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                    source: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(1),
                    },
                    ingress_order,
                },
            };
            shards.send_for_test(
                0,
                ShardTest::ParkQos0BehindNeedCapacity {
                    origin,
                    target: SessionId::new(9),
                },
            );
        }
        shards.cancel_for_test().store(true, Ordering::Relaxed);
        let shards = runtime.take_shards().unwrap();
        let stopped = shards.shutdown(PATIENCE);
        assert!(
            stopped.is_ok(),
            "a cancelled stop with parked QoS 0 must exit cleanly, got {:?}",
            stopped.err().map(|f| f.code)
        );
        let journal = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
        let origins: std::collections::BTreeSet<String> = journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|e| e["kind"] == "qos0_dropped" && e["details"]["target"] == "9")
            .map(|e| e["details"]["origin"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            origins.len() as u64,
            PARKED,
            "each parked QoS 0 delivery is shed with one qos0_dropped entry"
        );
    });
}

/// A committed inline claim parked in the shard's line behind
/// `NeedCapacity` at shutdown must not turn a clean stop into
/// `shard_shutdown_deadline`: the claim is a row of the store already
/// (an outbound record committed with its publication), so the stopping
/// shard drops its in-memory copy and the delivery is sent from the store
/// on the next connection (ADR 0066).
#[test]
fn a_shard_stops_cleanly_with_a_committed_inline_claim_behind_need_capacity() {
    use mqttiumd_contract::ids::{
        DeliveryId, OperationId, OperationSeq, PublicationId, PublicationSeq, Revision,
    };
    sharded(|runtime, _| {
        let (incarnation, epoch) = (runtime.incarnation, runtime.epoch);
        let source = LogicalOwnerId::new(0);
        let claim = mqttiumd_core::owner::DelegatedClaim {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, source, PublicationSeq::new(1)),
                index: 0,
            },
            target: SessionId::new(9),
            target_revision: Revision::new(1),
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(incarnation, epoch, source, OperationSeq::new(1)),
            packet_id: mqttiumd_contract::ids::OutboundPacketId::new(1).unwrap(),
            generation: ConnectionGeneration::new(1),
        };
        runtime
            .shards
            .as_mut()
            .unwrap()
            .send_for_test(0, ShardTest::ParkInlineBehindNeedCapacity { claim });
        // Give the shard one turn to park the claim behind NeedCapacity.
        thread::sleep(Duration::from_millis(30));

        let shards = runtime.take_shards().unwrap();
        let stopped = shards.shutdown(Duration::from_millis(400));
        assert!(
            stopped.is_ok(),
            "shutdown with a committed inline claim behind NeedCapacity must exit cleanly, got {:?}",
            stopped.err().map(|f| f.code)
        );
    });
}

/// Review coverage gap (inline-claim shutdown): a genuinely committed
/// inline claim, held in its shard behind `NeedCapacity` when the broker
/// stops on the log store, is dropped from memory by the stopping shard
/// and delivered from the store on the next connection (ADR 0066). A
/// second runtime reopens the same files; the persistent subscriber
/// resumes and receives the delivery once, with the packet identifier the
/// claim committed and its payload.
#[test]
fn a_committed_inline_claim_held_at_stop_is_delivered_once_after_reopen() {
    let directory = Directory::new();
    let one_shard = || TestWriter::ShardedLog(NonZeroUsize::new(1).unwrap());
    let topic_filter = vec![0, 1, 0, 0, 1, b't', 1];
    const PAYLOAD: &[u8] = b"held inline claim, payload of several bytes";
    let mut committed_packet_id = 0u16;
    with_runtime_at(
        &directory.0,
        128,
        128,
        one_shard(),
        Hooks::default(),
        |runtime, _| {
            let (subscriber, mut subscribed) = connected(runtime, b"held-inline-sub");
            let (publisher, mut publishing) = connected(runtime, b"held-inline-pub");
            runtime
                .packet(subscriber, 0x82, topic_filter.clone())
                .unwrap();
            assert_eq!(
                served_frame(runtime, &mut subscribed),
                (0x90, vec![0, 1, 0, 1])
            );
            let session = runtime.peers[&subscriber].session.unwrap();
            let deadline = Instant::now() + PATIENCE;
            while !runtime.shards.as_ref().unwrap().lease_is_eligible(session) {
                assert!(Instant::now() < deadline, "the lease was never published");
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            runtime
                .shards
                .as_mut()
                .unwrap()
                .send_for_test(0, ShardTest::HoldInlineBehindNeedCapacity);
            runtime
                .packet(
                    publisher,
                    0x32,
                    [&[0, 1, b't', 0, 1, 0][..], PAYLOAD].concat(),
                )
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
            let deadline = Instant::now() + PATIENCE;
            let held = loop {
                pump(runtime);
                let (reply, replied) = mpsc::sync_channel(1);
                runtime
                    .shards
                    .as_mut()
                    .unwrap()
                    .send_for_test(0, ShardTest::PendingInline(reply));
                let held = replied.recv_timeout(PATIENCE).unwrap();
                if !held.is_empty() || Instant::now() >= deadline {
                    break held;
                }
                thread::sleep(Duration::from_millis(5));
            };
            assert_eq!(
                held.len(),
                1,
                "the committed inline claim is not held in its shard: {held:?}"
            );
            committed_packet_id = held[0];
            subscribed
                .set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            let mut first = [0u8; 1];
            assert!(
                subscribed.peek(&mut first).is_err(),
                "the held claim reached the subscriber before the stop"
            );
        },
    );
    with_runtime_at(
        &directory.0,
        128,
        128,
        one_shard(),
        Hooks::default(),
        |runtime, _| {
            let (generation, mut subscribed) = peer(runtime);
            runtime
                .connect(generation, connect_packet(b"held-inline-sub"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(
                (kind, &body[..2]),
                (0x20, &[1, 0][..]),
                "the persistent session is not resumed"
            );
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(
                kind & 0xf6,
                0x32,
                "a QoS 1 PUBLISH is redelivered: {kind:#x}"
            );
            assert_eq!(&body[..3], &[0, 1, b't']);
            let [high, low] = committed_packet_id.to_be_bytes();
            assert_eq!(
                (&body[3..5], body[5], &body[6..]),
                (&[high, low][..], 0, PAYLOAD),
                "the redelivery has another packet identifier, properties or payload"
            );
            subscribed.write_all(&[0x40, 2, high, low]).unwrap();
            let deadline = Instant::now() + Duration::from_millis(500);
            subscribed
                .set_read_timeout(Some(Duration::from_millis(2)))
                .unwrap();
            let mut first = [0u8; 1];
            while Instant::now() < deadline {
                pump(runtime);
                assert!(
                    subscribed.peek(&mut first).is_err(),
                    "the held claim was delivered a second time"
                );
            }
            // The PUBACK retires the delivery in the store before the stop.
            until_within(runtime, PATIENCE, |r| {
                r.frames.is_empty() && r.owner.outbox_is_empty() && r.inflight.is_empty()
            });
        },
    );
    // A third run on the same files: the acknowledged delivery is gone.
    with_runtime_at(
        &directory.0,
        128,
        128,
        one_shard(),
        Hooks::default(),
        |runtime, _| {
            let (generation, mut subscribed) = peer(runtime);
            runtime
                .connect(generation, connect_packet(b"held-inline-sub"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(
                (kind, &body[..2]),
                (0x20, &[1, 0][..]),
                "the persistent session is not resumed a second time"
            );
            let deadline = Instant::now() + Duration::from_millis(500);
            subscribed
                .set_read_timeout(Some(Duration::from_millis(2)))
                .unwrap();
            let mut first = [0u8; 1];
            while Instant::now() < deadline {
                pump(runtime);
                assert!(
                    subscribed.peek(&mut first).is_err(),
                    "the acknowledged delivery was redelivered after a second reopen"
                );
            }
        },
    );
}

/// Serves the runtime until `condition` holds, waiting between passes on
/// the coordinator's wake-up, which the transports and the shards signal.
#[track_caller]
fn served_until(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        pump(runtime);
        if condition(runtime) {
            return;
        }
        assert!(Instant::now() < deadline, "the runtime never got there");
        runtime.wake.wait(Duration::from_millis(20));
    }
}

/// MQTT-4.3.2-3, MQTT-4.4.0-1: a PUBACK the subscriber sent before its
/// DISCONNECT is received, whatever the shard does with a later delivery
/// it can no longer write. The shard is held while the next message is
/// committed for the subscriber, the subscriber acknowledges the first
/// and disconnects, and the coordinator closes the connection; released,
/// the shard fails the write of the second PUBLISH before it reads the
/// acknowledgement. The acknowledgement still finishes the first
/// delivery before the detach completes: the resumed session receives
/// the second message only.
#[test]
fn a_puback_routed_before_a_disconnect_survives_a_later_failed_publish() {
    const CLIENT: &[u8] = b"routed-ack-sub";
    sharded_on(1, |runtime, _| {
        let (first, mut subscribed) = connected(runtime, CLIENT);
        let (publisher, mut publishing) = connected(runtime, b"routed-ack-pub");
        runtime
            .packet(first, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(
            served_frame(runtime, &mut subscribed),
            (0x90, vec![0, 1, 0, 1])
        );
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
        let (kind, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(kind & 0xf6, 0x32, "not a QoS 1 PUBLISH: {kind:#x}");
        assert_eq!(body[6..], [7]);
        let packet_id = [body[3], body[4]];
        let (reached, at_hold) = mpsc::sync_channel(1);
        let (release, held) = mpsc::channel();
        runtime.shards.as_mut().unwrap().send_for_test(
            0,
            ShardTest::Hold {
                reached,
                release: held,
            },
        );
        at_hold.recv_timeout(PATIENCE).unwrap();
        // The second message is committed for the subscriber while the
        // shard is held: its delivery waits on the shard's lane.
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 2, 0, 8])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 2]));
        for _ in 0..20 {
            pump(runtime);
            thread::sleep(Duration::from_millis(5));
        }
        // The PUBACK reaches the shard's inbox before the DISCONNECT
        // reaches the coordinator: the task reads them in this order.
        subscribed
            .write_all(&[0x40, 2, packet_id[0], packet_id[1], 0xe0, 0])
            .unwrap();
        served_until(runtime, |r| {
            r.peers.get(&first).is_none_or(|peer| {
                peer.cold
                    .as_ref()
                    .is_some_and(|cold| cold.shard_detached.is_some())
            })
        });
        release.send(()).unwrap();
        served_until(runtime, |r| !r.peers.contains_key(&first));
        let (second, mut resumed) = peer(runtime);
        runtime.connect(second, connect_packet(CLIENT)).unwrap();
        served_until(runtime, |r| r.session_requests.is_empty());
        let (kind, body) = served_frame(runtime, &mut resumed);
        assert_eq!((kind, &body[..2]), (0x20, &[1, 0][..]), "not resumed");
        let (kind, body) = served_frame(runtime, &mut resumed);
        assert_eq!(kind & 0xf0, 0x30, "not a PUBLISH: {kind:#x}");
        assert_eq!(
            body[6..],
            [8],
            "the acknowledged first message was delivered again (dup: {})",
            kind & 0x08 != 0
        );
    });
}

/// MQTT-4.6.0-5: a claim committed for a connection that ended is sent on
/// the next one after the message that connection owes again. The shard
/// keeps the claim of the second message, as a full effect box makes it do,
/// while the subscriber leaves without acknowledging the first. Then it
/// reads the attach of the next connection in the pass that takes the claim.
#[test]
fn a_claim_held_over_a_reconnection_follows_the_message_sent_again() {
    const CLIENT: &[u8] = b"held-claim-sub";
    sharded_on(1, |runtime, _| {
        let (first, mut subscribed) = connected(runtime, CLIENT);
        let (publisher, mut publishing) = connected(runtime, b"held-claim-pub");
        runtime
            .packet(first, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(
            served_frame(runtime, &mut subscribed),
            (0x90, vec![0, 1, 0, 1])
        );
        let session = runtime.peers[&first].session.unwrap();
        let ask = |runtime: &mut Runtime<'_>, test| {
            runtime.shards.as_mut().unwrap().send_for_test(0, test);
        };
        let eligible = |r: &Runtime<'_>| r.shards.as_ref().unwrap().lease_is_eligible(session);
        served_until(runtime, eligible);
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, b'A'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 1]));
        let (kind, body) = served_frame(runtime, &mut subscribed);
        assert_eq!((kind & 0xf6, body[6]), (0x32, b'A'));

        served_until(runtime, eligible);
        ask(runtime, ShardTest::HoldInlineBehindNeedCapacity);
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 2, 0, b'B'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing), (0x40, vec![0, 2]));
        let deadline = Instant::now() + PATIENCE;
        loop {
            pump(runtime);
            let (reply, replied) = mpsc::sync_channel(1);
            ask(runtime, ShardTest::PendingInline(reply));
            if replied.recv_timeout(PATIENCE).unwrap().len() == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "the second message has no claim");
        }

        drop(subscribed);
        served_until(runtime, |r| !r.peers.contains_key(&first));
        let (reached, at_hold) = mpsc::sync_channel(1);
        let (release, held) = mpsc::channel();
        ask(
            runtime,
            ShardTest::Hold {
                reached,
                release: held,
            },
        );
        at_hold.recv_timeout(PATIENCE).unwrap();
        ask(runtime, ShardTest::ReleaseHeldInline);
        let room = |r: &Runtime<'_>| r.shards.as_ref().unwrap().coordinator_lane_room(0);
        let before = room(runtime);
        let (second, mut resumed) = peer(runtime);
        runtime.connect(second, connect_packet(CLIENT)).unwrap();
        // The attach is the next message of the lane.
        served_until(runtime, |r| room(r) < before);
        release.send(()).unwrap();

        let (kind, body) = served_frame(runtime, &mut resumed);
        assert_eq!((kind, &body[..2]), (0x20, &[1, 0][..]), "not resumed");
        let sent: Vec<_> = (0..2)
            .map(|_| {
                let (kind, body) = served_frame(runtime, &mut resumed);
                (kind, body[6])
            })
            .collect();
        assert_eq!(
            sent.iter().map(|&(_, payload)| payload).collect::<Vec<_>>(),
            b"AB",
            "the later message was sent before the one owed again: {sent:x?}"
        );
    });
}

/// One client publishes at QoS 1, 0 and 1 on a topic, and the shard of the
/// readers takes all it is sent for that in one pass: it keeps the order,
/// between the claims and the messages at QoS 0 as well.
#[test]
fn a_shard_keeps_the_order_of_what_it_takes_in_one_pass() {
    sharded_on(1, |runtime, _| {
        let (publisher, mut publishing) = connected(runtime, b"order-pub");
        let readers = [(&b"order-zero"[..], 0), (b"order-one", 1)].map(|(id, qos)| {
            let (generation, mut socket) = connected(runtime, id);
            runtime
                .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', qos])
                .unwrap();
            let granted = served_frame(runtime, &mut socket);
            assert_eq!(granted, (0x90, vec![0, 1, 0, qos]));
            let session = runtime.peers[&generation].session.unwrap();
            if qos == 1 {
                served_until(runtime, |r| {
                    r.shards.as_ref().unwrap().lease_is_eligible(session)
                });
            }
            (qos, socket)
        });
        let (reached, at_hold) = mpsc::sync_channel(1);
        let (release, held) = mpsc::channel();
        runtime.shards.as_mut().unwrap().send_for_test(
            0,
            ShardTest::Hold {
                reached,
                release: held,
            },
        );
        at_hold.recv_timeout(PATIENCE).unwrap();
        for (header, body) in [
            (0x32, vec![0, 1, b't', 0, 1, 0, b'1']),
            (0x30, vec![0, 1, b't', 0, b'2']),
            (0x32, vec![0, 1, b't', 0, 2, 0, b'3']),
        ] {
            runtime.packet(publisher, header, body).unwrap();
        }
        for id in [1, 2] {
            let answer = served_frame(runtime, &mut publishing);
            assert_eq!(answer, (0x40, vec![0, id]));
        }
        served_until(runtime, |r| !r.owner.queued_qos0_ready());
        pump(runtime);
        release.send(()).unwrap();
        for (qos, mut socket) in readers {
            let sent = [(); 3].map(|()| served_frame(runtime, &mut socket).1.pop().unwrap());
            assert_eq!(sent, *b"123", "QoS {qos}");
        }
    });
}
