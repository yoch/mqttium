//! A retained QoS 0 PUBLISH whose store command a resolution fenced
//! (ADR 0071) never executed. Its publisher gets no answer to it (QoS 0),
//! and the retained mutation is still owed: an empty payload removes the
//! retained message of its topic (MQTT 5 [MQTT-3.3.1-6]; MQTT 3.1.1
//! [MQTT-3.3.1-7] removes it even where the new QoS 0 value is
//! discarded). On the real writer and SQLite store, a fresh subscriber
//! must not receive the value the clear replaced.
use super::external_release::connected;
use super::lifecycle_tables::{group, queue_expiries, quiet_connect, sample, settle};
use super::qos0_order::{client, leave, payloads, publish, subscribe};
use super::*;
use crate::session_time::testing::FakeClock;
use mqttiumd_contract::outcome::RejectReason;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

/// A retained QoS 0 command the owner's box holds, not yet dispatched,
/// behind `older` others.
fn pending_retained(runtime: &Runtime<'_>, older: usize) -> (EffectId, OperationId) {
    runtime
        .owner
        .outbox()
        .pending()
        .filter_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::RetainedQos0(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
        .nth(older)
        .expect("a retained QoS 0 command waits in the box")
}

/// A retained QoS 0 PUBLISH from `publisher`, stepped on the owner, so that
/// its command waits in the box.
pub(super) fn step_retained(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    topic: &[u8],
    payload: &[u8],
) {
    let source = runtime.peers.get_mut(&publisher).unwrap();
    source.ingress += 1;
    let ingress_order = source.ingress;
    let mut input = Input::Packet {
        connection: publisher,
        ingress_order,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            qos: mqttiumd_contract::packet::Qos::AtMostOnce,
            retain: true,
            dup: false,
            packet_id: None,
            topic: SharedBytes::copy_from(topic, topic.len()).unwrap(),
            payload: SharedBytes::copy_from(payload, payload.len()).unwrap(),
        },
    };
    // It waits while the owner still holds the answer of an earlier one.
    let deadline = Instant::now() + PATIENCE;
    loop {
        match runtime.owner.step(input, TURN) {
            StepOutcome::Applied { .. } => break,
            StepOutcome::NeedCapacity { input: back, .. } if Instant::now() < deadline => {
                input = back;
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            outcome => panic!("{outcome:?}"),
        }
    }
    // As the runtime does after each of its own steps.
    if let Some(batch) = runtime.owner.take_last_delegated_qos0()
        && let Some(shards) = runtime.shards.as_mut()
    {
        shards.send_qos0(batch);
    }
}

/// A SUBSCRIBE to `filter` at QoS 1, stepped on the owner: its command waits
/// in the box behind the others.
pub(super) fn step_subscribe(
    runtime: &mut Runtime<'_>,
    subscriber: ConnectionGeneration,
    filter: &[u8],
) {
    use mqttiumd_contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
    let source = runtime.peers.get_mut(&subscriber).unwrap();
    source.ingress += 1;
    let filter = SubscriptionFilter {
        filter: SharedBytes::copy_from(filter, filter.len()).unwrap(),
        qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
    };
    let input = Input::Packet {
        connection: subscriber,
        ingress_order: source.ingress,
        packet: InboundPacket::Subscribe {
            denied: 0,
            packet_id: mqttiumd_contract::ids::InboundPacketId::new(1).unwrap(),
            filters: FilterList::copy_from(&[filter]).unwrap(),
        },
    };
    let outcome = runtime.owner.step(input, TURN);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
}

/// The runtime reads the end of the delays of what was fenced.
pub(super) fn delays_end(runtime: &mut Runtime<'_>) {
    runtime
        .due_deadlines_at(Instant::now() + Duration::from_secs(3600))
        .unwrap();
    runtime.drain_inputs().unwrap();
}

/// A real resolution reaches the writer before the command's `Persist`:
/// its durable fence proves that the command never executed. Its answer
/// is applied to the owner.
pub(super) fn fence_pending_retained(runtime: &mut Runtime<'_>) {
    refuse_pending_retained(runtime, RejectReason::Fenced);
}

/// The same, and the owner is told `reason`.
pub(super) fn refuse_pending_retained(runtime: &mut Runtime<'_>, reason: RejectReason) {
    refuse_retained(runtime, 0, reason);
}

/// The same for the command behind `older` others.
pub(super) fn refuse_retained(runtime: &mut Runtime<'_>, older: usize, reason: RejectReason) {
    let (effect, operation) = pending_retained(runtime, older);
    let resolution = ControlRequest::Lifecycle(
        OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
        crate::writer::ReplyPermit::none(),
    );
    assert!(runtime.writer.try_send_control(resolution).is_ok());
    let answer = if runtime.writer.is_direct() {
        runtime.writer.try_recv_control().unwrap()
    } else {
        next_control_reply(runtime)
    };
    let ControlResponse::Lifecycle { reply, .. } = answer else {
        panic!("actual writer fence result")
    };
    assert_eq!(
        reply,
        StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
    );
    runtime
        .queue(Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)),
        })
        .unwrap();
    runtime.drain_inputs().unwrap();
}

/// Every deadline the runtime has armed, brought forward and stepped.
pub(super) fn deadlines_now(runtime: &mut Runtime<'_>) {
    let tokens: Vec<_> = runtime.timers.keys().collect();
    for token in tokens {
        let outcome = runtime.owner.step(
            Input::Deadline {
                token,
                now: LogicalTime::new(0),
            },
            TURN,
        );
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
    }
}

fn retained_topics(directory: &Path) -> Vec<Vec<u8>> {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .retained
        .into_keys()
        .collect()
}

/// The next frame `client` reads within 300 ms of serving the runtime.
fn next_frame(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_millis(300);
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the subscriber's connection closed"),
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

/// A retained value, then an empty retained QoS 0 PUBLISH on its topic
/// whose command is fenced: once the runtime rests, the topic holds no
/// retained message and a new subscriber receives none.
#[test]
fn a_fenced_retained_qos0_clear_still_removes_the_retained_value() {
    with_runtime(128, |runtime, directory| {
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"fenced-retained-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);
        // Retained QoS 0 "old" on `r`.
        runtime
            .packet(publisher, 0x31, vec![0, 1, b'r', 0, b'o', b'l', b'd'])
            .unwrap();
        until(runtime, |_| retained_topics(directory) == [b"r".to_vec()]);
        // Retained QoS 0, empty: the clear of `r`, fenced.
        step_retained(runtime, publisher, b"r", b"");
        fence_pending_retained(runtime);
        for _ in 0..3 {
            deadlines_now(runtime);
            let deadline = Instant::now() + Duration::from_millis(200);
            while Instant::now() < deadline {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
        }
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"fenced-retained-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b'r', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
        let frame = next_frame(runtime, &mut receiver);
        assert!(
            frame.is_none(),
            "a new subscriber receives the retained value a clear removed: {frame:?}"
        );
        assert!(
            retained_topics(directory).is_empty(),
            "the store keeps the retained value a clear removed"
        );
    });
}

/// A fenced retained message waits for its second issue. Everybody else goes on
/// meanwhile: a retained message of another client, at QoS 0 and on another
/// topic, a message at QoS 1 of a third one, a SUBSCRIBE, and a retained
/// message of the same topic, which ends it.
#[test]
fn a_fenced_retained_message_holds_nobody() {
    for same_topic in [false, true] {
        in_both_modes(|mode, runtime, directory, _| {
            let label = format!("{mode}, same topic {same_topic}");
            let (other, _sending) = client(runtime, b"other", 8);
            let (third, mut acknowledged) = client(runtime, b"third", 8);
            let (asking, mut asked) = client(runtime, b"asking", 8);
            let _publisher = a_newer_value_is_fenced(runtime, directory);
            publish(runtime, other, 0x31, b's', b'c');
            if same_topic {
                publish(runtime, other, 0x31, b'r', b'd');
            }
            publish(runtime, third, 0x32, b'v', 1);
            subscribe(runtime, asking, b'r', 0);
            assert_eq!(served_frame(runtime, &mut acknowledged).0, 0x40, "{label}");
            assert_eq!(served_frame(runtime, &mut asked).0, 0x90, "{label}");
            // The value of the topic, then the one that was kept.
            let (before, after) = if same_topic { ("d", "") } else { ("a", "b") };
            assert_eq!(payloads(runtime, &mut asked, 1, false), before, "{label}");
            assert!(runtime.deferred_inputs.is_empty(), "{label}: one waits");
            assert_eq!(retained_topics(directory), [b"r", b"s"], "{label}");
            delays_end(runtime);
            until(runtime, |r| r.inflight.is_empty());
            let had = payloads(runtime, &mut asked, after.len(), false);
            assert_eq!(had, after, "{label}");
            assert!(next_frame(runtime, &mut asked).is_none(), "{label}");
            let (late, mut reading) = client(runtime, b"late", 8);
            subscribe(runtime, late, b'r', 0);
            let value = payloads(runtime, &mut reading, 1, false);
            assert_eq!(value, format!("{before}{after}")[after.len()..], "{label}");
        });
    }
}

/// The publisher of a fenced retained message ends its session: the message
/// is dropped when its delay ends. That step alone lets go the retained
/// message of another client, which waited for the room of its payload: no
/// answer and no other packet comes to wake it.
#[test]
fn a_fenced_retained_message_that_is_dropped_gives_its_room_to_the_next_one() {
    PAYLOAD_BYTES.with(|bytes| bytes.set(8));
    with_runtime(128, |runtime, directory| {
        let (gone, mut leaving) = peer(runtime);
        let connect = codec::Connect {
            expiry: SessionExpiry::OnDisconnect,
            ..connect_packet(b"fenced-retained-gone")
        };
        runtime.connect(gone, connect).unwrap();
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"fenced-retained-next"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(served_frame(runtime, &mut leaving).0, 0x20);
        assert_eq!(served_frame(runtime, &mut sender).0, 0x20);
        // Nothing else waits: the read of the Wills made at the start is over.
        until(runtime, |r| {
            !r.owner.will_discovery_owed() && !r.owner.will_status().reading
        });
        step_retained(runtime, gone, b"r", b"12345678");
        fence_pending_retained(runtime);
        runtime
            .packet(publisher, 0x31, vec![0, 1, b's', 0, b'b'])
            .unwrap();
        runtime.packet(gone, 0xe0, vec![]).unwrap();
        until(runtime, |r| {
            r.sessions.len() == 1 && r.lifecycle_inflight.is_empty()
        });
        for _ in 0..50 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(runtime.deferred_inputs.len(), 1, "it waits");
        runtime
            .due_deadlines_at(Instant::now() + Duration::from_secs(3600))
            .unwrap();
        until(runtime, |r| r.deferred_inputs.is_empty());
        until(runtime, |_| retained_topics(directory) == [b"s".to_vec()]);
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(4 << 20));
}

/// Without shards and with two, on a clock the test moves.
fn in_both_modes(test: impl Fn(&str, &mut Runtime<'_>, &Path, &FakeClock)) {
    for shards in [None, NonZeroUsize::new(2)] {
        let clock = Arc::new(FakeClock::new(sample(0)));
        let writer = match shards {
            None => TestWriter::Single(clock.clone()),
            Some(count) => TestWriter::ShardedClock(count, clock.clone()),
        };
        with_runtime_layout(128, writer, Hooks::default(), |runtime, directory| {
            test(&format!("shards {shards:?}"), runtime, directory, &clock);
        });
    }
}

/// `r` holds "a", and the command that stores "b" was fenced: its publisher.
fn a_newer_value_is_fenced(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (ConnectionGeneration, TcpStream) {
    let (publisher, publishing) = client(runtime, b"publisher", 8);
    publish(runtime, publisher, 0x31, b'r', b'a');
    until(runtime, |_| retained_topics(directory) == [b"r".to_vec()]);
    step_retained(runtime, publisher, b"r", b"b");
    fence_pending_retained(runtime);
    until(runtime, |r| r.inflight.is_empty());
    (publisher, publishing)
}

/// The delay of the fenced command ends now, with a session command open that
/// changes the routes: the command stays kept.
fn its_delay_ends(runtime: &mut Runtime<'_>, label: &str) -> DeadlineToken {
    assert!(
        runtime.owner.lifecycle_mutates_routes(),
        "{label}: none open"
    );
    let token = runtime
        .timers
        .keys()
        .find(|token| runtime.owner.retained_kept_until(*token))
        .expect("a fenced retained command is kept");
    runtime
        .queue(Input::Deadline {
            token,
            now: LogicalTime::new(0),
        })
        .unwrap();
    runtime.drain_inputs().unwrap();
    assert!(runtime.owner.retained_kept_until(token), "{label}: gone");
    token
}

/// A new subscriber reads the value the fenced command was to store.
fn the_newer_value_is_kept(runtime: &mut Runtime<'_>, label: &str) {
    let (late, mut reading) = client(runtime, b"late", 8);
    subscribe(runtime, late, b'r', 0);
    let value = payloads(runtime, &mut reading, 1, false);
    assert_eq!(value, "b", "{label}");
}

/// The end of a session that holds a subscription moves the route revision
/// a retained command names. A fenced one whose delay ends while that end is
/// with the writer waits for it, then goes, ahead of the packets that wait
/// with it: neither waits for the other, and all of them are served.
#[test]
fn a_fenced_retained_message_an_ending_session_and_an_unsubscribe_are_all_served() {
    for expires in [false, true] {
        in_both_modes(|mode, runtime, directory, clock| {
            let label = format!("{mode}, expires {expires}");
            let (gone, mut going) = peer(runtime);
            let session = |clean_start| codec::Connect {
                expiry: SessionExpiry::After(if expires { 1 } else { 600 }),
                clean_start,
                ..quiet_connect(b"gone")
            };
            runtime.connect(gone, session(false)).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut going).0, 0x20);
            subscribe(runtime, gone, b'x', 0);
            assert_eq!(served_frame(runtime, &mut going).0, 0x90);
            runtime.close(gone, "test_lost").unwrap();
            settle(runtime);
            let (other, mut unsubscribed) = client(runtime, b"other", 8);
            subscribe(runtime, other, b'u', 0);
            assert_eq!(served_frame(runtime, &mut unsubscribed).0, 0x90);
            let (publisher, mut publishing) = a_newer_value_is_fenced(runtime, directory);
            let submitted = || -> Vec<String> {
                journal_records(directory)
                    .into_iter()
                    .filter(|row| row["kind"] == "command_submitted")
                    .map(|row| row["command_kind"].as_str().unwrap().to_string())
                    .collect()
            };
            let before = submitted().len();

            runtime.hold_effects = true;
            let (again, _opening) = peer(runtime);
            if expires {
                queue_expiries(runtime, clock, 1);
            } else {
                runtime.connect(again, session(true)).unwrap();
            }
            until(runtime, |r| r.owner.lifecycle_count() == 1);
            runtime
                .packet(other, 0xa2, vec![0, 2, 0, 0, 1, b'u'])
                .unwrap();
            its_delay_ends(runtime, &label);
            runtime.hold_effects = false;
            until(runtime, |r| {
                r.deferred_inputs.is_empty() && r.inflight.is_empty() && r.owner.outbox_is_empty()
            });
            assert_eq!(
                submitted()[before..],
                ["SessionLifecycle", "RetainedQoS0", "Subscriptions"],
                "{label}"
            );
            assert_eq!(
                served_frame(runtime, &mut unsubscribed).0,
                0xb0,
                "{label}: the UNSUBSCRIBE"
            );
            publish(runtime, publisher, 0x32, b'v', 1);
            assert_eq!(
                served_frame(runtime, &mut publishing).0,
                0x40,
                "{label}: a PUBLISH after them"
            );
            the_newer_value_is_kept(runtime, &label);
        });
    }
}

/// A fenced retained message whose delay ends while no receipt is left for a
/// publication waits for one, alone or ahead of a PUBLISH that waits
/// already. No other answer of the store has it tried again: a collection of
/// receipts does.
#[test]
fn a_fenced_retained_message_that_waits_for_a_receipt_goes_with_a_collection() {
    use mqttiumd_contract::receipts::{RECEIPT_DATA_WINDOW, RECEIPT_OPEN_PART};
    let mode = crate::writer::StorageMode::Volatile {
        snapshot_interval: None,
    };
    for behind in [0, 1] {
        super::settled_wait::with_settling_store(Limits::BOUNDED, mode, |runtime, _| {
            // Receipts are kept from the store's first operation or not at all.
            runtime.queue(Input::MaintainReceipts).unwrap();
            until(runtime, |r| r.owner.collection_ready());
            runtime.hold_receipts_collected = true;
            let (leaving, _left) = client(runtime, b"leaving", 8);
            let (busy, _answers) = client(runtime, b"busy", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            publish(runtime, publisher, 0x31, b'r', b'a');
            super::qos0_order::settle(runtime);
            step_retained(runtime, publisher, b"r", b"b");
            fence_pending_retained(runtime);
            // The three opens are of the part kept for them.
            let last = RECEIPT_DATA_WINDOW - RECEIPT_OPEN_PART + 3;
            let used = |r: &Runtime<'_>| r.owner.receipt_status().expect("receipts are kept").1;
            let mut id = 0;
            while used(runtime) < last {
                // Eight unanswered: one counts until its PUBACK is written.
                let full = last.min(used(runtime) + 8);
                for _ in used(runtime)..full {
                    id += 1;
                    runtime.packet(busy, 0x32, publish_body(id)).unwrap();
                }
                let deadline = Instant::now() + PATIENCE;
                while used(runtime) < full
                    || !runtime.inflight.is_empty()
                    || !runtime.frames.is_empty()
                {
                    assert!(Instant::now() < deadline, "publication {id}");
                    pump(runtime);
                }
            }
            if behind == 1 {
                runtime.packet(busy, 0x32, publish_body(id + 1)).unwrap();
            }
            until(runtime, |r| r.deferred_inputs.len() >= behind);
            runtime
                .due_deadlines_at(Instant::now() + Duration::from_secs(3600))
                .unwrap();
            until(runtime, |r| r.deferred_inputs.len() == behind + 1);
            let first = |r: &Runtime<'_>| {
                matches!(r.deferred_inputs.front(), Some(Input::Deadline { token, .. })
                    if r.owner.retained_kept_until(*token))
            };
            assert!(first(runtime), "the retained message goes first");
            DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
            runtime.close(leaving, "test_lost").unwrap();
            settle(runtime);
            assert!(first(runtime) && runtime.deferred_inputs.len() == behind + 1);
            assert_eq!(DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get), 0);
            runtime.hold_receipts_collected = false;
            for held in std::mem::take(&mut runtime.held_results) {
                runtime.queue(held).unwrap();
            }
            until(runtime, |r| r.deferred_inputs.is_empty());
            the_newer_value_is_kept(runtime, &format!("{behind} behind it"));
        });
    }
}

/// Clients that connect, subscribe and leave without a pause keep commands that
/// change the routes waiting at every instant. A fenced retained command has
/// its turn all the same: it waits at the head of what waits for them.
#[test]
fn a_fenced_retained_message_has_its_turn_among_clients_that_come_and_go() {
    in_both_modes(|mode, runtime, directory, _| {
        runtime.set_limits(Limits::new(64));
        // Each has a subscription, so that its end changes the routes.
        let mut here = VecDeque::new();
        for n in 0..24 {
            let name = format!("leaving-{n}");
            let ends = SessionExpiry::OnDisconnect;
            let (generation, mut socket) = connected(runtime, name.as_bytes(), ends);
            subscribe(runtime, generation, b'x', 0);
            assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
            here.push_back((generation, socket));
        }
        let _publisher = a_newer_value_is_fenced(runtime, directory);
        let mut kept = None;
        let mut groups = 0;
        while kept.is_none_or(|token| runtime.owner.retained_kept_until(token)) {
            assert!(!here.is_empty(), "{mode}: no turn in {groups} groups");
            let mut coming = Vec::new();
            for n in 0..4 {
                let (generation, socket) = peer(runtime);
                let connect = codec::Connect {
                    expiry: SessionExpiry::OnDisconnect,
                    ..quiet_connect(format!("passing-{}-{n}", here.len()).as_bytes())
                };
                runtime.connect(generation, connect).unwrap();
                coming.push(socket);
            }
            for (generation, _socket) in here.drain(..4) {
                runtime.close(generation, "test_lost").unwrap();
            }
            group(runtime);
            if kept.is_some() {
                groups += 1;
            } else if runtime.owner.lifecycle_mutates_routes() {
                kept = Some(its_delay_ends(runtime, mode));
            }
        }
        assert!(groups <= 2, "{mode}: its turn came after {groups} groups");
        the_newer_value_is_kept(runtime, mode);
    });
}

/// Two messages of a topic are fenced, and their delays end while the end of a
/// session with a subscription is open. Both wait for its answer, the older at
/// the head, and go then in one turn: the second does not wait for another
/// delay.
#[test]
fn the_fenced_messages_of_a_topic_go_in_one_turn_in_their_order() {
    in_both_modes(|mode, runtime, directory, _| {
        let ends = SessionExpiry::OnDisconnect;
        let (leaving, mut left) = connected(runtime, b"leaving", ends);
        subscribe(runtime, leaving, b'x', 0);
        assert_eq!(served_frame(runtime, &mut left).0, 0x90);
        let (publisher, _publishing) = a_newer_value_is_fenced(runtime, directory);
        step_retained(runtime, publisher, b"r", b"c");
        fence_pending_retained(runtime);
        let kept = |r: &Runtime<'_>| -> Vec<_> {
            let mut kept: Vec<_> = r.timers.keys().collect();
            kept.retain(|token| r.owner.retained_kept_until(*token));
            kept.sort_unstable();
            kept
        };
        let tokens = kept(runtime);
        assert_eq!(tokens.len(), 2, "{mode}");
        runtime.hold_effects = true;
        runtime.close(leaving, "test_lost").unwrap();
        until(runtime, |r| r.owner.lifecycle_mutates_routes());
        for &token in &tokens {
            let now = LogicalTime::new(0);
            runtime.queue(Input::Deadline { token, now }).unwrap();
        }
        runtime.drain_inputs().unwrap();
        assert_eq!(kept(runtime), tokens, "{mode}: they wait");
        runtime.hold_effects = false;
        until(runtime, |r| {
            r.deferred_inputs.is_empty() && r.inflight.is_empty() && r.owner.outbox_is_empty()
        });
        assert_eq!(kept(runtime), [], "{mode}: one waits for another delay");
        let (late, mut reading) = client(runtime, b"late", 8);
        subscribe(runtime, late, b'r', 0);
        assert_eq!(payloads(runtime, &mut reading, 1, false), "c", "{mode}");
    });
}

/// The receiver of a fenced retained message comes back and unsubscribes
/// before the second issue. Its UNSUBACK sent, that filter brings it nothing
/// more (MQTT-3.10.4-2). Another one that matches the topic still brings the
/// message, once, with RETAIN as that one asks. A later message is received
/// in both cases.
#[test]
fn a_fenced_retained_message_is_not_stored_for_a_filter_removed_since() {
    /// The option Retain As Published.
    const AS_PUBLISHED: u8 = 0x08;
    let seen = std::cell::RefCell::new(Vec::new());
    for (other, expected) in [
        (b'u', &[(0x30, b'c')][..]),
        (b'+', &[(0x30, b'b'), (0x30, b'c')][..]),
    ] {
        in_both_modes(|mode, runtime, _, _| {
            let label = format!("{mode}, the other filter {:?}", char::from(other));
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            let (receiver, mut receiving) = client(runtime, b"receiver", 8);
            for (filter, options) in [(b'r', AS_PUBLISHED), (other, 0)] {
                subscribe(runtime, receiver, filter, options);
                assert_eq!(served_frame(runtime, &mut receiving).0, 0x90, "{label}");
            }
            leave(runtime, receiver);
            step_retained(runtime, publisher, b"r", b"b");
            fence_pending_retained(runtime);
            let (receiver, mut receiving) = client(runtime, b"receiver", 8);
            runtime
                .packet(receiver, 0xa2, vec![0, 2, 0, 0, 1, b'r'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut receiving).0, 0xb0, "{label}");
            let kept = |r: &Runtime<'_>| r.timers.keys().find(|t| r.owner.retained_kept_until(*t));
            let token = kept(runtime).expect("a fenced retained command is kept");
            let now = LogicalTime::new(0);
            runtime.queue(Input::Deadline { token, now }).unwrap();
            until(runtime, |r| kept(r).is_none() && r.inflight.is_empty());
            publish(runtime, publisher, 0x30, b'u', b'c');
            let mut read = Vec::new();
            while read.last().is_none_or(|(_, payload)| *payload != b'c') {
                let (header, body) = served_frame(runtime, &mut receiving);
                read.push((header, *body.last().unwrap()));
            }
            seen.borrow_mut().push((label, read, expected));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read, expected)| read != expected);
    assert!(wrong.is_empty(), "{wrong:#?}");
}
