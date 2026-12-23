//! A retained QoS 0 PUBLISH whose store command a resolution fenced
//! (ADR 0071) never executed. Its publisher gets no answer to it (QoS 0),
//! and the retained mutation is still owed: an empty payload removes the
//! retained message of its topic (MQTT 5 [MQTT-3.3.1-6]; MQTT 3.1.1
//! [MQTT-3.3.1-7] removes it even where the new QoS 0 value is
//! discarded). On the real writer and SQLite store, a fresh subscriber
//! must not receive the value the clear replaced.
use super::*;
use mqttiumd_contract::outcome::RejectReason;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

/// The retained QoS 0 command the owner's box holds, not yet dispatched.
fn pending_retained(runtime: &Runtime<'_>) -> (EffectId, OperationId) {
    runtime
        .owner
        .outbox()
        .pending()
        .find_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::RetainedQos0(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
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
}

/// A real resolution reaches the writer before the command's `Persist`:
/// its durable fence proves that the command never executed. Its answer
/// is applied to the owner.
fn fence_pending_retained(runtime: &mut Runtime<'_>) {
    let (effect, operation) = pending_retained(runtime);
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let ControlResponse::Lifecycle { reply, .. } = next_control_reply(runtime) else {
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
            reply,
        })
        .unwrap();
    runtime.drain_inputs().unwrap();
}

/// Every deadline the runtime has armed, brought forward and stepped.
fn deadlines_now(runtime: &mut Runtime<'_>) {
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
        // Stepped on the owner, so that its command waits in the box.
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
                topic: SharedBytes::copy_from(b"r", 1).unwrap(),
                payload: SharedBytes::copy_from(b"", 0).unwrap(),
            },
        };
        // It waits while the owner still holds the answer of the seed.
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

/// The publisher of a fenced retained message ends its session: the message
/// is dropped when its delay ends. That step alone lets go the retained
/// message of another client, which waited behind it: no answer and no
/// other packet comes to wake it.
#[test]
fn a_fenced_retained_message_that_is_dropped_wakes_the_next_one() {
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
        step_retained(runtime, gone, b"r", b"a");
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
}
