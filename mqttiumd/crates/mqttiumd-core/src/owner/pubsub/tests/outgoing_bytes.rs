//! What the messages on their way out count (`LiveMessage::bytes`,
//! `carried_bytes`), and the bound on it.
use super::*;
use crate::contract::ids::EffectSeq;

/// A message to a topic of `topic` bytes, with a payload of `payload`.
fn message(order: u64, topic: usize, payload: usize) -> LiveMessage {
    LiveMessage {
        origin: Qos0Origin::Volatile {
            publication: VolatilePublicationId {
                source: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                ingress_order: order,
            },
        },
        topic: SharedBytes::copy_from(&vec![b't'; topic], topic).unwrap(),
        payload: SharedBytes::copy_from(&vec![b'p'; payload], payload).unwrap(),
        expiry: None,
        properties: None,
    }
}

fn place(shared: &alloc::sync::Arc<QueuedMessage>, receiver: u64) -> Volatile {
    Volatile {
        shared: shared.clone(),
        target: SessionId::new(receiver),
        connection: Some(ConnectionKey {
            session: SessionId::new(receiver),
            generation: ConnectionGeneration::new(receiver),
        }),
        retain: false,
    }
}

/// What `places` count: a part each, and once the payload of each message.
fn recount<'a>(places: impl Iterator<Item = &'a alloc::sync::Arc<QueuedMessage>>) -> u64 {
    let mut seen = Vec::new();
    let mut bytes = 0;
    for shared in places {
        bytes += shared.message.bytes(1);
        if seen.contains(&alloc::sync::Arc::as_ptr(shared)) {
            bytes -= shared.message.payload.len() as u64;
        }
        seen.push(alloc::sync::Arc::as_ptr(shared));
    }
    bytes
}

fn check(queue: &VolatileQueue) {
    let parked = || {
        let lanes = queue.lanes.values();
        lanes.flat_map(|lane| lane.parked.iter().map(|item| &item.shared))
    };
    let in_flight = queue.inflight.values().filter_map(|item| match &item.held {
        Held::Shared(shared) => Some(shared),
        Held::Alone(_) => None,
    });
    let alone: u64 = queue
        .inflight
        .values()
        .map(|item| match item.held {
            Held::Alone(bytes) => bytes,
            Held::Shared(_) => 0,
        })
        .sum();
    let pending = queue.pending.iter().map(|item| &item.shared);
    assert_eq!(
        queue.bytes,
        alone + recount(pending.chain(parked()).chain(in_flight))
    );
    assert_eq!(queue.parked_bytes, recount(parked()));
    assert_eq!(queue.parked_len, parked().count());
}

/// Whatever the places of the queue do, its two totals are what a recount
/// of its records gives, and nothing is left when they are all gone.
#[test]
fn the_queue_counts_what_its_records_hold() {
    let mut queue = VolatileQueue::new(NonZeroU32::new(512).unwrap(), 16).unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut draw = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % below as u64).unwrap()
    };
    let mut frames: Vec<EffectId> = Vec::new();
    let mut last = 0;
    let mut frame = || {
        last += 1;
        effect(last)
    };
    let mut seen = [0usize; 7];
    for order in 0..20_000 {
        let what = draw(7);
        match what {
            0 if queue.len() < 400 => {
                let shared = alloc::sync::Arc::new(message(order, draw(40), draw(300)).into());
                for receiver in 0..=draw(8) {
                    queue.push_pending(place(&shared, receiver as u64)).unwrap();
                }
            }
            1 if !queue.pending.is_empty() => {
                let effect = frame();
                queue.promote_front_to_inflight(effect).unwrap();
                frames.push(effect);
            }
            2 if !queue.pending.is_empty() => queue.drop_front_pending().unwrap(),
            3 if !queue.pending.is_empty() => queue.park_front_pending().unwrap(),
            4 if !frames.is_empty() => {
                let effect = frames.swap_remove(draw(frames.len()));
                queue.remove_inflight(effect).unwrap();
            }
            5 if queue.front_ready().is_some() => {
                let (generation, _) = queue.front_ready().unwrap();
                let effect = (draw(3) > 0).then(&mut frame);
                let stays = queue.parked(generation) > 1;
                queue.serve_ready(effect, stays).unwrap();
                frames.extend(effect);
            }
            6 if queue.len() < 400 => {
                let message = message(order, draw(40), draw(300));
                let effect = frame();
                let receiver = draw(8) as u64;
                let connection = place(&alloc::sync::Arc::new(message.clone().into()), receiver);
                let item = InFlightVolatile {
                    origin: message.origin,
                    target: SessionId::new(receiver),
                    connection: connection.connection.unwrap(),
                    expiry: None,
                    held: Held::Alone(message.bytes(1)),
                };
                queue.push_inflight_direct(effect, item).unwrap();
                frames.push(effect);
            }
            _ => continue,
        }
        seen[what] += 1;
        check(&queue);
    }
    assert!(seen.iter().all(|&times| times > 500), "{seen:?}");
    while !queue.pending.is_empty() {
        queue.drop_front_pending().unwrap();
    }
    for effect in frames {
        queue.remove_inflight(effect).unwrap();
    }
    while let Some((generation, _)) = queue.front_ready() {
        let stays = queue.parked(generation) > 1;
        queue.serve_ready(None, stays).unwrap();
        check(&queue);
    }
    assert_eq!((queue.len(), queue.bytes, queue.parked_bytes), (0, 0, 0));
}

fn effect(seq: u64) -> EffectId {
    EffectId {
        epoch: RunEpoch::new(2),
        owner: LogicalOwnerId::new(4),
        sequence: EffectSeq::new(seq),
    }
}

/// The room of a queue: the payload once, a part for each receiver, and
/// one receiver at least when it is empty.
#[test]
fn a_queue_has_room_for_as_many_receivers_as_its_bytes_hold() {
    let mut queue = VolatileQueue::new(NonZeroU32::new(30).unwrap(), 16).unwrap();
    let one = message(1, 44, 1_000);
    let (payload, part) = (1_000, RECEIVER_BYTES + 44);
    assert_eq!(one.bytes(3), payload + 3 * part);
    let limit = payload + 24 * part;
    assert_eq!(queue.room(100, payload, part, limit), 24);
    assert_eq!(queue.room(100, payload + 1, part, limit), 23);
    assert_eq!(queue.room(4, payload, part, limit), 4);
    assert_eq!(queue.room(100, limit, part, limit), 1, "an empty queue");
    assert_eq!(queue.room(0, limit, part, limit), 0);
    queue
        .push_pending(place(&alloc::sync::Arc::new(one.into()), 2))
        .unwrap();
    assert_eq!(queue.bytes, payload + part);
    assert_eq!(queue.room(100, 9 * part, part, limit), 14);
    assert_eq!(queue.room(100, limit, part, limit), 0);
}

/// A stored QoS 0 message that its connection still writes when its session
/// ends counts what it did, until the end of the write.
#[test]
fn a_message_being_written_counts_after_its_session() {
    let mut owner = world();
    let mut copy = Delivery::metadata(delivery(0), TARGET, Revision::new(1), Qos::AtMostOnce, None);
    copy.cause = DeliveryCause::RetainedReplay;
    copy.topic = Some(bytes(b"topic"));
    copy.payload = Some(bytes(b"payload"));
    owner.pubsub.deliveries.push(copy).unwrap();
    let loaded = owner.pubsub.loaded_bytes();
    assert_eq!(loaded, b"topicpayload".len() as u64);
    let consumed = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let (effect, command) = consumed
        .iter()
        .find_map(|(effect, asked)| match asked {
            Effect::Persist { command } => Some((*effect, command.clone())),
            _ => None,
        })
        .unwrap();
    let sent = known(&mut owner, effect, &command);
    let [(effect, Effect::EmitQos0 { connection, .. })] = sent.as_slice() else {
        panic!("the message is sent: {sent:?}");
    };
    owner.pubsub.retire_session(TARGET);
    assert_eq!(owner.pubsub.loaded_bytes(), loaded);
    apply(
        &mut owner,
        Input::FrameResult {
            effect: *effect,
            connection: *connection,
            progress: FrameProgress::Written {
                confirmed: 20,
                total: 20,
            },
        },
    );
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
}

/// The records of one receiver fit in the half of what it counts; the
/// other half is for its connection and the start of its packet.
#[test]
fn the_part_of_a_receiver_covers_its_records() {
    let records = size_of::<Volatile>().max(size_of::<InFlightVolatile>() + size_of::<EffectId>());
    assert!(
        2 * records as u64 <= RECEIVER_BYTES,
        "{records} bytes of records"
    );
}

/// The stored messages of a page are loaded up to the first that has no
/// room; the others are read again after them. One is always loaded when
/// half of the room is free, whatever it counts, and none beside a full load.
#[test]
fn a_page_is_loaded_as_far_as_it_has_room() {
    const LENGTH: usize = 64;
    const ONE: u64 = LENGTH as u64 + 3;
    let item = |index| WorkItem {
        delivery: delivery(index),
        target: TARGET,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        retain: false,
        expiry: None,
        properties: None,
        topic: bytes(b"t/a"),
        payload: bytes(&[b'p'; LENGTH]),
        claim: None,
    };
    // The limit, what is loaded already, and the messages of a page of three
    // that are taken.
    for (limit, beside, taken) in [
        (3 * ONE, 0, 3),
        (3 * ONE - 1, 0, 2),
        (ONE, 0, 1),
        (1, 0, 1),
        (3 * ONE, ONE, 2),
        (3 * ONE, 2 * ONE + 1, 0),
        (1, 1, 0),
        // Half of the limit may stay loaded until acknowledgements that
        // never come: a message longer than the rest is loaded beside it.
        (ONE, ONE / 2, 1),
        (ONE, ONE / 2 + 1, 0),
    ] {
        let mut owner = world();
        owner.pubsub.outgoing_limit = limit;
        owner.mark_session_dirty(TARGET, true);
        owner.pubsub.rebuild_indices();
        let read = apply(&mut owner, Input::WorkAvailable { session: TARGET });
        let [(effect, Effect::LoadWork { .. })] = read.as_slice() else {
            panic!("a read: {read:?}");
        };
        if beside > 0 {
            queued(&mut owner, 100);
            let slot = owner.pubsub.delivery(delivery(100)).unwrap();
            owner.pubsub.deliveries.rewrite(slot, |row| {
                row.topic = Some(bytes(b""));
                let payload = vec![b'q'; beside as usize];
                row.payload = Some(SharedBytes::copy_from(&payload, payload.len()).unwrap());
            });
        }
        assert_eq!(owner.pubsub.loaded_bytes(), beside);
        let page = Input::WorkPage {
            effect: *effect,
            session: TARGET,
            items: BoundedVec::from_slice(&[item(0), item(1), item(2)], 3).unwrap(),
            next: None,
        };
        let case = (limit, beside);
        match owner.step_checked(page, TURN) {
            StepOutcome::NeedCapacity { need, .. } => {
                assert_eq!(
                    (need.resource, taken),
                    (Resource::PayloadBytes, 0),
                    "{case:?}"
                );
            }
            StepOutcome::Applied { .. } => {
                assert_eq!(
                    owner.pubsub.loaded_bytes(),
                    beside + taken * ONE,
                    "{case:?}"
                );
                assert_eq!(
                    owner.pubsub.connections.after_of(CONNECTION),
                    (taken < 3).then(|| delivery(taken as u32 - 1)),
                    "{case:?}"
                );
            }
            other => panic!("{case:?}: {other:?}"),
        }
    }
}

/// What `item` counts once it is loaded.
fn carried(item: &WorkItem) -> u64 {
    carried_bytes(&item.topic, &item.payload, item.properties.as_deref())
}

/// The PUBLISH of `item` is written, up to its last byte or not.
fn written(owner: &mut Owner, item: &WorkItem, whole: bool) {
    let slot = owner.pubsub.delivery(item.delivery).unwrap();
    let (effect, connection) = owner.pubsub.deliveries.row(slot).frame.unwrap();
    let said = apply(
        owner,
        Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Written {
                confirmed: 20 - u64::from(!whole),
                total: 20,
            },
        },
    );
    assert!(said.is_empty(), "{said:?}");
}

/// A stored message gives its content back once the transport has its last
/// byte, not before; its row stays until the acknowledgement. The next
/// connection reads the content again and is sent the same PUBLISH.
#[test]
fn a_written_message_gives_its_content_back() {
    let mut owner = world();
    let (packet_id, store) = sent_and_next(&mut owner);
    let loaded = owner.pubsub.loaded_bytes();
    assert!(loaded > 0);
    written(&mut owner, &store[0], false);
    assert_eq!(owner.pubsub.loaded_bytes(), loaded);
    written(&mut owner, &store[0], true);
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: CONNECTION,
        },
    );
    resume(&mut owner, ConnectionGeneration::new(11));
    let connack = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let mut resent = Vec::new();
    run_resumed(&mut owner, connack, &store[..1], &mut resent);
    let [
        Resent::Publish {
            packet_id: again,
            dup: true,
            payload,
            ..
        },
    ] = resent.as_slice()
    else {
        panic!("the PUBLISH is sent again, once: {resent:?}");
    };
    assert_eq!(
        (*again, payload.as_slice()),
        (packet_id.get(), &b"payload"[..])
    );
}

/// A page that shows again a message written on this connection, and not
/// acknowledged yet, does not load its content; nor that of a message
/// that awaits its PUBCOMP, whose PUBREL needs none.
#[test]
fn a_page_loads_no_content_that_is_not_to_be_sent() {
    let mut owner = world();
    let (_, store) = sent_and_next(&mut owner);
    written(&mut owner, &store[0], true);
    owner.mark_session_dirty(TARGET, true);
    owner.pubsub.rebuild_indices();
    let read = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let [(effect, Effect::LoadWork { .. })] = read.as_slice() else {
        panic!("a read: {read:?}");
    };
    let released = WorkItem {
        qos: Qos::ExactlyOnce,
        claim: Some(DeliveryClaim {
            operation: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(77),
            ),
            packet_id: OutboundPacketId::new(77).unwrap(),
            started: false,
            await_pubcomp: true,
        }),
        ..recovered(2, Qos::ExactlyOnce, None, b"released").1
    };
    let items = [store[0].clone(), store[1].clone(), released];
    apply(
        &mut owner,
        Input::WorkPage {
            effect: *effect,
            session: TARGET,
            items: BoundedVec::from_slice(&items, 3).unwrap(),
            next: None,
        },
    );
    assert_eq!(owner.pubsub.deliveries.len(), 3);
    assert_eq!(owner.pubsub.loaded_bytes(), carried(&store[1]));
}

/// A message at QoS 2 whose PUBREC came needs its content no more, whatever
/// was said of its write: it is given back, and no page brings it again while
/// its PUBREL waits for the store.
#[test]
fn a_received_message_holds_no_content() {
    let connection = ConnectionKey {
        session: TARGET,
        generation: CONNECTION,
    };
    for dropped in [false, true] {
        let mut owner = world();
        queued(&mut owner, 0);
        owner.pubsub.deliveries.row_mut(0).qos = Qos::ExactlyOnce;
        let claim = apply(&mut owner, Input::WorkAvailable { session: TARGET });
        let (effect, Effect::Persist { command }) = &claim[0] else {
            panic!("a claim: {claim:?}");
        };
        let sent = known(&mut owner, *effect, command);
        let (_, Effect::EmitPublish { packet_id, .. }) = sent[0] else {
            panic!("the message is sent: {sent:?}");
        };
        let target = owner.qos2_ack_target(connection, packet_id, Qos2Ack::Pubrec);
        let received = apply(
            &mut owner,
            Input::ObservedQos2Ack {
                connection,
                kind: Qos2Ack::Pubrec,
                packet_id,
                reason: 0,
                target,
            },
        );
        let (effect, Effect::Persist { command }) = &received[0] else {
            panic!("a PUBREL to prepare: {received:?}");
        };
        if dropped {
            owner.pubsub.deliveries.drop_content(0);
        }
        let row = owner.pubsub.deliveries.row(0);
        assert!(!row.wants_content(ConnectionGeneration::new(11)));
        assert!(!owner.pubsub.deliveries.lacks_content(TARGET));
        known(&mut owner, *effect, command);
        assert_eq!(owner.pubsub.loaded_bytes(), 0);
    }
}

/// The writes that need no report fill half of the room at most.
#[test]
fn the_writes_are_reported_above_half_of_the_room() {
    let mut owner = world();
    let _ = sent_and_next(&mut owner);
    let loaded = owner.pubsub.loaded_bytes();
    for (limit, room) in [(2 * loaded + 6, 3), (2 * loaded, 0), (loaded, 0)] {
        owner.pubsub.outgoing_limit = limit;
        assert_eq!(owner.unreported_room(), room);
    }
}
