//! The messages that one client publishes on one topic, for readers whose
//! subscription is granted QoS 0: one published at QoS 1 or 2 leaves once its
//! commit is known, and one published at QoS 0 after it waits behind it. The
//! rule is that of `models/qos0-queue`.

use super::*;
use crate::contract::will::{WillIntent, WillSpec, WillState};

const TOPIC: &[u8] = b"p1/example";
const OTHER: &[u8] = b"p1/other";

/// The producer on `CONN`, and two readers of `TOPIC` at QoS 0 on 11 and 12,
/// the second one of `OTHER` as well. The messages being accepted have a room
/// of `accepting` bytes.
fn readers_with(accepting: u64) -> World {
    readers_of(accepting, 8)
}

/// The same with room for `copies` on their way to the readers.
fn readers_of(accepting: u64, copies: u32) -> World {
    let mut config = config();
    config.max_routes = bound(4);
    config.max_exchanges = bound(copies);
    config.max_deliveries = bound(8);
    config.payload_bytes = PayloadBytes::new(accepting);
    let mut facts = fixture(EPOCH);
    facts.insert(5, route_fact(OTHER, 3));
    for fact in &mut facts {
        if let RecoveredFact::Route { max_qos, .. } = fact {
            *max_qos = Qos::AtMostOnce;
        }
    }
    let mut world = World::with(config, EPOCH, CAPACITY);
    world.applied(page(&facts, true));
    for (connection, client) in [(CONN, &b"p1-producer"[..]), (11, b"p1-b"), (12, b"p1-c")] {
        begin(&mut world, connection, client);
    }
    world
}

fn readers() -> World {
    readers_with(1 << 16)
}

fn begin(world: &mut World, connection: u64, client: &[u8]) {
    world.applied(connect(connection, client));
    world.applied(product_settings(connection, 8));
    let _ = run_volatile(world);
}

fn close(world: &mut World, connection: u64) {
    close_wide(world, connection);
    let _ = run_volatile(world);
}

/// A message at QoS 2 of the producer on `TOPIC`, given to the store for its
/// exchange: the session of the producer is kept.
fn given(world: &mut World, raw: u16, payload: &[u8]) -> Flight {
    world.applied(publish_with(CONN, raw, Qos::ExactlyOnce, payload));
    world.submitted()
}

fn will(world: &mut World, qos: Qos, payload: &[u8]) -> (Flight, Vec<u64>) {
    will_with(world, qos, false, payload)
}

/// The Will of the producer on `TOPIC`, given to the store: its command, and
/// the sessions that have a row there.
fn will_with(world: &mut World, qos: Qos, retain: bool, payload: &[u8]) -> (Flight, Vec<u64>) {
    world.applied(Input::DiscoverWills);
    let effects = world.drain();
    let [(read, Effect::LoadWills { .. })] = effects.as_slice() else {
        panic!("a read of the Wills: {effects:?}")
    };
    let intent = WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(INCARNATION),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(1),
        ),
        session: SessionId::new(1),
        client_id: bytes(b"p1-producer"),
        owner: None,
        spec: WillSpec {
            retain,
            qos,
            topic: bytes(TOPIC),
            payload: bytes(payload),
            properties: Default::default(),
        },
        state: WillState::Due(0),
    };
    let page = Input::WillPage {
        effect: *read,
        items: BoundedVec::from_slice(core::slice::from_ref(&intent), 1).unwrap(),
        next: None,
        next_due: None,
    };
    let grant = TurnGrant {
        work_limit: WorkUnits::new(1 << 16),
    };
    let outcome = world.owner.step(page, grant);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    let effects = world.drain();
    assert_eq!(kinds(&effects), ["Persist", "ArmDeadline"]);
    let [
        (effect, Effect::Persist { command }),
        (_, Effect::ArmDeadline { token, .. }),
    ] = effects.as_slice()
    else {
        unreachable!()
    };
    let Recipe::WillPublication(value) = command.recipe.get().inner_publication() else {
        panic!("the command of a Will: {command:?}")
    };
    let rows = value.targets.as_slice().iter();
    let flight = Flight {
        effect: *effect,
        operation: value.operation,
        deadline: *token,
        facts: CommitFacts::WillPublished {
            will: intent.id,
            publication: value.publication,
        },
    };
    (flight, rows.map(|target| target.session.get()).collect())
}

/// A message at QoS 0 of the producer, and what it brings out.
fn live(
    world: &mut World,
    connection: u64,
    order: u64,
    topic: &[u8],
    text: &[u8],
) -> Vec<(EffectId, Effect)> {
    let mut packet = qos0_packet(connection, order, topic);
    if let Input::Packet {
        packet: InboundPacket::Publish { payload, .. },
        ..
    } = &mut packet
    {
        *payload = bytes(text);
    }
    world.applied(packet);
    run_volatile(world)
}

fn answered(world: &mut World, answer: Input) -> Vec<(EffectId, Effect)> {
    world.applied(answer);
    run_volatile(world)
}

/// The payloads that `connection` is sent at QoS 0, in their order.
fn read(effects: &[(EffectId, Effect)], connection: u64) -> Vec<&[u8]> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitQos0 {
                connection: to,
                payload,
                ..
            } if to.generation.get() == connection => Some(payload.as_slice()),
            _ => None,
        })
        .collect()
}

/// What the two readers are sent.
fn both(effects: &[(EffectId, Effect)]) -> [Vec<&[u8]>; 2] {
    [read(effects, 11), read(effects, 12)]
}

/// The same payloads for each reader.
fn each<'a>(payloads: &[&'a [u8]]) -> [Vec<&'a [u8]>; 2] {
    [payloads.to_vec(), payloads.to_vec()]
}

fn nothing() -> [Vec<&'static [u8]>; 2] {
    [vec![], vec![]]
}

/// What a message of `length` bytes for the two readers counts while it waits.
fn weight(length: usize) -> u64 {
    2 * (pubsub::RECEIVER_BYTES + TOPIC.len() as u64) + length as u64
}

/// What a message at QoS 1 of `length` bytes on `topic` counts for its exchange.
fn held(topic: &[u8], length: usize) -> u64 {
    (topic.len() + length) as u64
}

/// The message at QoS 0 leaves after the one at QoS 1, once the commit of that
/// one is known. A message on another topic does not wait.
#[test]
fn a_message_at_qos0_waits_for_the_one_at_qos1_before_it() {
    let mut world = readers();
    let first = given(&mut world, 1, b"a");
    assert_eq!(both(&live(&mut world, CONN, 1, TOPIC, b"b")), nothing());
    let other = live(&mut world, CONN, 2, OTHER, b"c");
    assert_eq!(both(&other), [vec![], vec![&b"c"[..]]]);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"b"]));
    // The queue is gone: the next one leaves at once.
    let next = live(&mut world, CONN, 3, TOPIC, b"d");
    assert_eq!(both(&next), each(&[b"d"]));
}

/// A reader at QoS 1 gets the message at QoS 1 from its session: that one has no
/// place here, until one at QoS 0 comes behind it. This one gives way to the next,
/// before the answer: nothing of it stays in memory, where nobody counts it.
#[test]
fn a_message_that_gives_way_leaves_nothing_behind_its_command() {
    let mut config = config();
    config.max_routes = bound(4);
    config.payload_bytes = PayloadBytes::new(held(TOPIC, 1) + weight(8));
    let mut world = World::with(config, EPOCH, CAPACITY);
    world.applied(page(&fixture(EPOCH), true));
    for (connection, client) in [(CONN, &b"p1-producer"[..]), (11, b"p1-b"), (12, b"p1-c")] {
        begin(&mut world, connection, client);
    }
    let first = given(&mut world, 1, b"a");
    // The longest message that this broker takes.
    let old = bytes(&[b'o'; 8]);
    let mut packet = qos0_packet(CONN, 1, TOPIC);
    if let Input::Packet {
        packet: InboundPacket::Publish { payload, .. },
        ..
    } = &mut packet
    {
        *payload = old.clone();
    }
    world.applied(packet);
    assert_eq!(both(&run_volatile(&mut world)), nothing());
    assert!(old.holders() > 1, "it waits");
    let new = [b'n'; 8];
    assert_eq!(both(&live(&mut world, CONN, 2, TOPIC, &new)), nothing());
    assert_eq!(old.holders(), 1, "it gave way");
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[&new]));
    assert!(world.owner.qos0_queues.is_settled());
}

/// The answer to the second message comes first: it waits for the first.
#[test]
fn a_message_known_early_waits_for_the_one_before_it() {
    let mut world = readers();
    let first = given(&mut world, 1, b"a");
    let second = given(&mut world, 2, b"b");
    assert_eq!(both(&answered(&mut world, committed(&second))), nothing());
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"b"]));
}

/// A refused message is sent to nobody, and what waits for it leaves.
#[test]
fn a_refused_message_leaves_its_queue() {
    let mut world = readers();
    let first = given(&mut world, 1, b"a");
    assert_eq!(both(&live(&mut world, CONN, 1, TOPIC, b"b")), nothing());
    let sent = answered(&mut world, rejected(&first));
    assert_eq!(both(&sent), each(&[b"b"]));
}

/// The wait belongs to the client. What it sent before its connection ended is
/// sent, and what it sends on the next one waits for it.
#[test]
fn a_message_waits_for_those_of_an_earlier_connection_of_its_publisher() {
    let mut world = readers();
    let first = given(&mut world, 1, b"a");
    assert_eq!(both(&live(&mut world, CONN, 1, TOPIC, b"b")), nothing());
    close(&mut world, CONN);
    begin(&mut world, 20, b"p1-producer");
    assert_eq!(both(&live(&mut world, 20, 1, TOPIC, b"c")), nothing());
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"b", b"c"]));
}

/// The Will of a client is the last message that it sent before its connection
/// was lost, whatever its QoS: it leaves behind those before it, even if its
/// commit is known first.
#[test]
fn a_will_waits_for_the_messages_of_its_client() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = readers();
        let first = given(&mut world, 1, b"a");
        assert_eq!(both(&live(&mut world, CONN, 1, TOPIC, b"b")), nothing());
        close(&mut world, CONN);
        let (last, rows) = will(&mut world, qos, b"w");
        assert!(rows.is_empty(), "{qos:?}: {rows:?}");
        assert_eq!(both(&answered(&mut world, committed(&last))), nothing());
        let sent = answered(&mut world, committed(&first));
        assert_eq!(both(&sent), each(&[b"a", b"b", b"w"]), "{qos:?}");
    }
}

/// What a client sends once it is back waits for its Will, until that is
/// committed or refused.
#[test]
fn a_message_waits_for_the_will_of_the_connection_before() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        for stored in [true, false] {
            let mut world = readers();
            close(&mut world, CONN);
            let (last, _) = will(&mut world, qos, b"w");
            begin(&mut world, 20, b"p1-producer");
            assert_eq!(both(&live(&mut world, 20, 1, TOPIC, b"on")), nothing());
            let answer = if stored {
                committed(&last)
            } else {
                rejected(&last)
            };
            let sent = answered(&mut world, answer);
            let expected: &[&[u8]] = if stored { &[b"w", b"on"] } else { &[b"on"] };
            assert_eq!(both(&sent), each(expected), "{qos:?}");
        }
    }
}

/// A reader that is absent has a row of the Will. Back before the answer, it
/// waits for that row, whatever the QoS of the Will.
#[test]
fn a_reader_that_comes_back_waits_for_an_open_will() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = readers();
        close(&mut world, 11);
        close(&mut world, CONN);
        let (last, rows) = will(&mut world, qos, b"w");
        assert_eq!(rows, [2], "{qos:?}");
        begin(&mut world, 13, b"p1-b");
        let open =
            |world: &World| [2, 3].map(|id| world.owner.stored_qos0_open(SessionId::new(id)));
        assert_eq!(open(&world), [true, false], "{qos:?}");
        let sent = answered(&mut world, committed(&last));
        assert_eq!(both(&sent), [vec![], vec![&b"w"[..]]], "{qos:?}");
        assert_eq!(open(&world), [false, false]);
        assert!(!world.owner.pubsub.qos0_holds.is_empty(), "{qos:?}");
    }
}

/// No exchange holds the room of a Will. Once committed it takes that of the
/// messages at QoS 0 that wait, the oldest first, and without any it is lost
/// alone.
#[test]
fn a_will_that_waits_takes_the_room_of_the_oldest() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let lost = [(None, 2, CapacityExceeded)];
    for (room, sent) in [
        (weight(1), &[&b"a"[..], b"w"][..]),
        (weight(1) - 1, &[b"a"]),
    ] {
        let mut world = readers_with(held(TOPIC, 1) + room);
        let first = given(&mut world, 1, b"a");
        if room == weight(1) {
            let said = live(&mut world, CONN, 1, TOPIC, b"b");
            assert_eq!((both(&said), losses(&said)), (nothing(), vec![]));
        }
        close(&mut world, CONN);
        let (last, _) = will(&mut world, Qos::AtLeastOnce, b"w");
        let said = answered(&mut world, committed(&last));
        assert_eq!((both(&said), &losses(&said)[..]), (nothing(), &lost[..]));
        assert_eq!(both(&answered(&mut world, committed(&first))), each(sent));
    }
}

/// A Will that nothing is before leaves once it is committed: it needs no room.
#[test]
fn a_will_alone_needs_no_room() {
    let mut world = readers_with(1);
    close(&mut world, CONN);
    let (last, _) = will(&mut world, Qos::AtLeastOnce, b"w");
    let sent = answered(&mut world, committed(&last));
    assert_eq!((both(&sent), losses(&sent)), (each(&[b"w"]), vec![]));
}

/// A reader that is connected when the message is given to the store has no row
/// there; one that is absent has one. Both count as readers.
#[test]
fn only_an_absent_reader_has_a_row() {
    for absent in [&[][..], &[12], &[11, 12]] {
        let mut world = readers();
        for connection in absent {
            close(&mut world, *connection);
        }
        world.applied(publish_with(CONN, 1, Qos::ExactlyOnce, b"a"));
        let mut effects = world.drain();
        let Recipe::AdmitPublication(admit) = (match &effects[0].1 {
            Effect::Persist { command } => command.recipe.get(),
            other => panic!("{other:?}"),
        }) else {
            panic!("an admission")
        };
        let rows: Vec<_> = (admit.targets.as_slice().iter())
            .map(|target| target.session.get() + 9)
            .collect();
        assert_eq!(rows, absent);
        let facts = CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange: admit.source.exchange,
        };
        let operation = admit.operation;
        let (effect, _) = effects.remove(0);
        let sent = answered(
            &mut world,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            },
        );
        for connection in [11, 12] {
            let expected = usize::from(!absent.contains(&connection));
            assert_eq!(read(&sent, connection).len(), expected, "{absent:?}");
        }
        assert!(sent.iter().any(|(_, effect)| matches!(
            effect,
            Effect::EmitFrame {
                frame: OutboundFrame::Pubrec {
                    reason: AckReason::Success,
                    ..
                },
                ..
            }
        )));
    }
}

/// A reader whose client no longer reads counts as absent before its connection
/// ends: a message at QoS 1 has a row for it, and one at QoS 0 is not sent.
/// What was given to the store before is a copy, which goes with the
/// connection.
#[test]
fn a_reader_that_no_longer_reads_counts_as_absent() {
    let mut world = readers();
    let before = given(&mut world, 1, b"a");
    let leaving = ConnectionGeneration::new(12);
    world.owner.connection_leaves(leaving);
    world.applied(publish_with(CONN, 2, Qos::AtLeastOnce, b"b"));
    let effects = world.drain();
    let Effect::Persist { command } = &effects[0].1 else {
        panic!("{effects:?}")
    };
    let Recipe::AdmitPublication(admit) = command.recipe.get() else {
        panic!("an admission")
    };
    let rows = admit.targets.as_slice().iter();
    let rows: Vec<_> = rows.map(|target| target.session.get()).collect();
    assert_eq!(rows, [3], "the session on the connection that leaves");
    let sent = answered(&mut world, committed(&before));
    assert_eq!(both(&sent), [vec![&b"a"[..]], vec![]]);
    let sent = live(&mut world, CONN, 1, OTHER, b"c");
    assert_eq!(both(&sent), nothing(), "its only reader leaves");
}

/// The row of a message at QoS 1 for the session on 11 and 13.
fn row(text: &[u8]) -> crate::contract::pubsub::WorkItem {
    crate::contract::pubsub::WorkItem {
        target: SessionId::new(2),
        target_revision: Revision::new(12),
        qos: Qos::AtMostOnce,
        payload: bytes(text),
        ..work_item(1)
    }
}

/// The read `page` of the session on 11 finds `row`.
fn finds(world: &mut World, page: EffectId, row: &crate::contract::pubsub::WorkItem) {
    world.applied(Input::WorkPage {
        effect: page,
        session: SessionId::new(2),
        items: BoundedVec::from_slice(core::slice::from_ref(row), 8).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    });
}

/// The connection 11, which leaves, takes nothing, whatever turn it is given;
/// the next one of the session gets `row`.
fn is_for_the_next_connection(world: &mut World, row: &crate::contract::pubsub::WorkItem) {
    let session = SessionId::new(2);
    for _ in 0..3 {
        assert!(!world.owner.has_ready_work(session));
        world.applied(Input::WorkAvailable { session });
        let effects = run_volatile(world);
        assert!(!kinds(&effects).contains(&"Persist"), "{effects:?}");
        assert!(read(&effects, 11).is_empty());
    }
    close(world, 11);
    begin(world, 13, b"p1-b");
    // It is in memory still, or read again.
    let (mut sent, mut stored) = (Vec::new(), true);
    for _ in 0..4 {
        world.applied(Input::WorkAvailable { session });
        let effects = run_volatile(world);
        sent.extend(read(&effects, 13).into_iter().map(<[u8]>::to_vec));
        let page = (effects.iter()).find(|(_, effect)| matches!(effect, Effect::LoadWork { .. }));
        match page {
            Some(&(page, _)) if stored => finds(world, page, row),
            Some(&(page, _)) => nothing_stored(world, session, page),
            None if kinds(&effects).contains(&"Persist") => {
                stored = false;
                world.applied(committed(&flight_of(&effects)));
            }
            None => {}
        }
    }
    assert_eq!(sent, [b"a"]);
}

/// A read that was under way when the client was seen to read no more finds a
/// row stored since.
#[test]
fn a_connection_that_no_longer_reads_takes_no_row() {
    let session = SessionId::new(2);
    let mut world = readers();
    world.owner.read_from_the_start(session);
    let page = work_turn(&mut world, session).expect("a read");
    let _ = world.drain();
    world.owner.connection_leaves(ConnectionGeneration::new(11));
    let message = given(&mut world, 1, b"a");
    let _ = answered(&mut world, committed(&message));
    finds(&mut world, page, &row(b"a"));
    is_for_the_next_connection(&mut world, &row(b"a"));
}

/// A row of an earlier absence was read already, and not taken yet.
#[test]
fn a_row_read_before_the_mark_is_not_taken() {
    let session = SessionId::new(2);
    let mut world = readers();
    world.owner.read_from_the_start(session);
    let page = work_turn(&mut world, session).expect("a read");
    let _ = world.drain();
    finds(&mut world, page, &row(b"a"));
    let _ = world.drain();
    assert!(world.owner.has_ready_work(session));
    world.owner.connection_leaves(ConnectionGeneration::new(11));
    is_for_the_next_connection(&mut world, &row(b"a"));
}

/// The copy of a reader ends with the connection it had when the message was
/// given to the store: it does not go to the next one.
#[test]
fn a_copy_ends_with_the_connection_of_its_reader() {
    let mut world = readers();
    let first = given(&mut world, 1, b"a");
    close(&mut world, 11);
    begin(&mut world, 13, b"p1-b");
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), [vec![], vec![&b"a"[..]]]);
    assert!(read(&sent, 13).is_empty());
}

/// `packet`, published with RETAIN and this payload.
fn retained(mut packet: Input, text: &[u8]) -> Input {
    if let Input::Packet {
        packet: InboundPacket::Publish {
            retain, payload, ..
        },
        ..
    } = &mut packet
    {
        *retain = true;
        *payload = bytes(text);
    }
    packet
}

/// A message at QoS 0 that is retained waits as well. Its value goes to the
/// store at once.
#[test]
fn a_retained_message_waits_for_the_one_before_it() {
    let mut world = readers();
    world.owner.lifecycle_enabled = true;
    let first = given(&mut world, 1, b"a");
    let sent = answered(&mut world, retained(qos0_packet(CONN, 1, TOPIC), b"b"));
    assert_eq!(kinds(&sent), ["Persist", "ArmDeadline"]);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"b"]));
}

/// One work turn of the reader on 13, which finds `rows` in the store if it
/// reads: what it is sent.
fn turn(world: &mut World, rows: &[crate::contract::pubsub::WorkItem]) -> Vec<Vec<u8>> {
    let session = SessionId::new(2);
    let mut effects = Vec::new();
    if let Some(effect) = work_turn(world, session) {
        world.applied(Input::WorkPage {
            effect,
            session,
            items: BoundedVec::from_slice(rows, 8).unwrap(),
            next: None,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(99),
        });
    }
    if !rows.is_empty() {
        let _ = world.drain();
        let consume = pubsub_flight(world, Input::WorkAvailable { session });
        world.applied(committed(&consume));
    }
    effects.extend(run_volatile(world));
    let sent = read(&effects, 13);
    sent.into_iter().map(<[u8]>::to_vec).collect()
}

/// A reader comes back before the answer to a message that was given to the
/// store in its absence. What is sent to it since waits until the row of that
/// message is sent, or refused.
#[test]
fn a_reader_that_comes_back_gets_its_row_first() {
    let session = SessionId::new(2);
    for stored in [true, false] {
        let mut world = readers();
        close(&mut world, 11);
        let first = given(&mut world, 1, b"a");
        begin(&mut world, 13, b"p1-b");
        assert!(world.owner.stored_qos0_open(session));
        assert!(turn(&mut world, &[]).is_empty());
        let sent = live(&mut world, CONN, 1, TOPIC, b"b");
        assert!(read(&sent, 13).is_empty(), "before the answer");
        assert!(turn(&mut world, &[]).is_empty(), "before the answer");
        let answer = if stored {
            committed(&first)
        } else {
            rejected(&first)
        };
        let sent = answered(&mut world, answer);
        assert!(read(&sent, 13).is_empty(), "before the row");
        assert!(!world.owner.stored_qos0_open(session));
        let mut had = Vec::new();
        if stored {
            had.extend(turn(
                &mut world,
                &[crate::contract::pubsub::WorkItem {
                    target: session,
                    target_revision: Revision::new(12),
                    qos: Qos::AtMostOnce,
                    payload: bytes(b"a"),
                    ..work_item(1)
                }],
            ));
            assert_eq!(had, [b"a"], "the row alone");
        }
        for _ in 0..2 {
            had.extend(turn(&mut world, &[]));
        }
        let expected: &[&[u8]] = if stored { &[b"a", b"b"] } else { &[b"b"] };
        assert_eq!(had, expected);
        assert!(world.owner.pubsub.qos0_holds.is_empty());
    }
}

/// It waits for all the messages given to the store in its absence.
#[test]
fn a_reader_that_comes_back_waits_for_every_open_message() {
    let session = SessionId::new(2);
    let mut world = readers();
    close(&mut world, 11);
    let flights = [given(&mut world, 1, b"a"), given(&mut world, 2, b"b")];
    begin(&mut world, 13, b"p1-b");
    // Connected again, it has no row for this one.
    let last = given(&mut world, 3, b"c");
    for flight in &flights {
        assert!(world.owner.stored_qos0_open(session));
        let _ = answered(&mut world, committed(flight));
    }
    assert!(!world.owner.stored_qos0_open(session));
    let _ = answered(&mut world, committed(&last));
    assert!(!world.owner.stored_qos0_open(session));
}

/// The messages at QoS 0 that wait count in the room of the messages being
/// accepted. Without room the oldest of them is dropped, for one at QoS 0 as
/// for one at QoS 1, and the newest is sent.
#[test]
fn the_oldest_message_that_waits_gives_its_room() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let lost = [(None, 2, CapacityExceeded)];
    let mut world = readers_with(held(TOPIC, 1) + 2 * weight(2));
    let first = given(&mut world, 1, b"a");
    for (order, text) in [(1, b"b1"), (2, b"b2")] {
        let said = live(&mut world, CONN, order, TOPIC, text);
        assert_eq!((both(&said), losses(&said)), (nothing(), vec![]));
    }
    let said = live(&mut world, CONN, 3, TOPIC, b"b3");
    assert_eq!((both(&said), &losses(&said)[..]), (nothing(), &lost[..]));

    // One at QoS 1 has no room either: it is not made to wait.
    world.applied(publish_with(CONN, 2, Qos::ExactlyOnce, b"c"));
    let said = run_volatile(&mut world);
    assert_eq!(losses(&said), lost);
    assert!(kinds(&said).contains(&"Persist"));
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"b3"]));
}

/// Up to a sixteenth of the room goes at once. The oldest messages leave from
/// behind a line of commands, and what stays keeps its order.
#[test]
fn several_messages_give_way_behind_a_line_of_commands() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let mut world = readers_of(3 * held(TOPIC, 1) + 40 * weight(1), 2 * 40);
    let line = [(1, b"a"), (2, b"b"), (3, b"c")].map(|(raw, text)| given(&mut world, raw, text));
    let texts: Vec<_> = (b'0'..).take(41).map(|text| [text]).collect();
    let mut lost = Vec::new();
    for (order, text) in (1..).zip(&texts) {
        let said = live(&mut world, CONN, order, TOPIC, text);
        assert_eq!(both(&said), nothing());
        lost.extend(losses(&said));
    }
    assert_eq!(lost, [(None, 2 * 4, CapacityExceeded)]);
    let mut sent = Vec::new();
    for command in &line {
        sent.extend(answered(&mut world, committed(command)));
    }
    assert_eq!(losses(&sent), []);
    let mut all: Vec<&[u8]> = vec![b"a", b"b", b"c"];
    all.extend(texts[4..].iter().map(|text| &text[..]));
    assert_eq!(both(&sent), each(&all));
}

/// A message at QoS 1 is refused while the one before it, which is committed,
/// has not left: it has the only room. The step that gives it back says so.
#[test]
fn a_message_refused_for_the_room_of_one_that_waits_goes_after_it() {
    let mut world = readers_with(held(TOPIC, 1));
    let first = given(&mut world, 1, b"a");
    assert!(!world.owner.queued_qos0_leaves());
    world.applied(committed(&first));
    assert!(world.owner.queued_qos0_leaves());
    let grant = TurnGrant {
        work_limit: WorkUnits::new(1 << 16),
    };
    let next = publish_with(CONN, 2, Qos::ExactlyOnce, b"b");
    let outcome = world.owner.step(next, grant);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(need.resource, Resource::PayloadBytes);
    assert_eq!(need.wake, WakeCondition::ResourceReleased);
    assert_eq!(both(&run_volatile(&mut world)), each(&[b"a"]));
    assert!(!world.owner.queued_qos0_leaves());
    world.applied(input);
    let second = world.submitted();
    let sent = answered(&mut world, committed(&second));
    assert_eq!(both(&sent), each(&[b"b"]));
}

/// A message that is committed and waits for the one before it counts each of
/// its receivers, and once: its exchange is still there until its PUBACK is
/// written. What waits behind it finds all the rest of the room. Without any,
/// the committed one gives way, as the oldest.
#[test]
fn a_committed_message_that_waits_counts_once() {
    use crate::contract::properties::PublishProperties;
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let first_two = |room| {
        let mut world = readers_with(room);
        let two = [(1, &b"first"[..]), (2, b"second")].map(|(raw, payload)| {
            let mut message = publish_with(CONN, raw, Qos::ExactlyOnce, payload);
            if let Input::Packet {
                packet: InboundPacket::Publish { properties, .. },
                ..
            } = &mut message
            {
                *properties = Some(alloc::sync::Arc::new(PublishProperties {
                    content_type: Some(bytes(b"text")),
                    ..PublishProperties::default()
                }));
            }
            world.applied(message);
            world.submitted()
        });
        (world, two)
    };
    // Both leases, each of the heading of a message and its payload.
    let leases = first_two(1 << 20)
        .0
        .owner
        .slots
        .leases
        .account()
        .used()
        .bytes;
    let heading = (leases.get() - 11) / 2;
    let second = 2 * (pubsub::RECEIVER_BYTES + heading) + 6;
    let room = heading + 5 + second + 2 * weight(1);
    for (room, lost) in [
        (room, vec![]),
        (room - 1, vec![(None, 2, CapacityExceeded)]),
    ] {
        let (mut world, [first, second]) = first_two(room);
        assert_eq!(both(&answered(&mut world, committed(&second))), nothing());
        let said = live(&mut world, CONN, 1, TOPIC, b"b");
        assert_eq!((both(&said), losses(&said)), (nothing(), vec![]));
        let said = live(&mut world, CONN, 2, TOPIC, b"c");
        assert_eq!((both(&said), losses(&said)), (nothing(), lost.clone()));
        let sent = answered(&mut world, committed(&first));
        let mut all: Vec<&[u8]> = vec![b"first", b"second", b"b", b"c"];
        if !lost.is_empty() {
            all.remove(1);
        }
        assert_eq!(both(&sent), each(&all));
    }
}

/// Nothing at QoS 0 waits that could give its room: the message that arrives is
/// lost, and nothing else is.
#[test]
fn a_message_longer_than_the_room_is_lost_alone() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let mut world = readers_with(held(TOPIC, 1) + weight(1));
    let first = given(&mut world, 1, b"a");
    let said = live(&mut world, CONN, 1, TOPIC, b"longer");
    assert_eq!(both(&said), nothing());
    assert_eq!(losses(&said), [(None, 2, CapacityExceeded)]);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a"]));
}

/// The message that arrives does not give way itself, even if it is longer
/// than all that waits: it is the last value of its topic.
#[test]
fn a_long_message_takes_the_room_of_those_on_another_topic() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let long = [b'l'; 8];
    // This one for two readers, and nothing beside it.
    let mut world = readers_with(held(TOPIC, 1) + held(OTHER, 1) + weight(long.len()));
    let first = given(&mut world, 1, b"a");
    let mut other = publish_with(CONN, 2, Qos::ExactlyOnce, b"o");
    if let Input::Packet {
        packet: InboundPacket::Publish { topic, .. },
        ..
    } = &mut other
    {
        *topic = bytes(OTHER);
    }
    world.applied(other);
    let second = world.submitted();
    let said = live(&mut world, CONN, 1, OTHER, b"p");
    assert_eq!((both(&said), losses(&said)), (nothing(), vec![]));
    let said = live(&mut world, CONN, 2, TOPIC, &long);
    assert_eq!(both(&said), nothing());
    assert_eq!(losses(&said), [(None, 1, CapacityExceeded)]);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", &long]));
    let sent = answered(&mut world, committed(&second));
    assert_eq!(both(&sent), [vec![], vec![&b"o"[..]]]);
}

/// A retained message at QoS 0 on `TOPIC`, given to the store: what the two
/// readers get there and then.
fn state(world: &mut World, connection: u64, order: u64, text: &[u8]) -> [Vec<Vec<u8>>; 2] {
    let sent = answered(world, retained(qos0_packet(connection, order, TOPIC), text));
    assert_eq!(kinds(&sent)[..2], ["Persist", "ArmDeadline"]);
    both(&sent).map(|had| had.into_iter().map(<[u8]>::to_vec).collect())
}

/// `readers`, one of which publishes too: retained messages at QoS 0.
fn two_publishers(accepting: u64) -> World {
    let mut world = readers_of(accepting, 16);
    world.owner.lifecycle_enabled = true;
    world
}

/// A retained message at QoS 1 on `TOPIC`, given to the store.
fn given_state(world: &mut World, connection: u64, text: &[u8]) -> Flight {
    given_state_as(world, connection, 1, text)
}

fn given_state_as(world: &mut World, connection: u64, raw: u16, text: &[u8]) -> Flight {
    world.applied(retained(
        publish_with(connection, raw, Qos::AtLeastOnce, b""),
        text,
    ));
    world.submitted()
}

/// The store ends on the last retained message that it is given, whoever
/// published it, and so do the readers: one at QoS 0 waits for the answer to
/// one at QoS 1 of another client. What that client publishes on another topic,
/// or without RETAIN on this one before it, does not wait (`MayLeave`, in the
/// model `MRetainedValue`).
#[test]
fn a_retained_message_waits_for_the_one_of_another_client() {
    for stored in [true, false] {
        let mut world = two_publishers(1 << 16);
        let first = given_state(&mut world, CONN, b"on");
        let other = live(&mut world, 11, 1, OTHER, b"x");
        assert_eq!(both(&other), [vec![], vec![&b"x"[..]]]);
        assert_eq!(both(&live(&mut world, 11, 2, TOPIC, b"y")), each(&[b"y"]));
        assert_eq!(state(&mut world, 11, 3, b"off"), nothing());
        assert_eq!(both(&live(&mut world, 11, 4, TOPIC, b"z")), nothing());
        let other = retained(qos0_packet(11, 5, OTHER), b"x");
        let other = answered(&mut world, other);
        assert_eq!(both(&other), [vec![], vec![&b"x"[..]]]);
        let (answer, expected) = if stored {
            (committed(&first), &[&b"on"[..], b"off", b"z"][..])
        } else {
            (rejected(&first), &[&b"off"[..], b"z"][..])
        };
        let sent = answered(&mut world, answer);
        assert_eq!((both(&sent), losses(&sent)), (each(expected), vec![]));
        // Nothing is open any more: the next one leaves at once.
        assert_eq!(state(&mut world, 11, 6, b"on"), each(&[b"on"]));
    }
}

/// A retained message waits as well for the retained Will of another client, and
/// is given to the store meanwhile. A Will that is not retained holds nobody
/// else.
#[test]
fn a_retained_message_waits_for_the_retained_will_of_another_client() {
    for (retain, stored) in [(true, true), (true, false), (false, true)] {
        let mut world = two_publishers(1 << 16);
        close(&mut world, CONN);
        let (last, _) = will_with(&mut world, Qos::AtMostOnce, retain, b"off");
        let had = state(&mut world, 11, 1, b"on");
        let answer = if stored {
            committed(&last)
        } else {
            rejected(&last)
        };
        let sent = answered(&mut world, answer);
        if retain {
            assert_eq!(had, nothing());
            let values = [&b"off"[..], b"on"];
            assert_eq!(both(&sent), each(&values[usize::from(!stored)..]));
        } else {
            assert_eq!(had, each(&[b"on"]));
            assert_eq!(both(&sent), each(&[b"off"]));
        }
    }
}

/// A retained message waits for one without RETAIN of its own publisher. That
/// of another client comes after it in the store, and for the readers.
#[test]
fn a_retained_message_waits_for_one_that_waits_itself() {
    let mut world = two_publishers(1 << 16);
    let first = given(&mut world, 1, b"a");
    assert_eq!(state(&mut world, CONN, 1, b"off"), nothing());
    assert_eq!(state(&mut world, 11, 1, b"on"), nothing());
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"off", b"on"]));
}

/// Two retained messages at QoS 1 of two clients: the answer to the second
/// comes first, and it waits for the first.
#[test]
fn a_retained_message_known_early_waits_for_the_one_of_another_client() {
    let mut world = two_publishers(1 << 16);
    let first = given_state(&mut world, CONN, b"1");
    let second = given_state(&mut world, 11, b"2");
    assert_eq!(both(&answered(&mut world, committed(&second))), nothing());
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"1", b"2"]));
}

/// A message may be refused behind an older one of its client that has no answer
/// yet. The message of another client that waited for it leaves then: it has
/// nothing to do with the older one, which is not retained.
#[test]
fn a_message_refused_behind_another_lets_the_next_of_its_topic_leave() {
    let mut world = two_publishers(1 << 16);
    let first = given(&mut world, 1, b"a");
    let second = given_state_as(&mut world, CONN, 2, b"off");
    assert_eq!(state(&mut world, 11, 1, b"on"), nothing());
    let sent = answered(&mut world, rejected(&second));
    assert_eq!(both(&sent), each(&[b"on"]));
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a"]));
}

/// A message that waits for the one of another client is the first of its queue,
/// and gives its room as any other: the last value stays.
#[test]
fn the_first_message_of_a_queue_gives_its_room_while_it_waits() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let mut world = two_publishers(held(TOPIC, 2) + 2 * weight(1));
    let first = given_state(&mut world, CONN, b"on");
    let mut lost = Vec::new();
    for (order, text) in [(1, b"1"), (2, b"2"), (3, b"3")] {
        let said = answered(&mut world, retained(qos0_packet(11, order, TOPIC), text));
        assert_eq!(both(&said), nothing());
        lost.extend(losses(&said));
    }
    assert_eq!(lost, [(None, 2, CapacityExceeded)]);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"on", b"2", b"3"]));
}

/// One that gives its room while a message of another client waits for it: no
/// answer is to come, and the other leaves at once.
#[test]
fn the_next_of_a_topic_leaves_when_the_one_before_it_gives_its_room() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    let mut world = two_publishers(held(TOPIC, 1) + weight(2) + weight(1));
    let first = given(&mut world, 1, b"a");
    assert_eq!(state(&mut world, CONN, 1, b"on"), nothing());
    assert_eq!(state(&mut world, 11, 1, b"2"), nothing());
    let sent = live(&mut world, CONN, 2, TOPIC, b"3");
    assert_eq!(losses(&sent), [(None, 2, CapacityExceeded)]);
    assert_eq!(both(&sent), each(&[b"2"]));
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"a", b"3"]));
}

/// What a message drops to have room can be all that it would wait for: it
/// leaves at once then. That is so for a retained one, behind that of another
/// client, and for one of the client whose own message it drops.
#[test]
fn a_message_that_drops_what_it_would_wait_for_leaves() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    for retain in [true, false] {
        let mut world = two_publishers(held(TOPIC, 2) + weight(3));
        let first = if retain {
            given(&mut world, 1, b"on")
        } else {
            given_state(&mut world, 11, b"on")
        };
        assert_eq!(state(&mut world, CONN, 1, b"off"), nothing());
        let sent = if retain {
            answered(&mut world, retained(qos0_packet(11, 1, TOPIC), b"new"))
        } else {
            live(&mut world, CONN, 2, TOPIC, b"new")
        };
        assert_eq!(losses(&sent), [(None, 2, CapacityExceeded)], "{retain}");
        assert_eq!(both(&sent), each(&[b"new"]), "{retain}");
        let sent = answered(&mut world, committed(&first));
        assert_eq!(both(&sent), each(&[b"on"]), "{retain}");
        assert!(world.owner.qos0_queues.is_settled(), "{retain}");
    }
}

/// The answer to `on` is late. What another client publishes after it at QoS 1
/// is stored, gives back its lease, and waits: from then on it counts each of
/// its receivers. Without room for the next one the oldest is dropped, and the
/// journal says so.
#[test]
fn a_stored_message_that_waits_counts_its_receivers() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    // The leases of `on` and of one message, and three messages that wait.
    let mut world = two_publishers(held(TOPIC, 2) + held(TOPIC, 1) + 3 * weight(1));
    let first = given_state(&mut world, CONN, b"on");
    for (raw, text) in (1..).zip([b"1", b"2", b"3", b"4", b"5"]) {
        let next = given_state_as(&mut world, 11, raw, text);
        let said = answered(&mut world, committed(&next));
        let lost = [(None, 2, CapacityExceeded)];
        let lost = &lost[..usize::from(raw > 3)];
        assert_eq!((both(&said), &losses(&said)[..]), (nothing(), lost));
    }
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"on", b"3", b"4", b"5"]));
    assert!(world.owner.qos0_queues.is_settled());
}

/// A command that is stored without room for its message is the oldest that
/// waits: it gives way itself, a Will as well, and not the later message of its
/// client.
#[test]
fn a_stored_message_without_room_gives_way_to_a_later_one() {
    use crate::contract::pubsub::Qos0DropReason::CapacityExceeded;
    for is_will in [false, true] {
        // Two leases, and one message that waits.
        let mut world = two_publishers(held(TOPIC, 2) + held(TOPIC, 1) + weight(1));
        let first = given_state(&mut world, 11, b"on");
        let second = if is_will {
            close(&mut world, CONN);
            let (last, _) = will_with(&mut world, Qos::AtLeastOnce, true, b"a");
            begin(&mut world, 20, b"p1-producer");
            last
        } else {
            given_state(&mut world, CONN, b"a")
        };
        let from = if is_will { 20 } else { CONN };
        assert_eq!(state(&mut world, from, 1, b"b"), nothing());
        let said = answered(&mut world, committed(&second));
        let lost = vec![(None, 2, CapacityExceeded)];
        assert_eq!((both(&said), losses(&said)), (nothing(), lost));
        let sent = answered(&mut world, committed(&first));
        assert_eq!(both(&sent), each(&[b"on", b"b"]), "Will {is_will}");
        assert!(world.owner.qos0_queues.is_settled());
    }
}

/// The messages that wait were accepted: they leave after the end of their
/// publisher.
#[test]
fn what_waits_leaves_after_the_end_of_its_publisher() {
    let mut world = two_publishers(1 << 16);
    let first = given_state(&mut world, 11, b"on");
    assert_eq!(state(&mut world, CONN, 1, b"off"), nothing());
    close(&mut world, CONN);
    let sent = answered(&mut world, committed(&first));
    assert_eq!(both(&sent), each(&[b"on", b"off"]));
    assert!(world.owner.qos0_queues.is_settled());
}
