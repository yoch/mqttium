//! A client that comes back on another connection may have lost its state, and
//! give the Packet Identifiers of its open exchanges to other messages. Taken
//! for a copy, such a message would be acknowledged and lost (record 0001,
//! `Owner::belongs_to`).

use super::*;

/// The connection on which the producer comes back.
const BACK: u64 = 11;

/// A message under the identifier 7, on the connection `BACK`.
fn sends(qos: Qos, payload: &[u8], dup: bool) -> Input {
    let mut input = publish_with(BACK, 7, qos, payload);
    if let Input::Packet {
        packet: InboundPacket::Publish { dup: flag, .. },
        ..
    } = &mut input
    {
        *flag = dup;
    }
    input
}

fn comes_back(world: &mut World) {
    assert_eq!(
        world.sent(connect(BACK, b"p1-producer")),
        ["CloseConnection", "EmitConnack"]
    );
}

/// `input` waits for an exchange, and nothing changes. Returns what ends the
/// exchange that it waits for, if that is not asked for yet.
fn waits(world: &mut World, input: &impl Fn() -> Input) -> Option<Input> {
    let before = world.snapshot();
    let end = world.owner.replaced_by(&input());
    assert_eq!(
        world.step(input()),
        StepOutcome::NeedCapacity {
            input: input(),
            need: CapacityNeed {
                resource: Resource::ExchangeSlots,
                amount: 1,
                wake: WakeCondition::ResourceReleased,
            },
            work_used: WorkUnits::new(1),
        }
    );
    assert_eq!(world.snapshot(), before);
    end
}

/// `input` is stored as a message of its own, and answered on `BACK`.
fn is_stored(world: &mut World, input: Input) {
    let earlier: Vec<_> = world.flights.iter().map(|flight| flight.facts).collect();
    let answer = match &input {
        Input::Packet {
            packet:
                InboundPacket::Publish {
                    qos: Qos::ExactlyOnce,
                    ..
                },
            ..
        } => "EmitPubrec",
        _ => "EmitPuback",
    };
    let admission = world.submit(input);
    assert!(!earlier.contains(&admission.facts), "a new publication");
    assert_eq!(world.phase(7), PENDING);
    world.applied(committed(&admission));
    assert_eq!(frames(world), [(answer, BACK)]);
}

/// At QoS 1 no message is a copy on another connection, the same content with
/// DUP included: delivered twice, it is no fault of the broker.
#[test]
fn a_message_under_the_identifier_of_one_at_qos_1_is_stored_beside_it() {
    for (qos, payload) in [
        (Qos::AtLeastOnce, &b"same"[..]),
        (Qos::AtLeastOnce, b"other"),
        (Qos::ExactlyOnce, b"same"),
    ] {
        for dup in [false, true] {
            let mut world = World::connected();
            let first = world.submit(qos1_publish(7, 1, false));
            comes_back(&mut world);
            let second = world.submit(sends(qos, payload, dup));
            assert_ne!(first.facts, second.facts);
            // The first is stored for its receivers, and has no answer.
            assert!(world.sent(committed(&first)).is_empty());
            assert_eq!(world.in_flight(7).operation, second.operation);
            world.applied(committed(&second));
            let answer = if qos == Qos::AtLeastOnce {
                "EmitPuback"
            } else {
                "EmitPubrec"
            };
            assert_eq!(frames(&mut world), [(answer, BACK)], "{qos:?}, DUP {dup}");
        }
    }
}

/// Two exchanges have one identifier then: whatever the store says of the first,
/// the identifier leads to the second.
#[test]
fn the_end_of_the_first_exchange_at_qos_1_leaves_the_identifier_to_the_second() {
    let replaced = || {
        let mut world = World::connected();
        let first = world.submit(qos1_publish(7, 1, false));
        comes_back(&mut world);
        let second = world.submit(sends(Qos::AtLeastOnce, b"other", false));
        (world, first, second)
    };
    let ends = |world: &mut World, first: &Flight, end: Input| {
        assert!(world.sent(end).is_empty());
        assert_eq!(used(world), (15, 1), "the first gave its room back");
        absorbed(world, unknown(first));
    };
    let (mut world, first, second) = replaced();
    ends(&mut world, &first, committed(&first));
    assert_eq!(world.in_flight(7).operation, second.operation);

    let (mut world, first, second) = replaced();
    ends(&mut world, &first, rejected(&first));
    assert_eq!(world.in_flight(7).operation, second.operation);

    // Its answer is late: it is asked for again, under its own operation.
    let (mut world, first, second) = replaced();
    assert_eq!(
        world.sent(deadline(first.deadline)),
        ["ResolveAndFence", "ArmDeadline"]
    );
    assert_eq!(world.in_flight(7).operation, second.operation);
    ends(&mut world, &first, committed(&first));
    world.applied(committed(&second));
    let ack = world.drain().remove(0);
    assert_eq!(kind(&ack.1), "EmitPuback");
    world.applied(written(&ack));
    assert_eq!(used(&world), (0, 0));
    assert!(world.owner.slots.is_empty());
}

/// At QoS 2 the content tells, whatever DUP says. How long the message is of use
/// is no part of it: a client may send what is left of its interval.
#[test]
fn the_same_content_at_qos_2_is_a_copy_whatever_dup_says() {
    for (dup, interval) in [(false, None), (true, None), (true, Some(3))] {
        let mut world = World::await_pubrel();
        comes_back(&mut world);
        let mut copy = sends(Qos::ExactlyOnce, b"payload", dup);
        if let Input::Packet {
            packet: InboundPacket::Publish { expiry, .. },
            ..
        } = &mut copy
        {
            *expiry = interval.map(|interval| MessageExpiry {
                observed: MessageTime { logical: 1 },
                interval,
            });
        }
        world.applied(copy);
        assert_eq!(frames(&mut world), [("EmitPubrec", BACK)], "DUP {dup}");
        assert_eq!(world.flights.len(), 1, "stored once");
    }
}

/// Another message waits for the end of the exchange, that it asks for itself:
/// the client has forgotten that it owes a PUBREL. Nobody has the PUBCOMP.
#[test]
fn another_message_ends_an_exchange_at_qos_2_and_is_stored_after_it() {
    for (qos, payload, dup) in [
        (Qos::ExactlyOnce, &b"other"[..], false),
        (Qos::ExactlyOnce, b"other", true),
        (Qos::AtLeastOnce, b"payload", true),
    ] {
        let mut world = World::await_pubrel();
        comes_back(&mut world);
        let second = || sends(qos, payload, dup);
        let end = waits(&mut world, &second).expect("an end to ask for");
        let release = world.submit(end);
        assert!(matches!(release.facts, CommitFacts::InboundReleased { .. }));
        assert_eq!(waits(&mut world, &second), None, "asked for once");
        assert!(world.sent(committed(&release)).is_empty());
        is_stored(&mut world, second());
    }
}

/// While the first message is being stored, the other one waits: its receivers
/// must have the first.
#[test]
fn another_message_waits_for_the_first_at_qos_2_to_be_stored() {
    let mut world = World::admission_pending();
    comes_back(&mut world);
    let second = || sends(Qos::ExactlyOnce, b"other", false);
    assert_eq!(waits(&mut world, &second), None);
    let first = world.flights[0];
    assert!(world.sent(committed(&first)).is_empty());
    let end = waits(&mut world, &second).expect("an end to ask for");
    let release = world.submit(end);
    assert!(world.sent(committed(&release)).is_empty());
    is_stored(&mut world, second());
}

/// Once its client sent a PUBREL, no PUBLISH belongs to an exchange, not even
/// one of the same content (MQTT-4.3.3-6): it waits for the release, in each of
/// its states. One that the store refused with a fence goes again.
#[test]
fn the_same_content_after_the_pubrel_is_another_message() {
    for (state, mut world) in releases(CONN) {
        comes_back(&mut world);
        let second = || sends(Qos::ExactlyOnce, b"payload", false);
        assert_eq!(waits(&mut world, &second), None, "{state}");
        released(&mut world, state);
        assert_eq!(frames(&mut world), [], "{state}");
        is_stored(&mut world, second());
    }
}

/// The same for a release that another message asked for, without room for its
/// effects or refused with a fence: its client is there, and it goes on.
#[test]
fn a_release_that_another_message_asked_for_goes_to_its_end() {
    let second = || sends(Qos::ExactlyOnce, b"other", false);
    for state in ["requested", "fenced"] {
        let mut world = World::await_pubrel();
        comes_back(&mut world);
        let end = waits(&mut world, &second).expect("an end to ask for");
        if state == "requested" {
            let hold = nonzero(world.outbox().free_slots() - 1);
            let held = world.outbox().reserve(hold).expect("free");
            world.applied(end);
            assert_eq!(world.outbox().release(held), Ok(hold.get()));
            assert_eq!(world.phase(7), Some(ExchangePhase::ReleaseRequested));
        } else {
            let release = world.submit(end);
            world.applied(fenced(&release));
            world.drain();
        }
        assert_eq!(waits(&mut world, &second), None, "{state}");
        released(&mut world, state);
        assert_eq!(frames(&mut world), [], "{state}");
        is_stored(&mut world, second());
    }
}

/// What the message of an exchange says comes back from the store: after a stop
/// too, the same message at QoS 2 is a copy, and another one is stored.
#[test]
fn a_message_under_the_identifier_of_a_recovered_exchange_is_stored_too() {
    let recovered = || {
        let mut facts = fixture(EPOCH);
        facts.push(exchange_fact(PRODUCER, 7, 1));
        let mut world = World::cold(EPOCH, CAPACITY);
        world.applied(page(&facts, true));
        assert_eq!(world.sent(connect(BACK, b"p1-producer")), ["EmitConnack"]);
        world
    };
    let mut world = recovered();
    world.applied(sends(Qos::ExactlyOnce, b"payload", false));
    assert_eq!(frames(&mut world), [("EmitPubrec", BACK)]);
    assert_eq!(world.phase(7), AWAIT);

    for (qos, payload) in [
        (Qos::ExactlyOnce, &b"other"[..]),
        (Qos::AtLeastOnce, b"payload"),
    ] {
        let mut world = recovered();
        let second = || sends(qos, payload, true);
        let end = waits(&mut world, &second).expect("an end to ask for");
        let release = world.submit(end);
        assert!(world.sent(committed(&release)).is_empty());
        is_stored(&mut world, second());
    }
}

/// An exchange at QoS 2 always knows what its message says. If it did not, a
/// PUBLISH at QoS 2 would be a copy, whatever it says: stored as another message,
/// a copy would be delivered twice.
#[test]
fn an_exchange_that_does_not_know_its_message_takes_any_other_for_a_copy() {
    for state in ["being stored", "stored"] {
        let mut world = if state == "stored" {
            World::await_pubrel()
        } else {
            World::admission_pending()
        };
        let session = SessionId::new(PRODUCER);
        let slot = world.owner.slot_of(session, packet_id(7)).expect("open");
        assert!(world.owner.slots[slot].digest.take().is_some());
        comes_back(&mut world);
        // At QoS 1 it is another message still.
        let end = waits(&mut world, &|| sends(Qos::AtLeastOnce, b"other", false));
        assert_eq!(end.is_some(), state == "stored", "{state}");
        world.applied(sends(Qos::ExactlyOnce, b"other", false));
        assert_eq!(world.flights.len(), 1, "{state}: stored once");
        if state != "stored" {
            let first = world.flights[0];
            world.applied(committed(&first));
        }
        assert_eq!(frames(&mut world), [("EmitPubrec", BACK)], "{state}");
        assert_eq!(world.phase(7), AWAIT, "{state}");
    }
}

/// A message that its client may not send is refused at once, and the exchange
/// that has its identifier stays as it is.
#[test]
fn a_refused_message_leaves_the_exchange_of_its_identifier() {
    for mut world in [World::admission_pending(), World::await_pubrel()] {
        comes_back(&mut world);
        world.owner.set_message_size_limit(Some(7));
        let phase = world.phase(7);
        let effects = world.sent(sends(Qos::ExactlyOnce, b"too long", false));
        assert_eq!(effects, ["EmitPubrecRefusal"]);
        assert_eq!(world.phase(7), phase);
        assert_eq!(world.flights.len(), 1);
    }
}

/// The PUBREL of a refused message is answered for itself, and leaves the message
/// that is being stored under the same identifier (MQTT-4.3.3-11).
#[test]
fn the_pubrel_of_a_refused_message_leaves_the_one_being_stored() {
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = World::connected();
        let first = world.submit(ordered(CONN, 7, qos, 1));
        comes_back(&mut world);
        assert_eq!(world.sent(on(BACK, pubrel(7))), ["EmitPubcompNotFound"]);
        assert_eq!(world.in_flight(7).operation, first.operation);
        assert!(world.sent(committed(&first)).is_empty());
    }
}

/// The client comes back once more while its message waits. The end asked for on
/// a connection that is gone changes nothing: the next one asks again.
#[test]
fn a_message_that_waits_is_sent_again_on_a_third_connection() {
    const THIRD: u64 = 12;
    let second = || sends(Qos::ExactlyOnce, b"other", false);
    let third = || on(THIRD, second());
    for asked in [false, true] {
        let mut world = World::await_pubrel();
        comes_back(&mut world);
        let end = waits(&mut world, &second).expect("an end to ask for");
        if asked {
            let _ = world.submit(end);
            world.sent(connect(THIRD, b"p1-producer"));
            assert_eq!(waits(&mut world, &third), None);
        } else {
            world.sent(connect(THIRD, b"p1-producer"));
            absorbed(&mut world, end);
            let end = waits(&mut world, &third).expect("an end to ask for");
            let _ = world.submit(end);
        }
        let release = world.flights[1];
        assert!(world.sent(committed(&release)).is_empty());
        let admission = world.submit(third());
        world.applied(committed(&admission));
        assert_eq!(frames(&mut world), [("EmitPubrec", THIRD)]);
    }
}

/// The packet that follows a takeover finds no answer of the connection before,
/// held behind an earlier one: a message at QoS 1 that is stored has given its
/// identifier back, and one at QoS 2 waits for its PUBREL.
#[test]
fn the_first_packet_after_a_takeover_meets_no_held_answer() {
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = World::connected();
        let _ = world.submit(ordered(CONN, 8, Qos::AtLeastOnce, 1));
        let held = world.submit(ordered(CONN, 7, qos, 2));
        assert!(world.sent(committed(&held)).is_empty());
        comes_back(&mut world);
        let second = || sends(qos, b"other", false);
        if qos == Qos::ExactlyOnce {
            let end = waits(&mut world, &second).expect("an end to ask for");
            let release = world.submit(end);
            assert!(world.sent(committed(&release)).is_empty());
        }
        is_stored(&mut world, second());
    }
}

/// Only an exchange at QoS 2 of an earlier connection, that waits for its
/// PUBREL, ends for another message. On its own connection a PUBLISH is one more
/// copy, whatever it says.
#[test]
fn nothing_else_ends_for_another_message() {
    let end = |connection| Input::ReplaceExchange {
        connection: ConnectionGeneration::new(connection),
        packet_id: packet_id(7),
    };
    absorbed(&mut World::connected(), end(CONN));
    absorbed(&mut World::admission_pending(), end(CONN));
    absorbed(&mut World::release_pending(), end(CONN));
    let mut world = World::await_pubrel();
    absorbed(&mut world, end(CONN));
    absorbed(&mut world, end(BACK));
    assert_eq!(
        world.sent(publish_with(CONN, 7, Qos::ExactlyOnce, b"other")),
        ["EmitPubrec"]
    );
    comes_back(&mut world);
    absorbed(&mut world, end(CONN));
    // Its copy came on this one, and what the one before had asked for comes late.
    world.sent(sends(Qos::ExactlyOnce, b"payload", true));
    absorbed(&mut world, end(BACK));
    absorbed(&mut world, end(CONN));
    assert_eq!(world.phase(7), AWAIT);
}
