//! The bytes of a PUBLISH move into the effect that carries them only once
//! its step is committed (`Owner::emit_lent_qos0`,
//! `Owner::lend_admitted_payload`): a step refused after its plan hands the
//! PUBLISH back whole, and the same input, offered again, emits the same
//! bytes.
use super::*;

const PUBLISHER: ConnectionGeneration = ConnectionGeneration::new(11);

/// A publisher on `PUBLISHER` and the target subscribed to `t/lent` at `qos`.
fn subscribed(qos: Qos) -> Owner {
    let mut owner = world_with_exchanges(64);
    owner.enable_inline_claims();
    owner.pubsub.volatile = VolatileQueue::new(512, 8);
    owner.pubsub.outgoing_limit = 1_048_576;
    let _ = apply(
        &mut owner,
        Input::Packet {
            connection: PUBLISHER,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"other"),
            },
        },
    );
    let _ = apply(
        &mut owner,
        Input::ConnectionSettings {
            connection: PUBLISHER,
            receive_maximum: 64,
            maximum_packet_size: 4096,
        },
    );
    let filters = crate::contract::pubsub::FilterList::copy_from(&[
        crate::contract::pubsub::SubscriptionFilter {
            filter: bytes(b"t/lent"),
            qos,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        },
    ])
    .unwrap();
    let subscribe = apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                packet_id: InboundPacketId::new(1).unwrap(),
                filters,
                denied: 0,
            },
        },
    );
    let (effect, Effect::Persist { command }) = &subscribe[0] else {
        panic!("a subscription is stored: {subscribe:?}");
    };
    let _ = apply(
        &mut owner,
        Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: Revision::new(1),
                    replayed: 0,
                    replayed_qos0: 0,
                    replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
                },
            )),
        },
    );
    owner
}

fn publish(qos: Qos, seq: u64) -> Input {
    Input::Packet {
        connection: PUBLISHER,
        ingress_order: seq,
        packet: InboundPacket::Publish {
            topic: bytes(b"t/lent"),
            qos,
            retain: false,
            dup: false,
            packet_id: (qos != Qos::AtMostOnce)
                .then(|| InboundPacketId::new(u16::try_from(seq).unwrap()).unwrap()),
            expiry: None,
            properties: None,
            payload: bytes(&seq.to_be_bytes()),
        },
    }
}

/// Steps publications without dispatching their effects until one step is
/// refused; returns its sequence number after checking that the refused
/// input came back whole.
fn until_refused(owner: &mut Owner, qos: Qos) -> u64 {
    owner.pubsub.rebuild_indices();
    for seq in 1..200 {
        match owner.step_checked(publish(qos, seq), TURN) {
            StepOutcome::Applied { .. } => {}
            StepOutcome::NeedCapacity { input, .. } => {
                assert_eq!(
                    input,
                    publish(qos, seq),
                    "the refused PUBLISH comes back whole"
                );
                return seq;
            }
            other => panic!("publication {seq}: {other:?}"),
        }
    }
    panic!("no publication was refused");
}

#[test]
fn a_qos0_publish_refused_after_its_plan_is_handed_back_whole_and_emitted_again() {
    let mut owner = subscribed(Qos::AtMostOnce);
    let refused = until_refused(&mut owner, Qos::AtMostOnce);
    assert!(refused > 1, "some publications were applied first");
    let before = drain(&mut owner);
    let emitted: Vec<_> = before
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitQos0 { topic, payload, .. } => {
                assert_eq!(topic.as_slice(), b"t/lent");
                Some(payload.as_slice().to_vec())
            }
            _ => None,
        })
        .collect();
    let expected: Vec<_> = (1..refused).map(|seq| seq.to_be_bytes().to_vec()).collect();
    assert_eq!(
        emitted, expected,
        "each applied publication emitted its own bytes"
    );
    let again = apply(&mut owner, publish(Qos::AtMostOnce, refused));
    let [(_, Effect::EmitQos0 { topic, payload, .. })] = again.as_slice() else {
        panic!("the PUBLISH offered again is emitted: {again:?}");
    };
    assert_eq!(topic.as_slice(), b"t/lent");
    assert_eq!(payload.as_slice(), &refused.to_be_bytes());
}

/// QoS 0 publications fill the outbox first (the subscription grants QoS 1,
/// the publications ask for 0): the admission that follows is planned, then
/// refused for want of effect slots.
#[test]
fn a_qos1_admission_refused_after_its_plan_is_handed_back_whole_and_admitted_again() {
    let mut owner = subscribed(Qos::AtLeastOnce);
    let filled = until_refused(&mut owner, Qos::AtMostOnce);
    let input = publish(Qos::AtLeastOnce, filled);
    let StepOutcome::NeedCapacity { input, need, .. } = owner.step_checked(input, TURN) else {
        panic!("the admission is refused while the outbox is full");
    };
    assert_ne!(
        need.resource,
        Resource::ExchangeSlots,
        "refused after its plan: {need:?}"
    );
    assert_eq!(
        input,
        publish(Qos::AtLeastOnce, filled),
        "the refused PUBLISH comes back whole"
    );
    let _ = drain(&mut owner);
    let again = apply(&mut owner, input);
    let Some(command) = again.iter().find_map(|(_, effect)| match effect {
        Effect::Persist { command } => Some(command),
        _ => None,
    }) else {
        panic!("the PUBLISH offered again is admitted: {again:?}");
    };
    assert!(
        matches!(
            command.recipe.get(),
            Recipe::AdmitPublication(_) | Recipe::ClaimedPublication(_)
        ),
        "{command:?}"
    );
    assert_eq!(command.payload, Some(bytes(&filled.to_be_bytes())));
}
