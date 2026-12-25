//! A command on a message that the store no longer has. The client did nothing
//! wrong: it stays, and the message leaves the memory.
use super::fenced_delivery::{closes, key, persisted, qos2_ack, sent};
use super::*;
use crate::contract::live::Qos0Frame;
use crate::contract::message_expiry::ExpiredDelivery;

const NONE: StoreOutcome = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);

fn turn(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    apply(owner, Input::WorkAvailable { session: TARGET })
}

/// The first command, a claim or a consumption, on the message `index`.
fn asked(effects: &[(EffectId, Effect)], index: u32) -> Option<(EffectId, Command)> {
    effects.iter().find_map(|(id, effect)| {
        let Effect::Persist { command } = effect else {
            return None;
        };
        let asked = match command.recipe.get() {
            Recipe::ClaimDelivery(claim) => claim.delivery,
            Recipe::ConsumeDelivery(consume) => consume.delivery,
            _ => return None,
        };
        (asked == delivery(index)).then(|| (*id, command.clone()))
    })
}

fn sends(effects: &[(EffectId, Effect)], index: u32) -> bool {
    effects.iter().any(|(_, effect)| match effect {
        Effect::EmitPublish { delivery: sent, .. }
        | Effect::EmitQos0 {
            frame: Qos0Frame::Stored { delivery: sent, .. },
            ..
        } => *sent == delivery(index),
        _ => false,
    })
}

/// The message after it goes, whether the store answers on it before or after.
#[test]
fn a_message_removed_before_its_claim_closes_no_client() {
    for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
        for next_first in [false, true] {
            let case = (qos, next_first);
            let mut owner = world();
            for index in 0..2 {
                queued(&mut owner, index);
                owner.pubsub.deliveries.row_mut(index as usize).qos = qos;
            }
            let mut asked_for = turn(&mut owner);
            asked_for.extend(turn(&mut owner));
            let (effect, first) = asked(&asked_for, 0).expect("the first message");
            let (next_effect, next) = asked(&asked_for, 1).expect("the next message");
            if next_first {
                let effects = known(&mut owner, next_effect, &next);
                assert!(!sends(&effects, 1), "{case:?}: sent before the first");
            }
            let mut effects = apply(&mut owner, outcome(effect, &first, NONE));
            assert!(
                owner.pubsub.delivery(delivery(0)).is_none(),
                "{case:?}: it stays in memory"
            );

            // Its removal is known after that.
            let removed = ExpiredDelivery {
                delivery: delivery(0),
                target: TARGET,
                payload_len: 0,
                qos,
            };
            let removal = Input::MessagesExpired {
                deliveries: BoundedVec::from_slice(&[removed], 1).unwrap(),
            };
            effects.extend(apply(&mut owner, removal));
            if !next_first {
                effects.extend(known(&mut owner, next_effect, &next));
            }
            effects.extend(turn(&mut owner));
            assert!(!closes(&effects), "{case:?}: {effects:?}");
            assert!(sends(&effects, 1), "{case:?}: not sent: {effects:?}");
        }
    }
}

/// A PUBACK for a message that has already ended in the store.
#[test]
fn an_acknowledgement_of_a_message_that_has_ended_closes_no_client() {
    let mut owner = world();
    let packet_id = sent(&mut owner, Qos::AtLeastOnce);
    let target = owner.puback_target(key(), packet_id);
    let puback = apply(
        &mut owner,
        Input::ObservedPuback {
            connection: key(),
            packet_id,
            reason: 0,
            target,
        },
    );
    let (effect, finish) = persisted(&puback).expect("finish");
    let refused = apply(&mut owner, outcome(effect, &finish, NONE));
    assert!(!closes(&refused), "{refused:?}");
    assert!(owner.pubsub.deliveries.is_empty(), "it stays in memory");
    assert_eq!(owner.pubsub.free_packet_id(TARGET, 1), Some(packet_id));

    // It holds back nothing of what comes after it.
    queued(&mut owner, 1);
    let (effect, next) = asked(&turn(&mut owner), 1).expect("the next message");
    assert!(sends(&known(&mut owner, effect, &next), 1), "not sent");
}

/// The same with a PUBREC: the client receives its PUBREL, and the message
/// leaves the memory at the PUBCOMP.
#[test]
fn a_pubrec_of_a_message_that_has_ended_is_answered() {
    let mut owner = world();
    let packet_id = sent(&mut owner, Qos::ExactlyOnce);
    let pubrec = qos2_ack(&mut owner, Qos2Ack::Pubrec, packet_id);
    let (effect, prepare) = persisted(&pubrec).expect("PUBREL readiness");
    let mut effects = apply(&mut owner, outcome(effect, &prepare, NONE));
    assert!(!closes(&effects), "{effects:?}");
    effects.extend(turn(&mut owner));
    assert!(
        effects.iter().any(|(_, e)| matches!(e, Effect::EmitFrame {
            frame: OutboundFrame::Pubrel { packet_id: observed }, ..
        } if *observed == packet_id)),
        "{effects:?}"
    );
    let pubcomp = qos2_ack(&mut owner, Qos2Ack::Pubcomp, packet_id);
    let (effect, finish) = persisted(&pubcomp).expect("finish after PUBCOMP");
    let refused = apply(&mut owner, outcome(effect, &finish, NONE));
    assert!(!closes(&refused), "{refused:?}");
    assert!(owner.pubsub.deliveries.is_empty());
}
