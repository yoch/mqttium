//! A command on a message that the store no longer has. The client did nothing
//! wrong: it stays, and the message leaves the memory.
use super::fenced_delivery::closes;
use super::*;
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
            origin: Qos0Origin::Consumed { delivery: sent, .. },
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
