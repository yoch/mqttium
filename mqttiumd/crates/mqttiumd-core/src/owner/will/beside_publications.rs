//! A Will and the publications of other clients. A busy broker always has
//! one with the store: each leaves before the answer to the one ahead of
//! it. Neither the read of a Will nor its command waits for a moment
//! without any.

use super::super::*;
use super::capacity_wake::{CONN, applied, bytes, will, world};
use alloc::vec::Vec;

/// The publications that follow one another while a Will is due.
const TRAFFIC: u16 = 100;

type Effects = Vec<(EffectId, Effect)>;

/// The QoS 1 message `id` of `subscriber`: its command.
fn published(owner: &mut Owner, id: u16) -> Effects {
    let effects = applied(
        owner,
        Input::Packet {
            connection: CONN,
            ingress_order: u64::from(id),
            packet: InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos: Qos::AtLeastOnce,
                retain: false,
                dup: false,
                packet_id: InboundPacketId::new(id),
                topic: bytes(b"atelier/temperature"),
                payload: bytes(b"21"),
            },
        },
    );
    assert!(!effects.is_empty(), "the message {id} waits");
    effects
}

/// The store commits the message among `effects`: what leaves then.
fn stored(owner: &mut Owner, effects: &Effects) -> Effects {
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("no command: {effects:?}");
    };
    let Recipe::AdmitPublication(value) = command.recipe.get() else {
        panic!("not a publication: {command:?}");
    };
    applied(
        owner,
        Input::StoreResult {
            effect: *effect,
            operation: value.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
                publication: value.publication,
                exchange: value.source.exchange,
            })),
        },
    )
}

/// The message 1 is with the store when `input` comes, and messages follow
/// one another from then on: the next is with the store before the one ahead
/// is answered. The effect that `input` asked for, and that `wanted` knows,
/// leaves the box before the end of them.
#[track_caller]
fn leaves_amid_messages(owner: &mut Owner, input: Input, wanted: impl Fn(&Effect) -> bool) {
    let mut ahead = published(owner, 1);
    let mut left = applied(owner, input);
    for id in 2..=TRAFFIC {
        if left.iter().any(|(_, effect)| wanted(effect)) {
            return;
        }
        let next = published(owner, id);
        left = stored(owner, &ahead);
        left.extend(next.iter().cloned());
        ahead = next;
    }
    panic!("{TRAFFIC} messages went, and it is still in the box");
}

#[test]
fn a_will_is_read_while_messages_follow_one_another() {
    leaves_amid_messages(&mut world(), Input::DiscoverWills, |effect| {
        matches!(effect, Effect::LoadWills { .. })
    });
}

#[test]
fn a_will_goes_while_messages_follow_one_another() {
    let mut owner = world();
    let load = applied(&mut owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    let page = Input::WillPage {
        effect: *effect,
        items: BoundedVec::from_slice(&[will(9)], 1).expect("one"),
        next: None,
        next_due: None,
    };
    leaves_amid_messages(&mut owner, page, |effect| {
        matches!(effect, Effect::Persist { command }
            if matches!(command.recipe.get().inner_publication(), Recipe::WillPublication(_)))
    });
}
