//! A retained Will and the retained QoS 0 messages of other clients. The
//! Will takes its place behind those submitted before it (record 0071) and
//! waits for none. It is given to its receivers once it is stored: the
//! messages of its topic, and no others, wait for that.

use super::super::*;
use super::capacity_wake::{
    CONN, WHOLE, admission, applied, bytes, read, refused, taken, will, world,
};
use crate::contract::ids::LogicalTime;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use alloc::vec::Vec;

const STATUS: &[u8] = b"atelier/presence/status";

/// The retained QoS 0 message `order` of `subscriber`, on `topic`.
fn retained(order: u64, topic: &[u8]) -> Input {
    Input::Packet {
        connection: CONN,
        ingress_order: order,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            qos: Qos::AtMostOnce,
            retain: true,
            dup: false,
            packet_id: None,
            topic: bytes(topic),
            payload: bytes(b"online"),
        },
    }
}

/// Offers the message `order` on `topic`: its command if it is admitted, none
/// if it waits.
fn offered(owner: &mut Owner, order: u64, topic: &[u8]) -> Option<Vec<(EffectId, Effect)>> {
    match owner.step_checked(retained(order, topic), WHOLE) {
        StepOutcome::Applied { .. } => Some(taken(owner)),
        StepOutcome::NeedCapacity { need, .. } => {
            assert_eq!(need.wake, WakeCondition::ResultDelivered);
            None
        }
        outcome => panic!("{outcome:?}"),
    }
}

/// The store commits the command among `effects`.
fn commit(owner: &mut Owner, effects: &[(EffectId, Effect)]) {
    super::capacity_wake::commit(owner, effects, |recipe| match recipe {
        Recipe::RetainedQos0(value) => CommitFacts::RetainedQos0Stored {
            publication: value.publication,
        },
        Recipe::WillPublication(value) => CommitFacts::WillPublished {
            will: value.will,
            publication: value.publication,
        },
        other => panic!("not a retained mutation: {other:?}"),
    });
}

/// The store has not executed the message whose command is among `effects`,
/// and never will: the end of the delay after which it goes again.
fn fenced(owner: &mut Owner, effects: &[(EffectId, Effect)]) -> Input {
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("no command: {effects:?}");
    };
    let effects = applied(
        owner,
        Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        },
    );
    delay(&effects)
}

/// The end of the delay that `effects` start, alone.
fn delay(effects: &[(EffectId, Effect)]) -> Input {
    let [(_, Effect::ArmDeadline { token, .. })] = effects else {
        panic!("it is not kept: {effects:?}");
    };
    Input::Deadline {
        token: *token,
        now: LogicalTime::new(100),
    }
}

/// The delay of a message `ends`, and a newer value of its topic is stored: it
/// is dropped.
fn dropped(owner: &mut Owner, ends: Input) {
    let effects = applied(owner, ends);
    assert!(
        matches!(effects.as_slice(), [(_, Effect::Qos0Dropped { .. })]),
        "{effects:?}"
    );
    assert!(owner.pubsub.retained.is_empty());
}

/// Whatever retained messages are in flight, unanswered or fenced, on its
/// topic or on another, a retained Will is planned as soon as it is read.
#[test]
fn a_retained_will_waits_for_no_retained_message() {
    let mut owner = world();
    for (order, topic) in [(1, STATUS), (2, STATUS), (3, b"atelier/flow")] {
        let command = offered(&mut owner, order, topic).expect("the list has room");
        if order == 1 {
            fenced(&mut owner, &command);
        }
    }
    admission(&read(&mut owner, &[will(9)]));
}

/// A retained message goes to its connected receivers at once, a Will once it
/// is stored: a message of the topic of a retained Will in flight waits for its
/// answer, and is stored after it. Those of the other topics go on.
#[test]
fn a_retained_message_waits_for_a_retained_will_of_its_topic_only() {
    let mut owner = world();
    let planned = read(&mut owner, &[will(9)]);
    admission(&planned);
    assert!(
        offered(&mut owner, 1, STATUS).is_none(),
        "it passed the Will"
    );
    let other = offered(&mut owner, 1, b"atelier/flow").expect("held by a Will elsewhere");
    commit(&mut owner, &planned);
    commit(&mut owner, &other);
    assert!(offered(&mut owner, 2, STATUS).is_some());

    // Refused, the Will is read again later and holds nobody meanwhile.
    let mut owner = world();
    refused(&mut owner, RejectReason::Fenced);
    assert!(offered(&mut owner, 1, STATUS).is_some());

    // Nor does a Will that is not retained.
    let mut plain = will(9);
    plain.spec.retain = false;
    let mut owner = world();
    admission(&read(&mut owner, core::slice::from_ref(&plain)));
    assert!(offered(&mut owner, 1, STATUS).is_some());
}

/// The device says "online" and the store fences it; then its Will says
/// "offline". Once the Will is stored, "online" does not come back over it. If
/// the Will is refused, "online" is still owed, and the Will goes after it.
#[test]
fn a_message_kept_since_before_a_retained_will_does_not_come_back_over_it() {
    let mut owner = world();
    let command = offered(&mut owner, 1, STATUS).expect("the list has room");
    let ends = fenced(&mut owner, &command);
    let planned = read(&mut owner, &[will(9)]);
    commit(&mut owner, &planned);
    dropped(&mut owner, ends);

    let mut owner = world();
    let command = offered(&mut owner, 1, STATUS).expect("the list has room");
    let ends = fenced(&mut owner, &command);
    let token = refused(&mut owner, RejectReason::Fenced);
    let again = applied(&mut owner, ends);
    let now = LogicalTime::new(100);
    applied(&mut owner, Input::Deadline { token, now });
    admission(&read(&mut owner, &[will(9)]));
    commit(&mut owner, &again);
}

/// The Will is in flight when the delay of the message before it ends: the
/// message waits for the answer, which decides.
#[test]
fn a_message_kept_since_before_a_retained_will_waits_for_its_answer() {
    let mut owner = world();
    let command = offered(&mut owner, 1, STATUS).expect("the list has room");
    let ends = fenced(&mut owner, &command);
    let planned = read(&mut owner, &[will(9)]);
    admission(&planned);
    let ends = delay(&applied(&mut owner, ends));
    commit(&mut owner, &planned);
    dropped(&mut owner, ends);
}

/// A Will that is not retained is a later message of its client. If that
/// client goes on with its session, the second issue of a retained message it
/// sent before does not reach who subscribed meanwhile: it would come after
/// the Will. The Will of another client has no order with it.
#[test]
fn a_will_that_is_not_retained_passes_the_older_messages_of_its_client() {
    for (session, passed) in [(1, true), (99, false)] {
        let mut owner = world();
        offered(&mut owner, 1, STATUS).expect("the list has room");
        let asked = applied(
            &mut owner,
            Input::Packet {
                connection: CONN,
                ingress_order: 2,
                packet: InboundPacket::Subscribe {
                    denied: 0,
                    packet_id: InboundPacketId::new(1).expect("non-zero"),
                    filters: FilterList::copy_from(&[SubscriptionFilter {
                        filter: bytes(STATUS),
                        qos: Qos::AtLeastOnce,
                        options: SubscriptionOptions::DEFAULT,
                    }])
                    .expect("one"),
                },
            },
        );
        super::capacity_wake::commit(&mut owner, &asked, |_| CommitFacts::SubscriptionsChanged {
            session: SessionId::new(1),
            route_revision: Revision::new(2),
            replayed: 0,
            replayed_qos0: 0,
            cutoff_rev: None,
        });
        assert!(owner.pubsub.retained.has_notes());
        let mut plain = will(9);
        plain.spec.retain = false;
        plain.session = SessionId::new(session);
        admission(&read(&mut owner, core::slice::from_ref(&plain)));
        assert_eq!(!owner.pubsub.retained.has_notes(), passed, "{session}");
    }
}
