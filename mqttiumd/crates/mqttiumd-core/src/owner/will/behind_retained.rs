//! A retained Will and the retained QoS 0 messages of other clients. The
//! owner holds one retained QoS 0 command at a time, and the Will waits
//! for it (record 0071). It waits for that one only: a constant flow of
//! such messages does not keep the Will from being published.

use super::super::*;
use super::capacity_wake::{CONN, WHOLE, admission, bytes, idle, read, taken, will, world};
use crate::contract::will::WillIntent;
use alloc::vec::Vec;

/// The retained QoS 0 message `order` of `subscriber`.
fn retained(order: u64) -> Input {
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
            topic: bytes(b"atelier/presence/status"),
            payload: bytes(b"online"),
        },
    }
}

/// Offers the message `order`: its command if it is admitted, none if it
/// waits.
fn offered(owner: &mut Owner, order: u64) -> Option<Vec<(EffectId, Effect)>> {
    match owner.step_checked(retained(order), WHOLE) {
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

/// The message 1 admitted, its command held, and `items` read meanwhile:
/// the Will is not planned.
fn held(items: &[WillIntent]) -> (Owner, Vec<(EffectId, Effect)>) {
    let mut owner = world();
    let command = offered(&mut owner, 1).expect("nothing is held");
    assert!(read(&mut owner, items).is_empty());
    assert!(owner.will_discovery_owed(), "the Will was forgotten");
    (owner, command)
}

/// Another retained message is offered as soon as the store has answered
/// one, for ever: the Will is planned after the command held when it was
/// read, and after no other. The flow goes on after it.
#[test]
fn a_retained_will_waits_for_one_retained_qos0_command() {
    let (mut owner, mut command) = held(&[will(9)]);
    let mut passed = 0;
    let planned = loop {
        commit(&mut owner, &command);
        let next = offered(&mut owner, 2);
        let effects = read(&mut owner, &[will(9)]);
        match next {
            None => break effects,
            Some(next) => command = next,
        }
        passed += 1;
        assert!(
            passed <= 1,
            "{passed} retained QoS 0 commands went before the retained Will"
        );
    };
    admission(&planned);
    // The Will is stored first: the message offered meanwhile is newer.
    assert!(
        offered(&mut owner, 2).is_none(),
        "a retained message was submitted beside the Will in flight"
    );
    commit(&mut owner, &planned);
    assert!(offered(&mut owner, 2).is_some(), "the flow did not resume");
}

/// A Will that is gone when it is read again holds nobody.
#[test]
fn a_retained_will_that_is_gone_lets_the_flow_resume() {
    let (mut owner, command) = held(&[will(9)]);
    commit(&mut owner, &command);
    idle(&mut owner);
    assert!(offered(&mut owner, 2).is_some());
}

/// A Will that is not retained waits for no retained command and holds
/// none. While the Wills are held (a policy reload, a stop), the flow is
/// not.
#[test]
fn a_retained_will_holds_the_flow_only_while_it_can_be_published() {
    let mut plain = will(9);
    plain.spec.retain = false;
    let mut owner = world();
    let command = offered(&mut owner, 1).expect("nothing is held");
    admission(&read(&mut owner, core::slice::from_ref(&plain)));
    commit(&mut owner, &command);
    assert!(offered(&mut owner, 2).is_some(), "held by a plain Will");

    let (mut owner, command) = held(&[will(9)]);
    owner.set_will_gated(true);
    commit(&mut owner, &command);
    assert!(offered(&mut owner, 2).is_some(), "held by a gated Will");
}
