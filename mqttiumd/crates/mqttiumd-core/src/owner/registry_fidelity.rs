//! Owner behaviour at three points of the transition contract (record 0074,
//! as amended) where one guard point of a row held two owner behaviours: a
//! PUBLISH whose identifier is that of a pending SUBSCRIBE, a fenced refusal
//! repeated before the reissue of its release, and an answer held for the
//! reception order of its connection (record 0050). Fixtures from
//! `release_requested.rs` and `release_wake.rs`.

use super::release_requested::{CONN, WHOLE, applied, kinds, phase, publish, resumed_with, taken};
use super::release_wake::subscribe;
use super::*;

// An identifier collision precedes the guard every PUBLISH meets.

/// An owner with no exchange whose connection has its settings and a
/// SUBSCRIBE of identifier 40 waiting for its result.
fn subscribed() -> Owner {
    let mut owner = resumed_with(64, 0);
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    let effects = applied(&mut owner, subscribe(40, 1));
    assert!(kinds(&effects).contains(&"Persist"), "{effects:?}");
    owner
}

/// While SUBSCRIBE(40) waits for its result, a valid QoS 2 PUBLISH of
/// another identifier on the same connection is handed back intact (the
/// guard every PUBLISH meets), and one of identifier 40, whose slot is
/// Absent, closes the connection with room for the close: the collision is
/// judged before that guard. No other inbound state of identifier 40 can
/// meet the collision: a SUBSCRIBE reusing the identifier of an exchange
/// closes the connection, and while it is pending no PUBLISH of its
/// identifier creates one.
#[test]
fn a_publish_of_the_identifier_of_a_pending_subscribe_closes_before_the_gate() {
    // The unrelated identifier: held back.
    let mut owner = subscribed();
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(41, 2), WHOLE);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("held back: {outcome:?}");
    };
    assert_eq!(input, publish(41, 2), "handed back intact");
    assert_eq!(need.resource, Resource::ResultSlots);
    assert_eq!(need.wake, WakeCondition::ResultDelivered);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(owner.outbox().len(), 0, "nothing emitted");
    assert_eq!(phase(&owner, 41), None);

    // The colliding identifier: closed, with the box empty.
    let mut owner = subscribed();
    assert_eq!(owner.outbox().len(), 0, "room for the close");
    assert_eq!(phase(&owner, 40), None, "the inbound slot is Absent");
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(40, 2), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "the collision is judged before the gate: {outcome:?}"
    );
    assert_eq!(kinds(&taken(&mut owner)), ["CloseConnection"]);
    let drawn = owner.counters;
    assert_eq!(drawn.operation, counters.operation, "no admission drawn");
    assert_eq!(drawn.publication, counters.publication);
    assert_eq!(drawn.deadline, counters.deadline);
    assert_eq!(phase(&owner, 40), None, "no exchange");

    // A SUBSCRIBE reusing the identifier of an exchange closes: the
    // collision has no other inbound state.
    let mut owner = resumed_with(64, 1);
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AwaitPubrel));
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    assert_eq!(
        kinds(&applied(&mut owner, subscribe(1, 1))),
        ["CloseConnection"]
    );
}
