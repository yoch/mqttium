//! Owner behaviour at three points of the transition contract (record 0074,
//! as amended) where one guard point of a row held two owner behaviours: a
//! PUBLISH whose identifier is that of a pending SUBSCRIBE, a fenced refusal
//! repeated before the reissue of its release, and an answer held for the
//! reception order of its connection (record 0050). Fixtures from
//! `release_requested.rs` and `release_wake.rs`.

use super::release_requested::{
    CONN, WHOLE, applied, kinds, phase, publish, pubrel, resumed_with, taken,
};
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

// A fenced refusal is answered once; the release then retains it until
// its reissue.

/// The deadline `effects` arm.
fn armed(effects: &[(EffectId, Effect)]) -> DeadlineToken {
    effects
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::ArmDeadline { token, .. } => Some(*token),
            _ => None,
        })
        .expect("a deadline")
}

/// A release result for the release of identifier 1 that `release`
/// submitted.
fn answer(release: (EffectId, OperationId), outcome: StoreOutcome) -> Input {
    Input::StoreResult {
        effect: release.0,
        operation: release.1,
        reply: StoreReply::Outcome(outcome),
    }
}

fn fenced() -> StoreOutcome {
    StoreOutcome::RejectedCertain(RejectReason::Fenced)
}

/// The release of identifier 1 submitted and refused as fenced once: the
/// owner, the release, and the deadline of its reissue.
fn fenced_once() -> (Owner, (EffectId, OperationId), DeadlineToken) {
    let mut owner = resumed_with(64, 1);
    let submitted = applied(&mut owner, pubrel(1, 1));
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    let release = submitted
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("the release");
    let first = applied(&mut owner, answer(release, fenced()));
    assert_eq!(kinds(&first), ["ArmDeadline"], "the first refusal arms");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
    (owner, release, armed(&first))
}

/// Delivered twice on the same release before its retry deadline, the
/// fenced refusal arms that deadline once. The second is current, answers
/// the retained Persist, agrees with the history and is fenced, the same
/// guard point as the first, yet it emits nothing and draws nothing; the
/// original deadline survives and reissues the release. While the refusal
/// is retained, a definitive refusal or an unknown answer is absorbed too,
/// and a commit contradicts it.
#[test]
fn a_second_fenced_refusal_of_a_release_arms_no_second_deadline() {
    let (mut owner, release, deadline) = fenced_once();
    let counters = owner.counters;
    let outcome = owner.step_checked(answer(release, fenced()), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "absorbed: {outcome:?}"
    );
    assert!(taken(&mut owner).is_empty(), "the repeat emits nothing");
    assert_eq!(owner.counters, counters, "no second deadline drawn");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
    let reissued = applied(
        &mut owner,
        Input::Deadline {
            token: deadline,
            now: crate::contract::ids::LogicalTime::new(10_000),
        },
    );
    assert_eq!(
        kinds(&reissued),
        ["ReleaseInbound", "ArmDeadline"],
        "the original deadline reissues the release"
    );

    for outcome in [
        StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
        StoreOutcome::PendingOrUnknown,
    ] {
        let (mut owner, release, _) = fenced_once();
        let counters = owner.counters;
        let stepped = owner.step_checked(answer(release, outcome), WHOLE);
        assert!(
            matches!(stepped, StepOutcome::Applied { .. }),
            "{outcome:?}: {stepped:?}"
        );
        assert!(taken(&mut owner).is_empty(), "{outcome:?}");
        assert_eq!(owner.counters, counters, "{outcome:?}");
    }
    let (mut owner, release, _) = fenced_once();
    let committed = StoreOutcome::Committed(CommitFacts::InboundReleased {
        exchange: super::release_requested::exchange(1),
    });
    assert_eq!(
        owner.step_checked(answer(release, committed), WHOLE),
        StepOutcome::Fatal(CoreFault::ContradictoryOutcome {
            operation: release.1
        })
    );
}
