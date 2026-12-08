//! Owner behaviour at three points of the transition contract (record 0074,
//! as amended) where one guard point of a row held two owner behaviours: a
//! PUBLISH whose identifier is that of a pending SUBSCRIBE, a fenced refusal
//! repeated before the reissue of its release, and an answer held for the
//! reception order of its connection (record 0050). Fixtures from
//! `release_requested.rs` and `release_wake.rs`.

use super::release_requested::{
    CONN, WHOLE, applied, kinds, phase, publish, pubrel, resumed_with, squeeze, taken,
};
use super::release_wake::{admit, subscribe};
use super::*;
use alloc::vec::Vec;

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


/// The places of the box that receipt maintenance keeps in `owner`.
fn kept(owner: &Owner) -> usize {
    if owner.receipts.enabled { 2 } else { 0 }
}

/// While SUBSCRIBE(40) waits for its result, a PUBLISH(40) whose close
/// finds no usable place of the box (all are held but those receipt
/// maintenance keeps) is handed back intact: nothing is drawn, emitted or
/// changed. With one usable place returned, its retry closes the
/// connection, with exactly one close and nothing else.
#[test]
fn a_collision_without_room_for_its_close_is_handed_back_and_closes_once_on_retry() {
    let mut owner = subscribed();
    let kept = kept(&owner);
    let key = squeeze(&mut owner, kept);
    let counters = owner.counters;
    let queued = owner.outbox().len();
    let outcome = owner.step_checked(publish(40, 2), WHOLE);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("no place for the close: {outcome:?}");
    };
    assert_eq!(input, publish(40, 2), "handed back intact");
    assert_eq!(need.resource, Resource::EffectSlots);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(owner.outbox().len(), queued, "nothing emitted");
    assert_eq!(phase(&owner, 40), None, "no exchange");
    assert!(owner.outbox.release(key).is_ok());

    let key = squeeze(&mut owner, kept + 1);
    let outcome = owner.step_checked(publish(40, 2), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "one usable place: the retry closes: {outcome:?}"
    );
    assert!(owner.outbox.release(key).is_ok());
    assert_eq!(kinds(&taken(&mut owner)), ["CloseConnection"], "one close");
    assert_eq!(phase(&owner, 40), None, "no exchange");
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


/// In this owner receipts are collected, outside the profile S0. A late
/// RetiredOutcomeUnavailable for a release that retains its fenced refusal
/// is absorbed like a repeated refusal: nothing emitted or drawn, and the
/// original deadline still reissues the release. The registry's row for a
/// retired outcome at ReleasePending (`.retired.unreachable`) states this
/// point as unreachable under S0 only.
#[test]
fn a_retired_answer_to_a_release_that_retains_its_fenced_refusal_is_absorbed() {
    let (mut owner, release, deadline) = fenced_once();
    assert!(owner.receipts.enabled, "receipts are collected");
    let counters = owner.counters;
    let outcome = owner.step_checked(
        answer(release, StoreOutcome::RetiredOutcomeUnavailable),
        WHOLE,
    );
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "absorbed: {outcome:?}"
    );
    assert!(taken(&mut owner).is_empty(), "nothing emitted");
    assert_eq!(owner.counters, counters, "no second deadline drawn");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
    let reissued = applied(
        &mut owner,
        Input::Deadline {
            token: deadline,
            now: crate::contract::ids::LogicalTime::new(10_000),
        },
    );
    assert_eq!(kinds(&reissued), ["ReleaseInbound", "ArmDeadline"]);
}

// An answer held for the reception order of its connection is not emitted
// by the step that holds it; one emitted by a step may be another
// exchange's.

/// The packet identifiers of the PUBREC frames among `effects`, in order.
fn pubrecs(effects: &[(EffectId, Effect)]) -> Vec<u16> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitFrame {
                frame: OutboundFrame::Pubrec { packet_id, .. },
                ..
            } => Some(packet_id.get()),
            _ => None,
        })
        .collect()
}

/// Identifier 1 awaits its PUBREL; when `earlier`, the publication of
/// identifier 20 was received before on the connection and its admission
/// is pending. The owner and that admission's effects.
fn awaiting(earlier: bool) -> (Owner, Vec<(EffectId, Effect)>) {
    let mut owner = resumed_with(64, 1);
    let pending = if earlier {
        applied(&mut owner, publish(20, 1))
    } else {
        Vec::new()
    };
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AwaitPubrel));
    (owner, pending)
}

/// A PUBLISH repeating an exchange at AwaitPubrel, an earlier publication
/// of the connection unanswered: its PUBREC is held for reception order,
/// with ample room and with the box full alike; nothing is emitted. The
/// commit of the earlier publication then emits its own PUBREC and, beside
/// it, the held one. With nothing unanswered before it, the repeat emits
/// its PUBREC, and is handed back when the box is short.
#[test]
fn a_repeated_pubrec_behind_an_unanswered_publication_is_held_not_emitted() {
    for full in [false, true] {
        let (mut owner, pending) = awaiting(true);
        let key = full.then(|| squeeze(&mut owner, 0));
        let outcome = owner.step_checked(publish(1, 2), WHOLE);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{full}: held, not deferred: {outcome:?}"
        );
        assert!(taken(&mut owner).is_empty(), "{full}: no PUBREC emitted");
        assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld), "{full}");
        if let Some(key) = key {
            assert!(owner.outbox.release(key).is_ok());
        }
        let committed = admit(&mut owner, &pending, 20);
        assert_eq!(pubrecs(&committed), [20, 1], "{full}: it leaves later");
        assert_eq!(phase(&owner, 1), Some(ExchangePhase::AwaitPubrel));
    }

    let (mut owner, _) = awaiting(false);
    assert_eq!(pubrecs(&applied(&mut owner, publish(1, 2))), [1]);
    let (mut owner, _) = awaiting(false);
    let key = squeeze(&mut owner, 0);
    let outcome = owner.step_checked(publish(1, 2), WHOLE);
    let StepOutcome::NeedCapacity { input, .. } = outcome else {
        panic!("short of room: {outcome:?}");
    };
    assert_eq!(input, publish(1, 2));
    assert!(owner.outbox.release(key).is_ok());
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AwaitPubrel));
}

/// Four publications on the connection: Y (20) pending, C (21) and D (22)
/// committed behind it with their PUBRECs held, E (23) last and pending.
/// Y's commit answers Y and releases C's PUBREC: D's is eligible and still
/// held. When `released` is false, C and D are left pending instead and
/// no answer is held.
fn held_behind(released: bool) -> Owner {
    let mut owner = resumed_with(64, 0);
    let y = applied(&mut owner, publish(20, 1));
    let c = applied(&mut owner, publish(21, 2));
    let d = applied(&mut owner, publish(22, 3));
    applied(&mut owner, publish(23, 4));
    if released {
        assert!(admit(&mut owner, &c, 21).is_empty(), "C's PUBREC waits");
        assert!(admit(&mut owner, &d, 22).is_empty(), "D's PUBREC waits");
        assert_eq!(pubrecs(&admit(&mut owner, &y, 20)), [20, 21]);
        assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    }
    assert_eq!(phase(&owner, 23), Some(ExchangePhase::AdmissionPending));
    owner
}

/// The repeat of E, an admission still pending, on its own connection: it
/// emits nothing of its own exchange, but releases D's now eligible PUBREC
/// beside it. With the box temporarily too full for that PUBREC, the
/// repeat is handed back intact and D's answer stays held. With no answer
/// to release, the repeat is absorbed even with the box full.
#[test]
fn a_repeat_of_a_pending_admission_releases_another_exchanges_held_answer() {
    let mut owner = held_behind(true);
    let emitted = applied(&mut owner, publish(23, 5));
    assert_eq!(pubrecs(&emitted), [22], "D's PUBREC, not E's");
    assert_eq!(kinds(&emitted), ["PUBREC"]);
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(phase(&owner, 23), Some(ExchangePhase::AdmissionPending));

    let mut owner = held_behind(true);
    let key = squeeze(&mut owner, 2);
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(23, 5), WHOLE);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("short of room for D's PUBREC: {outcome:?}");
    };
    assert_eq!(input, publish(23, 5), "handed back intact");
    assert_eq!(need.resource, Resource::EffectSlots);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    assert_eq!(phase(&owner, 23), Some(ExchangePhase::AdmissionPending));
    assert!(owner.outbox.release(key).is_ok());
    assert_eq!(pubrecs(&applied(&mut owner, publish(23, 5))), [22]);

    let mut owner = held_behind(false);
    let key = squeeze(&mut owner, 0);
    let outcome = owner.step_checked(publish(23, 5), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "nothing to release: {outcome:?}"
    );
    assert!(taken(&mut owner).is_empty());
    assert!(owner.outbox.release(key).is_ok());
}

/// Identifier 1 awaits its PUBREL. On the connection Y (20) is pending,
/// C (21) and H (22) are committed behind it with their PUBRECs held, and
/// a repeat of 1 has its PUBREC held behind H. Y's commit answers Y and
/// releases C's PUBREC: H's is eligible and still held, and 1's behind it.
fn repeat_held_behind_an_eligible_answer() -> Owner {
    let mut owner = resumed_with(64, 1);
    let y = applied(&mut owner, publish(20, 1));
    let c = applied(&mut owner, publish(21, 2));
    let h = applied(&mut owner, publish(22, 3));
    assert!(admit(&mut owner, &c, 21).is_empty(), "C's PUBREC waits");
    assert!(admit(&mut owner, &h, 22).is_empty(), "H's PUBREC waits");
    assert!(
        applied(&mut owner, publish(1, 4)).is_empty(),
        "the repeated PUBREC waits"
    );
    assert_eq!(pubrecs(&admit(&mut owner, &y, 20)), [20, 21]);
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    owner
}

/// A second repeat of the exchange whose repeated PUBREC is held: its own
/// PUBREC stays held, but its step releases H's eligible one. With the box
/// temporarily too full for that PUBREC, the repeat is handed back intact,
/// nothing changes, and the exchange still awaits its PUBREL. Once room
/// returns, the repeat emits H's PUBREC, not its own, which stays held.
#[test]
fn a_second_held_repeat_without_room_for_another_exchanges_answer_is_handed_back() {
    let mut owner = repeat_held_behind_an_eligible_answer();
    let session = super::release_requested::SESSION;
    let identifier = super::release_requested::id(1);
    let kept = kept(&owner);
    let key = squeeze(&mut owner, kept);
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(1, 5), WHOLE);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("short of room for H's PUBREC: {outcome:?}");
    };
    assert_eq!(input, publish(1, 5), "handed back intact");
    assert_eq!(need.resource, Resource::EffectSlots);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    assert!(
        owner.awaits_release(session, identifier),
        "the client may still send PUBREL"
    );
    assert!(owner.outbox.release(key).is_ok());

    let emitted = applied(&mut owner, publish(1, 5));
    assert_eq!(pubrecs(&emitted), [22], "H's PUBREC, not the repeat's");
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(
        phase(&owner, 1),
        Some(ExchangePhase::AnswerHeld),
        "the repeat's PUBREC stays held"
    );
    assert!(owner.awaits_release(session, identifier));
}
