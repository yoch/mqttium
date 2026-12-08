//! Guards of the transition contract (record 0074, as amended) that hold
//! across the states of an inbound exchange: the guard every PUBLISH meets
//! before its slot is examined, and the late results judged first by the
//! effect they answer, then by the terminal history the owner retains.
//! Fixtures from `release_requested.rs` and `release_wake.rs`.

use super::release_requested::{
    WHOLE, applied, kinds, phase, publish, pubrel, resumed_with, taken,
};
use super::release_wake::{Admission, admission, admit, late, subscribe};
use super::*;
use alloc::vec::Vec;

/// The guard every PUBLISH meets first: while an unrelated SUBSCRIBE waits
/// for its result, a PUBLISH of an identifier in any state of its exchange
/// (none, admission pending, PUBREL awaited, release requested, release
/// pending) is handed back intact before its slot is examined and waits for
/// that result; nothing is drawn or emitted and every exchange is kept. The
/// repeat of an admission still pending, on the same connection, is among
/// them. With nothing pending that repeat is absorbed, as the row
/// `inbound_qos2.admission_pending.publish.repeat_on_live_connection` says.
#[test]
fn a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed() {
    use ExchangePhase::{AdmissionPending, AwaitPubrel, ReleasePending, ReleaseRequested};
    // Identifiers 1 to 4 await their PUBREL.
    let mut owner = resumed_with(64, 4);
    let admitted = applied(&mut owner, publish(20, 1));
    assert!(kinds(&admitted).contains(&"Persist"), "{admitted:?}");
    assert_eq!(
        kinds(&applied(&mut owner, pubrel(2, 2))),
        ["ReleaseInbound", "ArmDeadline"]
    );
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(3, 3)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let states = [
        (30, None),
        (20, Some(AdmissionPending)),
        (1, Some(AwaitPubrel)),
        (3, Some(ReleaseRequested)),
        (2, Some(ReleasePending)),
    ];
    for (raw, at) in states {
        assert_eq!(phase(&owner, raw), at, "{raw}");
    }
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(super::release_requested::CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    let subscribed = applied(&mut owner, subscribe(40, 4));
    assert!(kinds(&subscribed).contains(&"Persist"), "{subscribed:?}");
    for (order, (raw, at)) in (5..).zip(states) {
        let counters = owner.counters;
        let outcome = owner.step_checked(publish(raw, order), WHOLE);
        let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
            panic!("{at:?}: {outcome:?}");
        };
        assert_eq!(input, publish(raw, order), "{at:?}: handed back intact");
        assert_eq!(need.resource, Resource::ResultSlots, "{at:?}");
        assert_eq!(need.wake, WakeCondition::ResultDelivered, "{at:?}");
        assert_eq!(owner.counters, counters, "{at:?}: nothing drawn");
        assert_eq!(owner.outbox().len(), 0, "{at:?}: nothing emitted");
        for (raw, at) in states {
            assert_eq!(phase(&owner, raw), at, "{raw}: kept");
        }
    }

    let mut owner = resumed_with(64, 0);
    applied(&mut owner, publish(20, 1));
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(20, 2), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "absorbed: {outcome:?}"
    );
    assert!(taken(&mut owner).is_empty(), "no command, no answer");
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 20), Some(AdmissionPending));
}

// Late results meet the effect they answer first: one that answers no
// effect the owner retains for the operation it names is absorbed, whatever
// it reports. Then the terminal history: one that answers a retained effect
// and contradicts what the owner retains of its operation is a fault,
// whatever its identity. Both at ReleaseRequested and in its neighbouring
// states AwaitPubrel and ReleasePending.

const FOLLOWING: [ExchangePhase; 3] = [
    ExchangePhase::AwaitPubrel,
    ExchangePhase::ReleaseRequested,
    ExchangePhase::ReleasePending,
];

fn contradiction(operation: OperationId) -> StepOutcome {
    StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation })
}

fn refused() -> StoreOutcome {
    StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::PayloadBytes))
}

/// `late`'s outcome, absorbed: applied, nothing emitted, the exchange of
/// identifier 5 still at `at`.
fn absorbed(owner: &mut Owner, outcome: &StepOutcome, at: ExchangePhase) {
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{at:?}: absorbed: {outcome:?}"
    );
    assert!(taken(owner).is_empty(), "{at:?}: nothing emitted");
    assert_eq!(phase(owner, 5), Some(at));
}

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

/// Delivers the deadline armed among `effects` `times` times, each answered
/// by no result: the resolutions it emitted, in order, and the effects of
/// the last one.
fn resolve(owner: &mut Owner, effects: &[(EffectId, Effect)], times: u64) -> Vec<EffectId> {
    let mut token = armed(effects);
    let mut resolutions = Vec::new();
    for rank in 1..=times {
        let effects = applied(
            owner,
            Input::Deadline {
                token,
                now: crate::contract::ids::LogicalTime::new(rank * 10_000),
            },
        );
        resolutions.push(
            effects
                .iter()
                .find_map(|(effect, taken)| {
                    matches!(taken, Effect::ResolveAndFence { .. }).then_some(*effect)
                })
                .expect("a resolution"),
        );
        token = armed(&effects);
    }
    resolutions
}

/// Brings the exchange of identifier 5, awaiting its PUBREL, to `at`: its
/// PUBREL recorded short of room (ReleaseRequested), or its release
/// submitted (ReleasePending). What the PUBREL emitted.
fn bring(owner: &mut Owner, order: u64, at: ExchangePhase) -> Vec<(EffectId, Effect)> {
    let effects = match at {
        ExchangePhase::AwaitPubrel => Vec::new(),
        ExchangePhase::ReleaseRequested => {
            owner.set_reply_room(ReplyRoom { free: 0 });
            let effects = applied(owner, pubrel(5, order));
            owner.set_reply_room(ReplyRoom::UNBOUNDED);
            effects
        }
        ExchangePhase::ReleasePending => applied(owner, pubrel(5, order)),
        other => panic!("{other:?}"),
    };
    assert_eq!(phase(owner, 5), Some(at));
    effects
}

/// The release of identifier 5 among `effects`: its effect, its operation
/// and the facts of its commit.
fn release(effects: &[(EffectId, Effect)]) -> Admission {
    effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) if release.packet_id.get() == 5 => Some((
                    *effect,
                    release.operation,
                    CommitFacts::InboundReleased {
                        exchange: release.exchange,
                    },
                )),
                _ => None,
            },
            _ => None,
        })
        .expect("the release's Persist")
}

/// The admission of identifier 5, resolved five times before its commit,
/// then brought to `at`: two recent resolutions are retained and the
/// landmarks of ranks 1, 2 and 4, so the third is no longer retained. The
/// admission and its five resolutions.
fn resolved_five_times(at: ExchangePhase) -> (Owner, Admission, Vec<EffectId>) {
    let mut owner = resumed_with(64, 0);
    let effects = applied(&mut owner, publish(5, 1));
    let admitted = admission(&effects, 5);
    let resolutions = resolve(&mut owner, &effects, 5);
    assert_eq!(kinds(&admit(&mut owner, &effects, 5)), ["PUBREC"]);
    bring(&mut owner, 2, at);
    (owner, admitted, resolutions)
}

/// Finding (a): a late refusal names the admission of the exchange, known
/// committed, and answers its third resolution, which the owner no longer
/// retains: it is absorbed, at ReleaseRequested and in its neighbouring
/// states. The same refusal on the Persist of the admission, or on a
/// resolution still retained, contradicts the history and is a fault.
#[test]
fn a_late_refusal_of_the_admission_on_a_resolution_no_longer_retained_is_absorbed() {
    for at in FOLLOWING {
        let (mut owner, admitted, resolutions) = resolved_five_times(at);
        let evicted = (resolutions[2], admitted.1, admitted.2);
        let outcome = late(&mut owner, &evicted, refused());
        absorbed(&mut owner, &outcome, at);
        for retained in [admitted.0, resolutions[0], resolutions[4]] {
            let (mut owner, admitted, _) = resolved_five_times(at);
            let answer = (retained, admitted.1, admitted.2);
            assert_eq!(
                late(&mut owner, &answer, refused()),
                contradiction(admitted.1),
                "{at:?}: {retained:?}"
            );
        }
    }
}

/// The identifier 5 released once: its release committed and its PUBCOMP
/// sent, the exchange ended while the owner retains the history of the
/// release. The identifier is then reused, its second admission committed
/// and the exchange brought to `at`. The first release, the effect of its
/// PUBCOMP, and what bringing the second exchange to `at` emitted.
fn released_then_reused(
    at: ExchangePhase,
) -> (Owner, Admission, EffectId, Vec<(EffectId, Effect)>) {
    let mut owner = resumed_with(64, 0);
    let effects = applied(&mut owner, publish(5, 1));
    assert_eq!(kinds(&admit(&mut owner, &effects, 5)), ["PUBREC"]);
    let first = release(&applied(&mut owner, pubrel(5, 2)));
    let done = applied(
        &mut owner,
        Input::StoreResult {
            effect: first.0,
            operation: first.1,
            reply: StoreReply::Outcome(StoreOutcome::Committed(first.2)),
        },
    );
    assert_eq!(kinds(&done), ["PUBCOMP"]);
    assert_eq!(phase(&owner, 5), None, "the first exchange ended");
    let effects = applied(&mut owner, publish(5, 3));
    assert_eq!(kinds(&admit(&mut owner, &effects, 5)), ["PUBREC"]);
    let brought = bring(&mut owner, 4, at);
    (owner, first, done[0].0, brought)
}

/// Finding (b): the release of the first exchange of a reused identifier
/// committed, and the owner retains its history. A late refusal of that
/// release on its own effect contradicts the history and is a fault, stale
/// as its identity is, at ReleaseRequested and in its neighbouring states.
/// A repeated commit with the same facts is absorbed, and so is a refusal
/// that answers no effect of the release (here, the effect of its PUBCOMP).
#[test]
fn a_late_refusal_of_a_committed_release_still_retained_is_a_fault() {
    for at in FOLLOWING {
        let (mut owner, first, _, _) = released_then_reused(at);
        assert_eq!(
            late(&mut owner, &first, refused()),
            contradiction(first.1),
            "{at:?}"
        );

        let (mut owner, first, pubcomp, _) = released_then_reused(at);
        let outcome = late(&mut owner, &first, StoreOutcome::Committed(first.2));
        absorbed(&mut owner, &outcome, at);
        let unanswered = (pubcomp, first.1, first.2);
        let outcome = late(&mut owner, &unanswered, refused());
        absorbed(&mut owner, &outcome, at);
    }
}

/// The release a ReleasePending exchange waits for, resolved five times:
/// an answer to its third resolution, which the owner no longer retains, is
/// absorbed even when it reports the commit; a commit on its Persist whose
/// facts differ from those its recipe names is a fault; a commit with its
/// own facts completes the exchange.
#[test]
fn the_release_waited_for_is_judged_by_the_effect_it_answers_then_by_its_facts() {
    let at = ExchangePhase::ReleasePending;
    let fresh = || {
        let (mut owner, _, _, brought) = released_then_reused(at);
        let pending = release(&brought);
        let resolutions = resolve(&mut owner, &brought, 5);
        (owner, pending, resolutions)
    };
    let (mut owner, pending, resolutions) = fresh();
    let evicted = (resolutions[2], pending.1, pending.2);
    let outcome = late(&mut owner, &evicted, StoreOutcome::Committed(pending.2));
    absorbed(&mut owner, &outcome, at);

    let (mut owner, pending, _) = fresh();
    let CommitFacts::InboundReleased { exchange } = pending.2 else {
        panic!("a release")
    };
    let other = CommitFacts::InboundReleased {
        exchange: ExchangeId {
            session: exchange.session,
            generation: ExchangeGeneration::new(999),
        },
    };
    assert_eq!(
        late(&mut owner, &pending, StoreOutcome::Committed(other)),
        contradiction(pending.1)
    );

    let (mut owner, pending, resolutions) = fresh();
    let answer = (resolutions[4], pending.1, pending.2);
    let outcome = late(&mut owner, &answer, StoreOutcome::Committed(pending.2));
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    assert_eq!(kinds(&taken(&mut owner)), ["PUBCOMP"]);
    assert_eq!(phase(&owner, 5), None);
}
