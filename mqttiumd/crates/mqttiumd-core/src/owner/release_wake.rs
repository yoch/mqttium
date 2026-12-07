//! The requested release (record 0074) at its edges: a box of the smallest
//! size receipts allow, the shared continuation that serves every requested
//! release and every fenced retry, the capacity that selects submission, and
//! late results judged against the terminal history the owner retains.
//! Fixtures from `release_requested.rs`.

use super::release_requested::{
    WHOLE, applied, commit, kinds, phase, publish, pubrel, resumed_with,
};
use super::*;
use alloc::vec::Vec;

/// Commits the admission among `effects`, the `Persist` of `raw`'s
/// PUBLISH, with the facts its recipe names.
fn admit(owner: &mut Owner, effects: &[(EffectId, Effect)], raw: u16) -> Vec<(EffectId, Effect)> {
    let (effect, operation, facts) = admission(effects, raw);
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        },
    )
}

/// The admission among `effects` for `raw`: its effect, its operation and
/// the facts of its commit.
fn admission(effects: &[(EffectId, Effect)], raw: u16) -> (EffectId, OperationId, CommitFacts) {
    effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::AdmitPublication(admit) if admit.source.packet_id.get() == raw => Some((
                    *effect,
                    admit.operation,
                    CommitFacts::PublicationAdmitted {
                        publication: admit.publication,
                        exchange: admit.source.exchange,
                    },
                )),
                _ => None,
            },
            _ => None,
        })
        .expect("the admission's Persist")
}

/// The continuation a wake asks for: `MaintainReceipts` draws it.
fn asked_wake(owner: &mut Owner) -> ContinuationId {
    applied(owner, Input::MaintainReceipts)
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake")
}

fn step_wake(continuation: ContinuationId) -> Input {
    Input::Continue {
        continuation,
        budget: WorkUnits::new(64),
    }
}

/// The packet identifiers of the releases among `effects`, in order.
fn releases(effects: &[(EffectId, Effect)]) -> Vec<u16> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) => Some(release.packet_id.get()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The smallest box receipts allow has four places: a release, its
/// deadline and the two receipt maintenance keeps. A PUBREL that serves a
/// held repeated PUBREC while another held answer becomes eligible must not
/// plan that answer beside its release: the plan would need five places,
/// which the box never has, and the release would wait for ever, even with
/// the box empty. Frame reports are withheld: no write receipt releases
/// the answer. The release is submitted once, and the answers follow in
/// order.
#[test]
fn a_four_slot_box_submits_the_release_of_a_held_repeat_and_the_answers_follow() {
    let mut owner = resumed_with(4, 1);
    // Y and C are new publications, A (1) is recovered awaiting PUBREL and
    // received again behind them, B comes last.
    let y = applied(&mut owner, publish(20, 1));
    assert_eq!(kinds(&y), ["Persist", "ArmDeadline"]);
    let c = applied(&mut owner, publish(21, 2));
    assert!(applied(&mut owner, publish(1, 3)).is_empty(), "A's PUBREC waits");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    let b = applied(&mut owner, publish(22, 4));
    assert!(admit(&mut owner, &c, 21).is_empty(), "C's PUBREC waits for Y");
    assert!(admit(&mut owner, &b, 22).is_empty(), "B's PUBREC waits");
    // Y's commit answers Y and releases C's PUBREC; A's repeated PUBREC is
    // now eligible but still held, B's waits behind it.
    assert_eq!(kinds(&admit(&mut owner, &y, 20)), ["PUBREC", "PUBREC"]);
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    // A's PUBREL: its release fits the box only without B's answer.
    let mut submitted = applied(&mut owner, pubrel(1, 5));
    if submitted.is_empty() {
        // Recorded: a wake must submit it once the box is empty.
        assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleaseRequested));
        assert_eq!(owner.outbox().len(), 0, "the box is empty");
        let continuation = asked_wake(&mut owner);
        let outcome = owner.step_checked(step_wake(continuation), WHOLE);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "an empty box of four places refuses the wake: {outcome:?}"
        );
        submitted = super::release_requested::taken(&mut owner);
    }
    assert_eq!(releases(&submitted), [1], "exactly one release");
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    // The commit answers A, then releases B's PUBREC.
    let answered = commit(&mut owner, &submitted, 1);
    assert_eq!(kinds(&answered), ["PUBCOMP", "PUBREC"]);
    assert_eq!(phase(&owner, 1), None);
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(owner.releases_requested(), 0);
}
