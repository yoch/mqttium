//! One plain reproducer per cause of the known disagreements between the
//! P1 registry (`inbound_qos2`) and the owner
//! (`registry_check::gaps::Cause`). Each test steps the real owner from
//! the recovered state with the producer connected, through the inputs the
//! checker found, and states what the owner does where the row selected by
//! the guard point says otherwise. None of them uses the checker's
//! comparison: they hold while the disagreement exists, and the one whose
//! cause is repaired must change with it.

use mqttiumd_core::contract::capacity::Resource;
use mqttiumd_core::contract::step::{CoreFault, StepOutcome};
use mqttiumd_core::owner::RawExchangeState;
use mqttiumd_lab::registry_check::explore::replay;
use mqttiumd_lab::registry_check::shadow::{PRODUCER, pid};
use mqttiumd_lab::registry_check::world::{
    Action, EffectChoice, OutcomeChoice, PROFILES, Stepped, World, kind_name,
};

const S0: usize = 0;
const ONE_EXCHANGE: usize = 1;
const ANSWERED_ON_ACCEPT: usize = 2;

fn publish(raw: u16) -> Action {
    Action::Publish {
        pid: raw,
        big: false,
    }
}

fn result(op: usize, outcome: OutcomeChoice) -> Action {
    Action::Result {
        op,
        effect: EffectChoice::Persist,
        outcome,
    }
}

fn at(profile: usize, trace: &[Action]) -> World {
    replay(PROFILES[profile], trace).expect("every step applied")
}

fn step(world: &mut World, action: Action) -> Stepped {
    world.act(&action).expect("the action applies")
}

fn kinds(stepped: &Stepped) -> Vec<&'static str> {
    stepped
        .effects
        .iter()
        .map(|(_, effect)| kind_name(effect))
        .collect()
}

fn stored(world: &World, raw: u16) -> Option<RawExchangeState> {
    world
        .owner
        .raw_exchange(PRODUCER, pid(raw))
        .map(|raw| raw.state)
}

fn applied(stepped: &Stepped) -> bool {
    matches!(stepped.outcome, StepOutcome::Applied { .. })
}

fn contradiction(stepped: &Stepped) -> bool {
    matches!(
        stepped.outcome,
        StepOutcome::Fatal(CoreFault::ContradictoryOutcome { .. })
    )
}

/// `absent.admission_result.stale` and `admission_pending.release_result.stale`
/// say IGNORE_STALE: a retained ended operation contradicted stops the owner.
#[test]
fn stale_contradiction() {
    // The refused admission of PID 1 is ended and retained; the store
    // then reports it committed.
    let mut world = at(
        S0,
        &[publish(1), result(0, OutcomeChoice::RejectedCapacity)],
    );
    assert_eq!(stored(&world, 1), None);
    assert!(contradiction(&step(
        &mut world,
        result(0, OutcomeChoice::Committed)
    )));
    // The committed release of PID 1, then a new exchange on PID 1; the
    // store then reports the old release fenced.
    let mut world = at(
        S0,
        &[
            publish(1),
            result(0, OutcomeChoice::Committed),
            Action::Pubrel { pid: 1 },
            result(1, OutcomeChoice::Committed),
            publish(1),
        ],
    );
    assert!(matches!(
        stored(&world, 1),
        Some(RawExchangeState::AdmissionPending { .. })
    ));
    assert!(contradiction(&step(
        &mut world,
        result(1, OutcomeChoice::RejectedFenced)
    )));
}

/// `admission_pending.committed.authorize` says TRANSITION with EmitPubrec
/// for any current committed result.
#[test]
fn correlation() {
    // A commit naming the Persist of another operation is absorbed.
    let mut world = at(S0, &[publish(1), publish(2)]);
    let stepped = step(
        &mut world,
        Action::Result {
            op: 0,
            effect: EffectChoice::Foreign,
            outcome: OutcomeChoice::Committed,
        },
    );
    assert!(applied(&stepped) && world.owner.last_step_absorbed());
    assert!(kinds(&stepped).is_empty());
    assert!(matches!(
        stored(&world, 1),
        Some(RawExchangeState::AdmissionPending { .. })
    ));
    // A commit whose facts are not the recipe's stops the owner.
    let mut world = at(S0, &[publish(1)]);
    assert!(contradiction(&step(
        &mut world,
        result(0, OutcomeChoice::CommittedOtherFacts)
    )));
}

/// `admission_pending.committed.authorize` requires EmitPubrec and goes to
/// AwaitPubrel; `.committed.defer` says a full box defers.
#[test]
fn held_answer() {
    let mut world = at(S0, &[publish(1), publish(2)]);
    world.fill(PROFILES[S0].box_slots);
    let stepped = step(&mut world, result(1, OutcomeChoice::Committed));
    assert!(applied(&stepped));
    assert!(kinds(&stepped).is_empty());
    assert_eq!(
        stored(&world, 2),
        Some(RawExchangeState::AnswerHeld {
            resent: false,
            refusal: false
        })
    );
}

/// `await_pubrel.publish.replay` requires EmitPubrec.
#[test]
fn held_resend() {
    let mut world = at(
        S0,
        &[publish(1), publish(2), result(0, OutcomeChoice::Committed)],
    );
    assert_eq!(stored(&world, 1), Some(RawExchangeState::AwaitPubrel));
    let stepped = step(&mut world, publish(1));
    assert!(applied(&stepped));
    assert!(kinds(&stepped).is_empty());
    assert_eq!(
        stored(&world, 1),
        Some(RawExchangeState::AnswerHeld {
            resent: true,
            refusal: false
        })
    );
}

/// `admission_pending.committed.authorize` requires EmitPubrec.
#[test]
fn detached() {
    let mut world = at(S0, &[publish(1), Action::Close]);
    let stepped = step(&mut world, result(0, OutcomeChoice::Committed));
    assert!(applied(&stepped));
    assert!(kinds(&stepped).is_empty());
    assert_eq!(stored(&world, 1), Some(RawExchangeState::AwaitPubrel));
}

/// `absent.publish.admit` says TRANSITION with Persist whenever the box
/// has room; `.defer` says DEFER when it has not.
#[test]
fn admission_limits() {
    // A payload larger than the recovered limit closes the connection.
    let mut world = at(S0, &[]);
    let stepped = step(&mut world, Action::Publish { pid: 1, big: true });
    assert_eq!(kinds(&stepped), ["CloseConnection"]);
    // One exchange per session, the owner admitting it: the next waits.
    let mut world = at(ONE_EXCHANGE, &[publish(1)]);
    let stepped = step(&mut world, publish(2));
    assert!(matches!(
        stepped.outcome,
        StepOutcome::NeedCapacity { need, .. } if need.resource == Resource::ExchangeSlots
    ));
    // One exchange per session, owed by the client: the connection closes,
    // even with a full box.
    let mut world = at(
        ONE_EXCHANGE,
        &[publish(1), result(0, OutcomeChoice::Committed)],
    );
    world.fill(PROFILES[ONE_EXCHANGE].box_slots - 1);
    let stepped = step(&mut world, publish(2));
    assert!(applied(&stepped));
    assert_eq!(kinds(&stepped), ["CloseConnection"]);
}

/// `admission_pending.rejected.refuse` says TRANSITION when the box holds
/// the refusal.
#[test]
fn bystander_room() {
    // PID 2's PUBREC waits behind PID 1; PID 1's refusal releases it.
    let trace = [publish(1), publish(2), result(1, OutcomeChoice::Committed)];
    let mut world = at(S0, &trace);
    world.fill(PROFILES[S0].box_slots - 1);
    let stepped = step(&mut world, result(0, OutcomeChoice::RejectedCapacity));
    assert!(matches!(
        stepped.outcome,
        StepOutcome::NeedCapacity { need, .. } if need.resource == Resource::EffectSlots
    ));
    let mut world = at(S0, &trace);
    world.fill(PROFILES[S0].box_slots - 2);
    let stepped = step(&mut world, result(0, OutcomeChoice::RejectedCapacity));
    assert_eq!(kinds(&stepped), ["EmitPubrecRefusal", "EmitPubrec"]);
}

/// `release_pending.rejected.prepare_again` requires ArmDeadline at a
/// fenced refusal of the release the slot holds; `.committed.complete`
/// requires EmitPubcomp at its commit.
#[test]
fn kept_fenced_release() {
    let trace = [
        publish(1),
        result(0, OutcomeChoice::Committed),
        Action::Pubrel { pid: 1 },
        result(1, OutcomeChoice::RejectedFenced),
    ];
    let mut world = at(S0, &trace);
    assert!(matches!(
        stored(&world, 1),
        Some(RawExchangeState::ReleasePending { .. })
    ));
    let stepped = step(&mut world, result(1, OutcomeChoice::RejectedFenced));
    assert!(applied(&stepped) && world.owner.last_step_absorbed());
    assert!(kinds(&stepped).is_empty());
    let mut world = at(S0, &trace);
    assert!(contradiction(&step(
        &mut world,
        result(1, OutcomeChoice::Committed)
    )));
}

/// `admission_pending.unknown.keep` says TRANSITION, whatever the box holds.
#[test]
fn unknown_arms_deadline() {
    let mut world = at(ANSWERED_ON_ACCEPT, &[publish(1)]);
    world.fill(PROFILES[ANSWERED_ON_ACCEPT].box_slots);
    let stepped = step(&mut world, result(0, OutcomeChoice::Unknown));
    assert!(matches!(
        stepped.outcome,
        StepOutcome::NeedCapacity { need, .. } if need.resource == Resource::EffectSlots
    ));
    let mut world = at(ANSWERED_ON_ACCEPT, &[publish(1)]);
    let stepped = step(&mut world, result(0, OutcomeChoice::Unknown));
    assert_eq!(kinds(&stepped), ["ArmDeadline"]);
}
