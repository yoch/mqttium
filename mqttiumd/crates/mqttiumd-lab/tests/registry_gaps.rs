//! One plain reproducer per cause of the disagreements the checker found
//! between the P1 registry (`inbound_qos2`) and the owner
//! (`registry_check::gaps::Cause`), each now a positive test of the
//! amended row (record 0078). Each test steps the real owner from the
//! recovered state with the producer connected, through the inputs the
//! checker found, states what the owner does, and checks that the row the
//! registry selects at that guard point says so.

use mqttiumd_core::contract::capacity::Resource;
use mqttiumd_core::contract::step::{CoreFault, StepOutcome};
use mqttiumd_core::owner::RawExchangeState;
use mqttiumd_lab::registry_check::check::{Class, derive};
use mqttiumd_lab::registry_check::explore::replay;
use mqttiumd_lab::registry_check::registry::Rule;
use mqttiumd_lab::registry_check::shadow::{PRODUCER, pid};
use mqttiumd_lab::registry_check::world::{
    Action, EffectChoice, OutcomeChoice, PROFILES, Stepped, World, kind_name,
};
use mqttiumd_lab::registry_check::{MACHINE, load};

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

fn short_of(stepped: &Stepped, resource: Resource) -> bool {
    matches!(
        stepped.outcome,
        StepOutcome::NeedCapacity { need, .. } if need.resource == resource
    )
}

/// The row the registry selects for `probe` on `world` as it stands, its
/// box as it is.
fn row(world: &World, probe: Action) -> Rule {
    let registry = load(
        &std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts/v1"),
        MACHINE,
    )
    .expect("the registry loads");
    let free = world.owner.outbox().free_slots();
    let derived = derive(&registry, world, &probe, free).expect("an event of the machine");
    let Class::Modelled(state) = derived.class else {
        panic!("the exchange is in a state the catalogue does not name")
    };
    let index = registry
        .select(state, derived.event, &derived.point)
        .expect("one row");
    registry.rules[index].clone()
}

/// The row selected for `probe`, checked to be `id` with `disposition`.
fn expect_row(world: &World, probe: Action, id: &str, disposition: &str) {
    let rule = row(world, probe);
    assert_eq!(rule.id, format!("inbound_qos2.{id}"));
    assert_eq!(rule.disposition, disposition, "{id}");
}

/// A retained ended operation contradicted stops the owner, whatever the
/// slot of its identifier holds now (`.contradiction` at Absent and at
/// AdmissionPending).
#[test]
fn stale_contradiction() {
    // The refused admission of PID 1 is ended and retained; the store
    // then reports it committed.
    let mut world = at(
        S0,
        &[publish(1), result(0, OutcomeChoice::RejectedCapacity)],
    );
    assert_eq!(stored(&world, 1), None);
    let probe = result(0, OutcomeChoice::Committed);
    expect_row(
        &world,
        probe,
        "absent.admission_result.contradiction",
        "FAULT",
    );
    assert!(contradiction(&step(&mut world, probe)));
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
    let probe = result(1, OutcomeChoice::RejectedFenced);
    expect_row(
        &world,
        probe,
        "admission_pending.release_result.contradiction",
        "FAULT",
    );
    assert!(contradiction(&step(&mut world, probe)));
}

/// A result naming an effect the operation never answered is absorbed
/// (`.unanswered`); a commit whose facts are not the recipe's stops the
/// owner (`.contradiction`).
#[test]
fn correlation() {
    let mut world = at(S0, &[publish(1), publish(2)]);
    let probe = Action::Result {
        op: 0,
        effect: EffectChoice::Foreign,
        outcome: OutcomeChoice::Committed,
    };
    expect_row(
        &world,
        probe,
        "admission_pending.admission_result.unanswered",
        "IGNORE_STALE",
    );
    let stepped = step(&mut world, probe);
    assert!(applied(&stepped) && world.owner.last_step_absorbed());
    assert!(kinds(&stepped).is_empty());
    assert!(matches!(
        stored(&world, 1),
        Some(RawExchangeState::AdmissionPending { .. })
    ));
    let mut world = at(S0, &[publish(1)]);
    let probe = result(0, OutcomeChoice::CommittedOtherFacts);
    expect_row(
        &world,
        probe,
        "admission_pending.admission_result.contradiction",
        "FAULT",
    );
    assert!(contradiction(&step(&mut world, probe)));
}

/// The PUBREC of a commit behind an earlier unanswered PUBLISH is held,
/// with nothing emitted and no box slot needed (`.committed.hold`).
#[test]
fn held_answer() {
    let mut world = at(S0, &[publish(1), publish(2)]);
    world.fill(PROFILES[S0].box_slots);
    let probe = result(1, OutcomeChoice::Committed);
    expect_row(
        &world,
        probe,
        "admission_pending.committed.hold",
        "TRANSITION",
    );
    let stepped = step(&mut world, probe);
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

/// The PUBREC sent again behind an earlier unanswered PUBLISH is held
/// likewise (`.await_pubrel.publish.replay_held`, to AnswerHeldResent).
#[test]
fn held_resend() {
    let mut world = at(
        S0,
        &[publish(1), publish(2), result(0, OutcomeChoice::Committed)],
    );
    assert_eq!(stored(&world, 1), Some(RawExchangeState::AwaitPubrel));
    world.fill(PROFILES[S0].box_slots);
    let probe = publish(1);
    expect_row(
        &world,
        probe,
        "await_pubrel.publish.replay_held",
        "TRANSITION",
    );
    let stepped = step(&mut world, probe);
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

/// With no current connection a commit is reconciled and nothing is
/// emitted, even with a full box (`.committed.detached`).
#[test]
fn detached() {
    let mut world = at(S0, &[publish(1), Action::Close]);
    world.fill(PROFILES[S0].box_slots);
    let probe = result(0, OutcomeChoice::Committed);
    expect_row(
        &world,
        probe,
        "admission_pending.committed.detached",
        "TRANSITION",
    );
    let stepped = step(&mut world, probe);
    assert!(applied(&stepped));
    assert!(kinds(&stepped).is_empty());
    assert_eq!(stored(&world, 1), Some(RawExchangeState::AwaitPubrel));
}

/// A permanent limit closes the connection; a temporary one hands the
/// PUBLISH back whatever the room of the box (`.absent.publish.limit_*`).
#[test]
fn admission_limits() {
    // A payload larger than the recovered limit closes the connection.
    let mut world = at(S0, &[]);
    let probe = Action::Publish { pid: 1, big: true };
    expect_row(&world, probe, "absent.publish.limit_close", "CLOSE");
    let stepped = step(&mut world, probe);
    assert_eq!(kinds(&stepped), ["CloseConnection"]);
    // One exchange per session, the owner admitting it: the next waits.
    let mut world = at(ONE_EXCHANGE, &[publish(1)]);
    let probe = publish(2);
    expect_row(&world, probe, "absent.publish.limit_defer", "DEFER");
    let stepped = step(&mut world, probe);
    assert!(short_of(&stepped, Resource::ExchangeSlots));
    // One exchange per session, owed by the client: the connection closes
    // with the last place of the box, and waits for one when there is none.
    let trace = [publish(1), result(0, OutcomeChoice::Committed)];
    let mut world = at(ONE_EXCHANGE, &trace);
    world.fill(PROFILES[ONE_EXCHANGE].box_slots - 1);
    expect_row(&world, publish(2), "absent.publish.limit_close", "CLOSE");
    let stepped = step(&mut world, publish(2));
    assert!(applied(&stepped));
    assert_eq!(kinds(&stepped), ["CloseConnection"]);
    let mut world = at(ONE_EXCHANGE, &trace);
    world.fill(PROFILES[ONE_EXCHANGE].box_slots);
    expect_row(
        &world,
        publish(2),
        "absent.publish.limit_close_defer",
        "DEFER",
    );
    let stepped = step(&mut world, publish(2));
    assert!(short_of(&stepped, Resource::EffectSlots));
}

/// The step also releases the held answer of another exchange, which
/// needs one more box slot (`effect_capacity`, record 0050).
#[test]
fn bystander_room() {
    // PID 2's PUBREC waits behind PID 1; PID 1's refusal releases it.
    let trace = [publish(1), publish(2), result(1, OutcomeChoice::Committed)];
    let probe = result(0, OutcomeChoice::RejectedCapacity);
    let mut world = at(S0, &trace);
    world.fill(PROFILES[S0].box_slots - 1);
    expect_row(&world, probe, "admission_pending.rejected.defer", "DEFER");
    let stepped = step(&mut world, probe);
    assert!(short_of(&stepped, Resource::EffectSlots));
    let mut world = at(S0, &trace);
    world.fill(PROFILES[S0].box_slots - 2);
    expect_row(
        &world,
        probe,
        "admission_pending.rejected.refuse",
        "TRANSITION",
    );
    let stepped = step(&mut world, probe);
    assert_eq!(kinds(&stepped), ["EmitPubrecRefusal", "EmitPubrec"]);
}

/// A release refused as fenced is kept: a later result of its operation is
/// judged as an ended one (`terminal_answer: retained`).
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
    let probe = result(1, OutcomeChoice::RejectedFenced);
    expect_row(
        &world,
        probe,
        "release_pending.release_result.retained",
        "IGNORE_STALE",
    );
    let stepped = step(&mut world, probe);
    assert!(applied(&stepped) && world.owner.last_step_absorbed());
    assert!(kinds(&stepped).is_empty());
    let mut world = at(S0, &trace);
    let probe = result(1, OutcomeChoice::Committed);
    expect_row(
        &world,
        probe,
        "release_pending.release_result.contradiction",
        "FAULT",
    );
    assert!(contradiction(&step(&mut world, probe)));
}

/// Under a store that answers on acceptance, an unknown answer arms the
/// first deadline, and waits for a box slot for it (`.unknown.arm*`).
#[test]
fn unknown_arms_deadline() {
    let probe = result(0, OutcomeChoice::Unknown);
    let mut world = at(ANSWERED_ON_ACCEPT, &[publish(1)]);
    world.fill(PROFILES[ANSWERED_ON_ACCEPT].box_slots);
    expect_row(
        &world,
        probe,
        "admission_pending.unknown.arm_defer",
        "DEFER",
    );
    let stepped = step(&mut world, probe);
    assert!(short_of(&stepped, Resource::EffectSlots));
    let mut world = at(ANSWERED_ON_ACCEPT, &[publish(1)]);
    expect_row(&world, probe, "admission_pending.unknown.arm", "TRANSITION");
    let stepped = step(&mut world, probe);
    assert_eq!(kinds(&stepped), ["ArmDeadline"]);
}
