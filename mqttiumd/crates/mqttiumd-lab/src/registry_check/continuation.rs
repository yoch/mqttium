//! The machine `release_continuation` (record 0074): the one continuation
//! the owner draws for all its deferred releases, asked for by the adapter
//! and stepped like any continuation. Its state and guards are derived from
//! the shadow alone, as those of `inbound_qos2` are.

use mqttiumd_core::contract::effects::Effect;
use mqttiumd_core::contract::ids::EffectId;

use super::check::{Attributed, Facts, attribute as attribute_exchange};
use super::registry::{GuardPoint, Registry};
use super::shadow::{Belief, Shadow};
use super::world::{Action, World, kind_name};

/// The machine of the release continuation.
pub const MACHINE: &str = "release_continuation";

/// The state of the machine: whether a continuation is outstanding.
pub fn state(shadow: &Shadow) -> &'static str {
    if shadow.continuation.is_some() {
        "WakeOutstanding"
    } else {
        "WakeIdle"
    }
}

/// `selection`: what a step of the continuation would serve now. A
/// known fenced release awaiting its fresh preparation is selected only
/// with a control receipt available, and the stage 1 world collects no
/// receipts and holds no such release when its deadline has fired (the
/// deadline prepares it again at once, the box drained); it has no
/// outbound delivery, so no control work of one.
pub fn selection(shadow: &Shadow) -> &'static str {
    if shadow
        .slots
        .values()
        .any(|slot| slot.belief == Belief::ReleaseRequested)
    {
        "requested"
    } else {
        "none"
    }
}

/// A derived guard point of the machine.
#[derive(Clone, Debug)]
pub struct Point {
    pub state: &'static str,
    pub event: &'static str,
    pub point: GuardPoint,
    pub demand: usize,
    /// The exchange the step serves, if it serves one.
    pub selected: Option<u16>,
    /// The other exchange whose held answer the step may release.
    pub bystander: Option<u16>,
}

/// Derives the guard point of `action` for the machine, its box holding
/// `free` free slots; `None` when the action is no event of it.
pub fn derive(registry: &Registry, world: &World, action: &Action, free: usize) -> Option<Point> {
    let shadow = &world.shadow;
    let event = match action {
        Action::Wake => "ReleaseWakeAsked",
        Action::Continue => "ReleaseContinuation",
        _ => return None,
    };
    let state = state(shadow);
    let selection = selection(shadow);
    let selected = (selection == "requested")
        .then(|| shadow.requested_release())
        .flatten();
    let bystander = match action {
        Action::Continue if selected.is_some() => shadow.held_release(None),
        _ => None,
    }
    .filter(|other| Some(*other) != selected);
    let command = 1 + usize::from(!world.profile.answered_on_accept);
    let demand = match (state, event) {
        // The draw publishes the continuation.
        ("WakeIdle", "ReleaseWakeAsked") if selection != "none" => 1,
        ("WakeOutstanding", "ReleaseContinuation") if selected.is_some() => {
            command + usize::from(registry.bystander_room && bystander.is_some())
        }
        _ => 0,
    };
    let mut facts = Facts::default();
    facts.set("selection", selection);
    let mut point = GuardPoint::new();
    for dimension in registry.event_dimensions.get(event)? {
        let value = if dimension == "effect_capacity" {
            if free >= demand {
                "sufficient"
            } else {
                "insufficient"
            }
        } else {
            facts.get(dimension).unwrap_or_else(|| {
                panic!("the checker derives no value of {dimension} for {event}")
            })
        };
        point.push((dimension.clone(), value.to_owned()));
    }
    Some(Point {
        state,
        event,
        point,
        demand,
        selected,
        bystander,
    })
}

/// Splits the effects of a step of the machine at `point`: the release of
/// the exchange it selected with what follows it, the held answer of the
/// one other exchange the step may release, and the draw of the
/// continuation. One `Continue` at most belongs to the machine: a step
/// draws one continuation or none, so a second copy, even of the same
/// token, is nobody's (record 0074: one continuation is outstanding at
/// most). Whether the one it owns is required or forbidden is the row's.
pub fn attribute(shadow: &Shadow, point: &Point, effects: &[(EffectId, Effect)]) -> Attributed {
    let mut attributed = match point.selected {
        Some(selected) => attribute_exchange(shadow, point.bystander, selected, effects),
        None => {
            let mut attributed = Attributed::default();
            for (_, effect) in effects {
                attributed.unattributed.push(kind_name(effect).to_owned());
            }
            attributed
        }
    };
    attributed.unattributed.retain(|kind| kind != "Continue");
    let draws = effects
        .iter()
        .filter(|(_, effect)| matches!(effect, Effect::Continue { .. }))
        .count();
    if draws > 0 {
        attributed.addressed.push("Continue");
    }
    for _ in 1..draws {
        attributed
            .unattributed
            .push("Continue beyond the one continuation a step draws".into());
    }
    attributed
}
