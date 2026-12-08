//! The guard point of one probe, derived from the shadow, the raw stored
//! data of the exchange and the input; and the comparison of the selected
//! row with what the owner did.

use std::fmt;

use mqttiumd_core::command::CommandPhase;
use mqttiumd_core::contract::effects::Effect;
use mqttiumd_core::contract::ids::{ConnectionGeneration, EffectId};
use mqttiumd_core::contract::packet::OutboundFrame;
use mqttiumd_core::contract::step::{CoreFault, StepOutcome};
use mqttiumd_core::owner::{RawExchange, RawExchangeState};

use super::registry::{GuardPoint, Registry, Rule};
use super::shadow::{Belief, OpKind, PRODUCER, Shadow, recipe_target};
use super::world::{Action, OutcomeChoice, Stepped, World, kind_name};

/// The kinds of disagreement the checker reports.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Kind {
    /// The owner applied, deferred, absorbed, closed or stopped otherwise
    /// than the row's disposition says.
    Disposition,
    /// A deferral handed back another input.
    ReturnedInput,
    /// The exchange is in another state class after the step.
    NextState,
    RequiredEffectMissing,
    ForbiddenEffectPresent,
    /// The step emitted an effect that belongs neither to the addressed
    /// exchange nor to a held answer of another exchange it released.
    UnattributedEffect,
    /// A reachable pre-state selected an UNREACHABLE row.
    UnreachableReached,
    /// The exchange is in a stored state the catalogue has no class for.
    UnmodelledState,
    /// The shadow and the owner's stored data disagree.
    ShadowDivergence,
    /// An executable backing of an UNREACHABLE row failed.
    BackingViolated,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// The class of the stored state of an exchange.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Class {
    Modelled(&'static str),
    /// A stored state with no class in the catalogue, by name.
    Unmodelled(String),
}

impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Modelled(name) => f.write_str(name),
            Self::Unmodelled(name) => write!(f, "unmodelled {name}"),
        }
    }
}

/// The state class of what the owner stores under a Packet Identifier.
pub fn class_of(raw: Option<&RawExchange>) -> Class {
    match raw.map(|raw| raw.state) {
        None => Class::Modelled("Absent"),
        Some(RawExchangeState::AdmissionPending { .. }) => Class::Modelled("AdmissionPending"),
        Some(RawExchangeState::AwaitPubrel) => Class::Modelled("AwaitPubrel"),
        Some(RawExchangeState::ReleasePending { .. }) => Class::Modelled("ReleasePending"),
        Some(RawExchangeState::ReleaseRetry { .. }) => Class::Unmodelled("ReleaseRetry".into()),
        Some(RawExchangeState::AckPending) => Class::Unmodelled("AckPending".into()),
        Some(RawExchangeState::AnswerHeld { resent }) => {
            Class::Unmodelled(format!("AnswerHeld {{ resent: {resent} }}"))
        }
    }
}

/// The exchange and event class an action addresses, if it is an event of
/// the machine.
pub fn target(shadow: &Shadow, action: &Action) -> Option<(u16, &'static str)> {
    match *action {
        Action::Publish { pid, .. } => Some((pid, "PublishQos2")),
        Action::Pubrel { pid } => Some((pid, "Pubrel")),
        Action::Result { op, .. } => {
            let record = shadow.ops.get(op)?;
            Some((
                record.pid,
                match record.kind {
                    OpKind::Admit => "AdmissionResult",
                    OpKind::Release => "ReleaseResult",
                },
            ))
        }
        Action::Deadline { .. } | Action::Close | Action::Reconnect => None,
    }
}

/// `identity`: the result belongs to the exchange the slot holds and, when
/// the slot waits for an operation of the same kind, to that operation.
/// A slot that holds no exchange makes every result stale.
pub fn identity(shadow: &Shadow, op: usize) -> &'static str {
    let record = &shadow.ops[op];
    let Some(slot) = shadow.slots.get(&record.pid) else {
        return "stale";
    };
    if slot.exchange != record.exchange {
        return "stale";
    }
    let waited = match slot.belief {
        Belief::AdmissionPending { op } => Some((OpKind::Admit, op)),
        Belief::ReleasePending { op } | Belief::ReleaseFenced { op } => Some((OpKind::Release, op)),
        Belief::AnswerHeld { .. } | Belief::AwaitPubrel => None,
    };
    match waited {
        Some((kind, waited)) if kind == record.kind && waited != op => "stale",
        _ => "current",
    }
}

/// The slots of the effect box the transition the catalogue describes
/// publishes, from the protocol alone: a command and its deadline, or a
/// frame (only while the session has a connection to carry it), or a
/// deadline. Held answers of other exchanges are not counted: the
/// catalogue of this registry does not name them.
pub fn demand(
    shadow: &Shadow,
    answered_on_accept: bool,
    class: &str,
    event: &str,
    action: &Action,
) -> usize {
    let frame = usize::from(shadow.conn.is_some());
    let command = 1 + usize::from(!answered_on_accept);
    let outcome = match action {
        Action::Result { outcome, .. } => Some(*outcome),
        _ => None,
    };
    let current = match action {
        Action::Result { op, .. } => identity(shadow, *op) == "current",
        _ => false,
    };
    let undecided_deadline = |op: usize| usize::from(shadow.ops[op].deadline.is_none());
    match (class, event) {
        ("Absent", "PublishQos2") => command,
        ("AwaitPubrel", "PublishQos2") => 1,
        ("ReleasePending", "PublishQos2") => 1,
        ("Absent", "Pubrel") => 1,
        ("AdmissionPending", "Pubrel") => 1,
        ("AwaitPubrel", "Pubrel") => command,
        ("AdmissionPending", "AdmissionResult") if current => match outcome {
            Some(OutcomeChoice::Committed | OutcomeChoice::RejectedCapacity) => frame,
            Some(OutcomeChoice::Unknown) => match action {
                Action::Result { op, .. } => undecided_deadline(*op),
                _ => 0,
            },
            _ => 0,
        },
        ("ReleasePending", "ReleaseResult") if current => match outcome {
            Some(OutcomeChoice::Committed) => frame,
            Some(OutcomeChoice::RejectedFenced) => 1,
            Some(OutcomeChoice::Unknown) => match action {
                Action::Result { op, .. } => undecided_deadline(*op),
                _ => 0,
            },
            _ => 0,
        },
        _ => 0,
    }
}

/// A derived guard point.
#[derive(Clone, Debug)]
pub struct Derived {
    pub pid: u16,
    pub class: Class,
    pub event: &'static str,
    pub point: GuardPoint,
    pub demand: usize,
}

/// Derives the guard point of `action` on the current pre-state of
/// `world`, its box holding `free` free slots.
pub fn derive(registry: &Registry, world: &World, action: &Action, free: usize) -> Option<Derived> {
    let shadow = &world.shadow;
    let (pid, event) = target(shadow, action)?;
    let raw = world.owner.raw_exchange(PRODUCER, super::shadow::pid(pid));
    let class = class_of(raw.as_ref());
    let demand = match &class {
        Class::Modelled(name) => demand(
            shadow,
            world.profile.answered_on_accept,
            name,
            event,
            action,
        ),
        Class::Unmodelled(_) => 0,
    };
    let mut point = GuardPoint::new();
    for dimension in registry.event_dimensions.get(event)? {
        let value: &str = match dimension.as_str() {
            "identity" => match action {
                Action::Result { op, .. } => identity(shadow, *op),
                _ => return None,
            },
            "outcome" => match action {
                Action::Result { outcome, .. } => match outcome {
                    OutcomeChoice::Committed | OutcomeChoice::CommittedOtherFacts => "committed",
                    OutcomeChoice::RejectedCapacity
                    | OutcomeChoice::RejectedFenced
                    | OutcomeChoice::RejectedPrecondition => "rejected_certain",
                    OutcomeChoice::Unknown => "unknown",
                    OutcomeChoice::Retired => "retired",
                },
                _ => return None,
            },
            "refusal" => match action {
                Action::Result {
                    outcome: OutcomeChoice::RejectedFenced,
                    ..
                } => "fenced",
                _ => "definitive",
            },
            "connection" => {
                let carried = shadow.slots.get(&pid).is_none_or(|slot| {
                    shadow
                        .conn
                        .is_some_and(|conn| slot.publish_conns.contains(&conn))
                });
                if carried { "same" } else { "resumed" }
            }
            "effect_capacity" => {
                if free >= demand {
                    "sufficient"
                } else {
                    "insufficient"
                }
            }
            _ => return None,
        };
        point.push((dimension.clone(), value.to_owned()));
    }
    Some(Derived {
        pid,
        class,
        event,
        point,
        demand,
    })
}

/// Who an emitted effect belongs to.
#[derive(Clone, PartialEq, Eq, Debug)]
enum Owner {
    Exchange(u16),
    Connection(ConnectionGeneration),
    Deadline,
    Other,
}

fn owner_of(shadow: &Shadow, effect: &Effect) -> Owner {
    match effect {
        Effect::Persist { command } => match recipe_target(command.recipe.get()) {
            Some((_, pid, _, _)) => Owner::Exchange(pid),
            None => Owner::Other,
        },
        Effect::ResolveAndFence { operation } => match shadow.op_of(*operation) {
            Some(op) => Owner::Exchange(shadow.ops[op].pid),
            None => Owner::Other,
        },
        Effect::EmitFrame {
            connection,
            frame:
                OutboundFrame::Pubrec { packet_id, .. }
                | OutboundFrame::Pubcomp { packet_id, .. }
                | OutboundFrame::Puback { packet_id, .. },
            ..
        } if connection.session == PRODUCER => Owner::Exchange(packet_id.get()),
        Effect::CloseConnection { connection, .. } => Owner::Connection(*connection),
        Effect::ArmDeadline { .. } => Owner::Deadline,
        _ => Owner::Other,
    }
}

/// The effects of a step split by the "whose effects" rule.
#[derive(Default, Debug)]
pub struct Attributed {
    /// Kinds of the effects of the addressed exchange.
    pub addressed: Vec<&'static str>,
    /// Held answers of other exchanges the step released.
    pub bystanders: Vec<(u16, &'static str)>,
    /// Effects of nobody the step could serve.
    pub unattributed: Vec<String>,
}

/// Splits `effects` between the addressed exchange `pid`, the held answers
/// of other exchanges (which must have been held before the step), and
/// the rest. A `CloseConnection` of the producer's connection belongs to
/// the addressed exchange; an `ArmDeadline` belongs to the command or
/// resolution it follows, else to the addressed exchange.
pub fn attribute(
    shadow: &Shadow,
    held_before: &dyn Fn(u16) -> bool,
    pid: u16,
    effects: &[(EffectId, Effect)],
) -> Attributed {
    let mut out = Attributed::default();
    let mut last_command: Option<u16> = Some(pid);
    for (_, effect) in effects {
        let kind = kind_name(effect);
        match owner_of(shadow, effect) {
            Owner::Exchange(owner) if owner == pid => {
                if matches!(
                    effect,
                    Effect::Persist { .. } | Effect::ResolveAndFence { .. }
                ) {
                    last_command = Some(pid);
                }
                out.addressed.push(kind);
            }
            Owner::Exchange(owner) => {
                let frame = matches!(effect, Effect::EmitFrame { .. });
                if matches!(
                    effect,
                    Effect::Persist { .. } | Effect::ResolveAndFence { .. }
                ) {
                    last_command = Some(owner);
                }
                if frame && held_before(owner) {
                    out.bystanders.push((owner, kind));
                } else {
                    out.unattributed.push(format!("{kind} of exchange {owner}"));
                }
            }
            Owner::Connection(connection) if shadow.conn == Some(connection) => {
                out.addressed.push(kind);
            }
            Owner::Deadline if last_command == Some(pid) => out.addressed.push(kind),
            Owner::Deadline => out
                .unattributed
                .push(format!("{kind} after a command of another exchange")),
            Owner::Connection(connection) => out
                .unattributed
                .push(format!("{kind} of connection {}", connection.get())),
            Owner::Other => out.unattributed.push(kind.to_owned()),
        }
    }
    out
}

/// What the owner did, in the vocabulary of dispositions.
pub fn observed(stepped: &Stepped, absorbed: bool, closed: bool) -> String {
    match &stepped.outcome {
        StepOutcome::Applied { .. } if absorbed => "Applied (absorbed)".into(),
        StepOutcome::Applied { .. } if closed => "Applied (closed the connection)".into(),
        StepOutcome::Applied { .. } => "Applied".into(),
        StepOutcome::NeedCapacity { need, .. } => format!("NeedCapacity({:?})", need.resource),
        StepOutcome::Exhausted { exhaustion, .. } => format!("Exhausted({exhaustion:?})"),
        StepOutcome::Fatal(fault) => {
            let name = format!("{fault:?}");
            let name = name
                .split([' ', '{', '('])
                .next()
                .unwrap_or_default()
                .to_owned();
            format!("Fatal({name})")
        }
    }
}

/// Everything the comparison of one step reads.
pub struct Observation<'a> {
    pub stepped: &'a Stepped,
    pub absorbed: bool,
    pub revision_moved: bool,
    pub returned_input_matches: Option<bool>,
    pub pre_raw: Option<RawExchange>,
    pub post_raw: Option<RawExchange>,
    pub attributed: &'a Attributed,
}

/// The disagreements between `rule` and one step.
pub fn compare(rule: &Rule, seen: &Observation<'_>) -> Vec<(Kind, String)> {
    let mut out = Vec::new();
    let addressed = &seen.attributed.addressed;
    let closed = addressed.contains(&"CloseConnection");
    let did = observed(seen.stepped, seen.absorbed, closed);
    let applied = matches!(seen.stepped.outcome, StepOutcome::Applied { .. });
    let disposition_holds = match rule.disposition.as_str() {
        "TRANSITION" => {
            applied && (!closed || rule.required.iter().any(|e| e == "CloseConnection"))
        }
        "DEFER" => {
            matches!(seen.stepped.outcome, StepOutcome::NeedCapacity { .. })
                && seen.stepped.effects.is_empty()
                && !seen.revision_moved
        }
        "IGNORE_STALE" => applied && seen.absorbed && seen.stepped.effects.is_empty(),
        "REJECT" => applied && !closed,
        "CLOSE" => applied && closed,
        "FAULT" => matches!(
            seen.stepped.outcome,
            StepOutcome::Fatal(
                CoreFault::ContradictoryOutcome { .. }
                    | CoreFault::RecipeMismatch { .. }
                    | CoreFault::ReleaseRefused { .. }
            )
        ),
        _ => false,
    };
    if !disposition_holds {
        out.push((
            Kind::Disposition,
            format!("row says {}, the owner did {did}", rule.disposition),
        ));
    }
    if seen.returned_input_matches == Some(false) {
        out.push((
            Kind::ReturnedInput,
            "the input handed back is not the input given".into(),
        ));
    }
    if !matches!(seen.stepped.outcome, StepOutcome::Fatal(_)) {
        let after = class_of(seen.post_raw.as_ref());
        if after != Class::Modelled(leak(&rule.next_state_class)) {
            out.push((
                Kind::NextState,
                format!(
                    "row says {}, the exchange is {after}",
                    rule.next_state_class
                ),
            ));
        } else if rule.disposition == "IGNORE_STALE" && seen.pre_raw != seen.post_raw {
            out.push((
                Kind::NextState,
                format!(
                    "row ignores the event, the stored exchange changed from {:?} to {:?}",
                    seen.pre_raw, seen.post_raw
                ),
            ));
        }
    }
    for required in &rule.required {
        if !addressed.iter().any(|kind| kind == required) {
            out.push((
                Kind::RequiredEffectMissing,
                format!("{required} missing; the exchange's effects: {addressed:?}"),
            ));
        }
    }
    for forbidden in &rule.forbidden {
        if addressed.iter().any(|kind| kind == forbidden) {
            out.push((
                Kind::ForbiddenEffectPresent,
                format!("{forbidden} emitted; the exchange's effects: {addressed:?}"),
            ));
        }
    }
    if !seen.attributed.unattributed.is_empty() {
        out.push((
            Kind::UnattributedEffect,
            format!("{:?}", seen.attributed.unattributed),
        ));
    }
    out
}

/// Interns a state class name; there are a handful.
fn leak(name: &str) -> &'static str {
    match name {
        "Absent" => "Absent",
        "AdmissionPending" => "AdmissionPending",
        "AwaitPubrel" => "AwaitPubrel",
        "ReleasePending" => "ReleasePending",
        _ => "?",
    }
}

/// Where the shadow and the owner's stored data disagree on an exchange.
pub fn divergence(shadow: &Shadow, pid: u16, raw: Option<&RawExchange>) -> Option<String> {
    let slot = shadow.slots.get(&pid);
    let agrees = match (slot, raw) {
        (None, None) => true,
        (Some(slot), Some(raw)) => {
            slot.exchange == raw.exchange
                && match (slot.belief, raw.state) {
                    (
                        Belief::AdmissionPending { op },
                        RawExchangeState::AdmissionPending { operation, .. },
                    ) => shadow.ops[op].operation == operation,
                    (Belief::AwaitPubrel, RawExchangeState::AwaitPubrel) => true,
                    (
                        Belief::ReleasePending { op },
                        RawExchangeState::ReleasePending {
                            operation, phase, ..
                        },
                    ) => {
                        shadow.ops[op].operation == operation
                            && phase != CommandPhase::RejectedCertain
                    }
                    (
                        Belief::ReleaseFenced { op },
                        RawExchangeState::ReleasePending {
                            operation, phase, ..
                        },
                    ) => {
                        shadow.ops[op].operation == operation
                            && phase == CommandPhase::RejectedCertain
                    }
                    (Belief::ReleaseFenced { op }, RawExchangeState::ReleaseRetry { refused }) => {
                        shadow.ops[op].operation == refused
                    }
                    (
                        Belief::AnswerHeld { resent, .. },
                        RawExchangeState::AnswerHeld { resent: r },
                    ) => resent == r,
                    _ => false,
                }
        }
        _ => false,
    };
    (!agrees).then(|| {
        format!(
            "PID {pid}: the shadow believes {:?}, the owner stores {:?}",
            slot.map(|slot| slot.belief),
            raw.map(|raw| raw.state)
        )
    })
}
