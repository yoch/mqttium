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
use super::shadow::{Belief, OpKind, PRODUCER, Shadow, Terminal, recipe_target};
use super::world::{
    ACCOUNT_BYTES, Action, MAX_EXCHANGES, MAX_PAYLOAD, OutcomeChoice, PAYLOAD, Profile, Stepped,
    TOPIC, World, kind_name, payload_of,
};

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
    /// An observation the exploration must make was never made.
    MandatoryCoverage,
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
        Some(RawExchangeState::ReleaseRequested) => Class::Modelled("ReleaseRequested"),
        Some(RawExchangeState::ReleasePending { .. }) => Class::Modelled("ReleasePending"),
        Some(RawExchangeState::AnswerHeld { resent: true, .. }) => {
            Class::Modelled("AnswerHeldResent")
        }
        Some(RawExchangeState::AnswerHeld {
            resent: false,
            refusal: false,
        }) => Class::Modelled("AnswerHeldAccept"),
        Some(RawExchangeState::AnswerHeld {
            resent: false,
            refusal: true,
        }) => Class::Modelled("AnswerHeldRefusal"),
        Some(RawExchangeState::ReleaseRetry { .. }) => Class::Unmodelled("ReleaseRetry".into()),
        Some(RawExchangeState::AckPending) => Class::Unmodelled("AckPending".into()),
    }
}

/// Whether the registry has `class` among the state classes of its
/// machine: a stored state it does not name is unmodelled.
pub fn modelled(registry: &Registry, class: Class) -> Class {
    match class {
        Class::Modelled(name) if !registry.state_classes.iter().any(|known| known == name) => {
            Class::Unmodelled(name.to_owned())
        }
        other => other,
    }
}

/// The exchange and event class an action addresses, if it is an event of
/// the machine.
pub fn target(shadow: &Shadow, action: &Action) -> Option<(u16, &'static str)> {
    match *action {
        Action::Publish { pid, .. } | Action::PublishAnother { pid } => Some((pid, "PublishQos2")),
        Action::Pubrel { pid } => Some((pid, "Pubrel")),
        Action::Replace { pid } => Some((pid, "ExchangeReplaced")),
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
        // The attempt the continuation makes for the exchange it selects.
        Action::Continue => {
            shadow.continuation?;
            if super::continuation::selection(shadow) != "requested" {
                return None;
            }
            Some((shadow.requested_release()?, "ReleaseWake"))
        }
        Action::Deadline { .. }
        | Action::Close
        | Action::Reconnect
        | Action::PubrelShort { .. }
        | Action::ReplaceShort { .. }
        | Action::Subscribe
        | Action::ControlResult
        | Action::Wake => None,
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
        Belief::AnswerHeld { .. } | Belief::AwaitPubrel | Belief::ReleaseRequested => None,
    };
    match waited {
        Some((kind, waited)) if kind == record.kind && waited != op => "stale",
        _ => "current",
    }
}

/// The value of every guard the checker derives for a probe, whether or
/// not the catalogue attaches its dimension to the event, from the
/// shadow, the profile and the input alone. `effect_capacity` is not
/// among them: it compares the free slots with [`demand`].
#[derive(Clone, Debug, Default)]
pub struct Facts {
    values: Vec<(&'static str, &'static str)>,
    /// The exchange whose held answer the step releases beside its own
    /// change, the addressed one included when its own held answer
    /// leaves (`Owner::plan_held_release`).
    pub release: Option<u16>,
    /// The operation a result names is the one its slot waits for.
    pub pending: bool,
}

impl Facts {
    /// The value of `dimension`, if the event has it.
    pub fn get(&self, dimension: &str) -> Option<&'static str> {
        self.values
            .iter()
            .find(|(name, _)| *name == dimension)
            .map(|(_, value)| *value)
    }

    pub(super) fn set(&mut self, dimension: &'static str, value: &'static str) {
        self.values.push((dimension, value));
    }

    fn is(&self, dimension: &str, value: &str) -> bool {
        self.get(dimension) == Some(value)
    }
}

/// `admission_limits`, in the order `Owner::plan_admission` checks them:
/// the recovered limits, the session's QoS 2 exchange bound, then the
/// lease account and its table.
fn admission_limits(shadow: &Shadow, profile: &Profile, payload: &[u8]) -> &'static str {
    let length = payload.len() as u64;
    if length > MAX_PAYLOAD {
        return "permanent";
    }
    let held = shadow.slots.len();
    if held >= profile.session_qos2_exchanges as usize {
        let owed = shadow.slots.values().all(|slot| {
            matches!(
                slot.belief,
                Belief::AwaitPubrel | Belief::AnswerHeld { resent: true, .. }
            )
        });
        return if owed { "permanent" } else { "temporary" };
    }
    // A lease counts the topic and the payload, and keeps them until the store
    // has answered.
    let carried = |payload: &[u8]| (TOPIC.len() + payload.len()) as u64;
    if carried(payload) > ACCOUNT_BYTES {
        return "permanent";
    }
    let busy: u64 = shadow
        .slots
        .values()
        .filter(|slot| matches!(slot.belief, Belief::AdmissionPending { .. }))
        .map(|_| carried(PAYLOAD))
        .sum();
    if held >= MAX_EXCHANGES || busy + carried(payload) > ACCOUNT_BYTES {
        return "temporary";
    }
    "ok"
}

/// `history` of a result of `op` reporting `outcome`: whether it
/// contradicts what the owner retains of the operation (DEM-010).
fn history(shadow: &Shadow, op: usize, pending: bool, outcome: OutcomeChoice) -> &'static str {
    use OutcomeChoice::{
        Committed, CommittedOtherFacts, RejectedCapacity, RejectedFenced, RejectedPrecondition,
    };
    if !shadow.retains(op) {
        return "consistent";
    }
    let contradicts = match (pending, shadow.ops[op].terminal, outcome) {
        (true, _, CommittedOtherFacts) => true,
        (true, ..) => false,
        (false, Some(Terminal::Committed), CommittedOtherFacts) => true,
        (
            false,
            Some(Terminal::Committed),
            RejectedCapacity | RejectedFenced | RejectedPrecondition,
        ) => true,
        (false, Some(Terminal::Rejected), Committed | CommittedOtherFacts) => true,
        _ => false,
    };
    if contradicts {
        "contradictory"
    } else {
        "consistent"
    }
}

/// Derives every guard value of `action` addressed to the exchange of
/// `pid` in `class`.
pub fn facts(world: &World, class: &str, pid: u16, action: &Action) -> Facts {
    let shadow = &world.shadow;
    let mut out = Facts::default();
    out.set(
        "connection",
        if shadow.published_here(pid) {
            "same"
        } else {
            "resumed"
        },
    );
    let held = matches!(
        class,
        "AnswerHeldAccept" | "AnswerHeldRefusal" | "AnswerHeldResent"
    );
    // The order of the newest packet: it follows every place.
    let newest = u64::MAX;
    let preceded_at =
        |order: Option<u64>| order.is_some_and(|order| shadow.preceded(order, Some((pid, None))));
    match *action {
        Action::Publish { .. } | Action::PublishAnother { .. } => {
            let payload = payload_of(action);
            // The pending store result of a control request, or a lifecycle
            // transition under way, holds every PUBLISH back.
            out.set(
                "publish_gate",
                if shadow.lifecycle_pending || shadow.control.is_some() {
                    "held"
                } else if shadow.another_message(pid, payload) {
                    "another_message"
                } else {
                    "open"
                },
            );
            out.set(
                "admission_limits",
                admission_limits(shadow, &world.profile, payload),
            );
            let place = shadow.place(pid).unwrap_or(newest);
            let order = match class {
                "AdmissionPending" => place,
                _ if held => place,
                _ => newest,
            };
            out.set(
                "answer_order",
                if preceded_at(Some(order)) {
                    "preceded"
                } else {
                    "first"
                },
            );
            if class == "AdmissionPending" || held {
                // The copy keeps the place of the first reception on
                // this connection (`Change::Replay`).
                out.release = shadow.held_release(Some((pid, Some(place))));
            }
        }
        Action::Pubrel { .. } => {
            out.set("answer_order", "first");
            if class == "AnswerHeldResent" {
                out.release = shadow.held_release(Some((pid, None)));
            }
        }
        Action::Result { op, outcome, .. } => {
            let effect = match world.input(action) {
                Some(mqttiumd_core::contract::effects::Input::StoreResult { effect, .. }) => {
                    Some(effect)
                }
                _ => None,
            };
            let identity = identity(shadow, op);
            out.set("identity", identity);
            out.set(
                "outcome",
                match outcome {
                    OutcomeChoice::Committed | OutcomeChoice::CommittedOtherFacts => "committed",
                    OutcomeChoice::RejectedCapacity
                    | OutcomeChoice::RejectedFenced
                    | OutcomeChoice::RejectedPrecondition => "rejected_certain",
                    OutcomeChoice::Unknown => "unknown",
                    OutcomeChoice::Retired => "retired",
                },
            );
            out.set(
                "refusal",
                if outcome == OutcomeChoice::RejectedFenced {
                    "fenced"
                } else {
                    "definitive"
                },
            );
            // The release the slot keeps with its fenced refusal is the
            // operation the result names.
            let fenced = shadow.slots.get(&pid).is_some_and(
                |slot| matches!(slot.belief, Belief::ReleaseFenced { op: kept } if kept == op),
            );
            out.pending = shadow.waiting(pid) == Some(op);
            let answered =
                shadow.retains(op) && effect.is_some_and(|effect| shadow.names(op, effect));
            out.set(
                "correlation",
                if answered { "answered" } else { "unanswered" },
            );
            out.set("history", history(shadow, op, out.pending, outcome));
            out.set(
                "session_connection",
                if shadow.carried(op) {
                    "attached"
                } else {
                    "detached"
                },
            );
            let preceded = preceded_at(shadow.place(pid));
            out.set("answer_order", if preceded { "preceded" } else { "first" });
            out.set(
                "terminal_answer",
                if fenced { "retained" } else { "awaited" },
            );
            out.set(
                "deadline",
                if shadow.ops[op].deadline.is_none() {
                    "unarmed"
                } else {
                    "armed"
                },
            );
            // The results whose change answers or holds the exchange let
            // a held answer of the session leave (`Owner::plan_result`).
            let settles = out.pending
                && answered
                && out.is("history", "consistent")
                && matches!(
                    (shadow.ops[op].kind, outcome),
                    (_, OutcomeChoice::Committed)
                        | (OpKind::Admit, OutcomeChoice::RejectedCapacity)
                );
            if settles && !fenced {
                out.release = if preceded {
                    shadow.held_release(None)
                } else {
                    shadow.held_release(Some((pid, None)))
                };
            }
        }
        Action::Continue => {
            out.release = shadow.held_release(None);
        }
        Action::Replace { .. } => {}
        Action::Deadline { .. }
        | Action::Close
        | Action::Reconnect
        | Action::PubrelShort { .. }
        | Action::ReplaceShort { .. }
        | Action::Subscribe
        | Action::ControlResult
        | Action::Wake => {}
    }
    out
}

/// The value a guard takes in the demand: the guard point's, when the
/// catalogue attaches the dimension to the event; else what the
/// catalogue's silence implies (no earlier unanswered publication, a
/// result that answers a retained effect and agrees with its history, a
/// release awaiting its first answer, an admission within its limits),
/// or, for what the catalogue never chose (a connection to carry a frame,
/// a deadline already armed), the fact.
fn resolved(point: &GuardPoint, facts: &Facts, dimension: &str) -> &'static str {
    if point.iter().any(|(name, _)| name == dimension) {
        return facts.get(dimension).unwrap_or_default();
    }
    match dimension {
        "answer_order" => "first",
        "correlation" => "answered",
        "history" => "consistent",
        "terminal_answer" => "awaited",
        "admission_limits" => "ok",
        _ => facts.get(dimension).unwrap_or_default(),
    }
}

/// The slots of the effect box the transition of the guard point
/// publishes, from the resolved non-capacity guards, the profile and the
/// eligible bystander alone, never from what the owner did. A command
/// takes its `Persist` and, unless the store answers on acceptance, its
/// deadline; an answer takes one slot; `bystander` is the room of the
/// held answer of another exchange the step releases, counted when the
/// catalogue's `effect_capacity` names it.
pub fn demand(
    class: &str,
    event: &str,
    value: &dyn Fn(&str) -> &'static str,
    answered_on_accept: bool,
    bystander: usize,
) -> usize {
    let command = 1 + usize::from(!answered_on_accept);
    let first = value("answer_order") == "first";
    let attached = value("session_connection") == "attached";
    let settled = value("identity") == "current"
        && value("correlation") == "answered"
        && value("history") == "consistent";
    let held = matches!(
        class,
        "AnswerHeldAccept" | "AnswerHeldRefusal" | "AnswerHeldResent"
    );
    match (class, event) {
        ("Absent", "PublishQos2") => match value("admission_limits") {
            "ok" => command,
            "permanent" => 1,
            _ => 0,
        },
        ("AdmissionPending", "PublishQos2") => bystander,
        (_, "PublishQos2") if held => {
            if first {
                1
            } else {
                bystander
            }
        }
        ("AwaitPubrel", "PublishQos2") => usize::from(first),
        ("ReleasePending" | "ReleaseRequested", "PublishQos2") => 1,
        ("AwaitPubrel", "Pubrel") => command,
        ("AwaitPubrel", "ExchangeReplaced") if value("connection") == "resumed" => command,
        ("AnswerHeldResent", "Pubrel") => command + bystander,
        ("ReleasePending" | "ReleaseRequested", "Pubrel") => 0,
        ("ReleaseRequested", "ReleaseWake") => command + bystander,
        (_, "Pubrel") => 1,
        ("AdmissionPending", "AdmissionResult") if settled => match value("outcome") {
            "committed" | "rejected_certain" if !attached => 0,
            "committed" | "rejected_certain" if first => 1 + bystander,
            "committed" | "rejected_certain" => bystander,
            "unknown" => usize::from(value("deadline") == "unarmed"),
            _ => 0,
        },
        ("ReleasePending", "ReleaseResult") if settled && value("terminal_answer") == "awaited" => {
            match (value("outcome"), value("refusal")) {
                ("committed", _) if attached => 1 + bystander,
                ("rejected_certain", "fenced") => 1,
                ("unknown", _) => usize::from(value("deadline") == "unarmed"),
                _ => 0,
            }
        }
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
    pub facts: Facts,
    /// The other exchange whose held answer the step may release.
    pub bystander: Option<u16>,
}

/// Derives the guard point of `action` on the current pre-state of
/// `world`, its box holding `free` free slots.
pub fn derive(registry: &Registry, world: &World, action: &Action, free: usize) -> Option<Derived> {
    let shadow = &world.shadow;
    let (pid, event) = target(shadow, action)?;
    let raw = world.owner.raw_exchange(PRODUCER, super::shadow::pid(pid));
    let stored = class_of(raw.as_ref());
    let name = match stored {
        Class::Modelled(name) => name,
        Class::Unmodelled(_) => "",
    };
    let class = modelled(registry, stored);
    let facts = facts(world, name, pid, action);
    let bystander = facts.release.filter(|other| *other != pid);
    let mut point = GuardPoint::new();
    for dimension in registry.event_dimensions.get(event)? {
        if dimension == "effect_capacity" {
            continue;
        }
        let value = facts
            .get(dimension)
            .unwrap_or_else(|| panic!("the checker derives no value of {dimension} for {event}"));
        point.push((dimension.clone(), value.to_owned()));
    }
    let demand = match &class {
        Class::Modelled(name) => demand(
            name,
            event,
            &|dimension| resolved(&point, &facts, dimension),
            world.profile.answered_on_accept,
            usize::from(registry.bystander_room && bystander.is_some()),
        ),
        Class::Unmodelled(_) => 0,
    };
    if let Some(at) = registry.event_dimensions[event]
        .iter()
        .position(|dimension| dimension == "effect_capacity")
    {
        let value = if free >= demand {
            "sufficient"
        } else {
            "insufficient"
        };
        point.insert(at, ("effect_capacity".to_owned(), value.to_owned()));
    }
    Some(Derived {
        pid,
        class,
        event,
        point,
        demand,
        facts,
        bystander,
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

/// Splits `effects` between the addressed exchange `pid`, the held answer
/// of the one other exchange the shadow predicts the step may release
/// (`bystander`, record 0050), and the rest. A `CloseConnection` of the
/// producer's connection belongs to the addressed exchange; an
/// `ArmDeadline` belongs to the command or resolution it follows, else to
/// the addressed exchange.
pub fn attribute(
    shadow: &Shadow,
    bystander: Option<u16>,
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
                if frame && bystander == Some(owner) && out.bystanders.is_empty() {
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
    /// The state class after the step of a machine whose state is not the
    /// stored exchange (`release_continuation`), as the shadow derives it.
    pub post_class: Option<&'static str>,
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
        let after = seen
            .post_class
            .map_or_else(|| class_of(seen.post_raw.as_ref()), Class::Modelled);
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
        "AnswerHeldAccept" => "AnswerHeldAccept",
        "AnswerHeldRefusal" => "AnswerHeldRefusal",
        "AnswerHeldResent" => "AnswerHeldResent",
        "AwaitPubrel" => "AwaitPubrel",
        "ReleaseRequested" => "ReleaseRequested",
        "ReleasePending" => "ReleasePending",
        "WakeIdle" => "WakeIdle",
        "WakeOutstanding" => "WakeOutstanding",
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
                    (Belief::AwaitPubrel, RawExchangeState::AwaitPubrel)
                    | (Belief::ReleaseRequested, RawExchangeState::ReleaseRequested) => true,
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
                        Belief::AnswerHeld { resent, refusal },
                        RawExchangeState::AnswerHeld {
                            resent: r,
                            refusal: f,
                        },
                    ) => resent == r && refusal == f,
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
