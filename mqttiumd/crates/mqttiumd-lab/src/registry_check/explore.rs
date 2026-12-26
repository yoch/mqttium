//! The bounded breadth-first exploration: reachable pre-states with
//! distinct histories, every probe of the alphabet from each of them at
//! several fillings of the effect box, and the record of what disagreed.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use mqttiumd_core::contract::capacity::{Resource, WakeCondition};
use mqttiumd_core::contract::effects::Input;
use mqttiumd_core::contract::step::StepOutcome;
use mqttiumd_core::owner::RawExchangeState;

use super::check::{
    Attributed, Class, Derived, Kind, Observation, attribute, class_of, compare, derive, divergence,
};
use super::gaps::{Cause, cause};
use super::registry::{Registry, point_key};
use super::shadow::{Belief, OpKind, PRODUCER, pid};
use super::unreachable::{BACKINGS, Backing};
use super::world::{Action, EffectChoice, OutcomeChoice, Profile, World};

/// The Packet Identifiers of the producer the alphabet uses.
pub const PIDS: [u16; 2] = [1, 2];

/// The rows an exploration must step at least once.
pub const MANDATORY_ROWS: [&str; 2] = [
    "release_continuation.outstanding.asked.coalesced",
    "release_continuation.idle.asked.nothing",
];

/// One disagreement, with the shortest history that shows it.
#[derive(Clone, Debug)]
pub struct Finding {
    pub rule: String,
    pub kind: Kind,
    pub cause: Cause,
    pub profile: &'static str,
    /// The actions from the recovered, connected owner to the pre-state.
    pub trace: Vec<Action>,
    /// The probe, when the finding is about a step.
    pub probe: Option<Action>,
    /// PINGRESPs of the filler session left in the box before the probe.
    pub fill: usize,
    pub point: String,
    pub detail: String,
    /// What distinguishes this occurrence from others of the same (rule,
    /// kind): the probe's shape and the context it ran in.
    pub variant: String,
}

impl Finding {
    /// The reproducer, one action per line.
    pub fn reproducer(&self) -> String {
        let mut out = format!(
            "profile {}; from the recovered owner with the producer connected:",
            self.profile
        );
        for action in &self.trace {
            out.push_str(&format!("\n  {action}"));
        }
        if self.fill > 0 {
            out.push_str(&format!(
                "\n  ({} PINGRESPs of another session left in the box)",
                self.fill
            ));
        }
        if let Some(probe) = &self.probe {
            out.push_str(&format!("\n  probe: {probe}"));
        }
        out
    }
}

/// All findings of one (rule, kind, cause).
#[derive(Clone, Debug)]
pub struct Group {
    pub count: u64,
    pub example: Finding,
    /// The shortest example of each variant, and how often it occurred.
    pub variants: BTreeMap<String, (u64, Finding)>,
}

/// What exercised one guard point.
#[derive(Clone, Debug, Default)]
pub struct PointCoverage {
    pub rule: String,
    pub disposition: String,
    pub steps: u64,
    /// The largest demand on the box a probe at this point had.
    pub max_demand: usize,
    /// Distinct pre-state signatures the point was checked from.
    pub states: BTreeSet<String>,
    pub witness: Option<Finding>,
}

/// The result of an exploration.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub groups: BTreeMap<(String, Kind, Cause), Group>,
    pub coverage: BTreeMap<String, PointCoverage>,
    /// Distinct pre-states explored, per profile.
    pub states: BTreeMap<&'static str, usize>,
    /// Probe steps compared with a row.
    pub transitions: u64,
    /// Probes the profile's store never produces, left out.
    pub excluded: u64,
    /// State checks run (shadow agreement and invariants).
    pub state_checks: u64,
    /// The mandatory rows each profile stepped ([`MANDATORY_ROWS`]).
    pub mandatory: BTreeMap<&'static str, BTreeSet<&'static str>>,
    /// PUBLISH probes held back by a pending control result and handed
    /// back intact with nothing emitted (mandatory coverage).
    pub held_deferred: u64,
    /// Those PUBLISHes, retried after the control result, that passed the
    /// gate and were applied (mandatory coverage).
    pub retry_passed: u64,
}

impl Report {
    fn record(&mut self, finding: Finding) {
        let key = (finding.rule.clone(), finding.kind, finding.cause);
        let shorter = |new: &Finding, old: &Finding| {
            (new.trace.len(), new.fill) < (old.trace.len(), old.fill)
        };
        let group = self.groups.entry(key).or_insert_with(|| Group {
            count: 0,
            example: finding.clone(),
            variants: BTreeMap::new(),
        });
        group.count += 1;
        if shorter(&finding, &group.example) {
            group.example = finding.clone();
        }
        let variant = group
            .variants
            .entry(finding.variant.clone())
            .or_insert_with(|| (0, finding.clone()));
        variant.0 += 1;
        if shorter(&finding, &variant.1) {
            variant.1 = finding;
        }
    }

    /// Records as a finding every mandatory observation the exploration
    /// never made: in each profile, the rows of the release wake asked
    /// while the continuation is outstanding and with nothing selected;
    /// in some profile, a PUBLISH held back by a pending control result
    /// and handed back intact, and its retry after the result passing the
    /// gate (record 0074, `publish_gate`).
    pub fn require_mandatory(&mut self) {
        let mut missing = Vec::new();
        for (count, what) in [
            (
                self.held_deferred,
                "a PUBLISH held back by a pending control result, handed back intact",
            ),
            (
                self.retry_passed,
                "a PUBLISH handed back by the gate, retried after the control result and applied",
            ),
        ] {
            if count == 0 {
                missing.push(("every profile", format!("never observed: {what}")));
            }
        }
        for profile in super::world::PROFILES {
            for rule in MANDATORY_ROWS {
                if !self
                    .mandatory
                    .get(profile.name)
                    .is_some_and(|stepped| stepped.contains(rule))
                {
                    missing.push((profile.name, format!("never observed: a step of {rule}")));
                }
            }
        }
        for (profile, detail) in missing {
            self.record(Finding {
                rule: "coverage".into(),
                kind: Kind::MandatoryCoverage,
                cause: Cause::Unclassified,
                profile,
                trace: Vec::new(),
                probe: None,
                fill: 0,
                point: String::new(),
                variant: detail.clone(),
                detail,
            });
        }
    }

    /// The (rule, kind, cause) keys of every finding.
    pub fn keys(&self) -> BTreeSet<(String, Kind, Cause)> {
        self.groups.keys().cloned().collect()
    }
}

/// Replays `trace` on a fresh owner; `None` when a step is not applied.
pub fn replay(profile: Profile, trace: &[Action]) -> Option<World> {
    let mut world = World::new(profile);
    for action in trace {
        let stepped = world.act(action)?;
        if !matches!(stepped.outcome, StepOutcome::Applied { .. }) {
            return None;
        }
        world.drain();
    }
    Some(world)
}

/// A signature of the pre-state, finer than its guard points: the stored
/// state of each exchange with the history of its operations, the
/// connection, the order of the places of the exchanges on it, and the
/// order in which operations ended. Absolute identities are left out.
pub fn signature(world: &World) -> String {
    let shadow = &world.shadow;
    let mut out = format!(
        "conn:{} owed:{:?} wake:{} cursor:{} lifecycle:{} control:{} subscribed:{}|",
        shadow.conn.is_some(),
        shadow.owed_answer,
        shadow.continuation.is_some(),
        shadow.release_cursor,
        shadow.lifecycle_pending,
        shadow.control.is_some(),
        shadow.subscribed
    );
    for raw_pid in PIDS {
        let stored = world.owner.raw_exchange(PRODUCER, pid(raw_pid));
        let state = stored.map(|raw| match raw.state {
            RawExchangeState::AdmissionPending {
                phase, deadline, ..
            } => format!("AP({phase:?},{})", deadline.is_some()),
            RawExchangeState::ReleasePending {
                phase, deadline, ..
            } => format!("RP({phase:?},{})", deadline.is_some()),
            other => format!("{other:?}"),
        });
        let slot = shadow.slots.get(&raw_pid).map(|slot| {
            let place = shadow.conn.and_then(|conn| {
                slot.places
                    .iter()
                    .find(|(origin, _)| *origin == conn)
                    .map(|(_, order)| *order)
            });
            (
                slot.belief,
                shadow
                    .conn
                    .is_some_and(|conn| slot.publish_conns.contains(&conn)),
                place,
                slot.admission,
                slot.releases.clone(),
                slot.last_pubrel.is_some() && slot.last_pubrel == shadow.conn,
                slot.payload.clone(),
            )
        });
        out.push_str(&format!("{raw_pid}:{state:?}:{slot:?}|"));
    }
    for (index, op) in shadow.ops.iter().enumerate() {
        out.push_str(&format!(
            "op{index}:{:?},{},{:?},{},{},{}|",
            op.kind,
            op.pid,
            op.terminal,
            op.indeterminate,
            op.resolutions.len(),
            op.deadline.is_some()
        ));
    }
    out.push_str(&format!(
        "ended:{:?} retained:{:?} table:{:?}",
        shadow.ended, shadow.retained, shadow.table
    ));
    out
}

/// The actions that extend a history.
fn successors(world: &World) -> Vec<Action> {
    let shadow = &world.shadow;
    let mut out = Vec::new();
    if let Some(op) = shadow.owed_answer {
        for outcome in answers(shadow.ops[op].kind, false) {
            out.push(Action::Result {
                op,
                effect: EffectChoice::Persist,
                outcome,
            });
        }
        return out;
    }
    // The store that answers every `Persist` when it accepts it owes the
    // control request its answer before any other input.
    if shadow.control.is_some() {
        out.push(Action::ControlResult);
        if shadow.answered_on_accept {
            return out;
        }
    }
    if shadow.conn.is_some() {
        for raw_pid in PIDS {
            out.push(Action::Publish {
                pid: raw_pid,
                big: false,
            });
            out.push(Action::Pubrel { pid: raw_pid });
        }
        out.push(Action::Close);
        // One control request per history, held unanswered while the
        // rest of the alphabet runs.
        if shadow.control.is_none() && !shadow.subscribed {
            out.push(Action::Subscribe);
        }
        // A PUBREL short of the room of its release is consumed into a
        // requested release (record 0074).
        for (raw_pid, slot) in &shadow.slots {
            if matches!(
                slot.belief,
                Belief::AwaitPubrel | Belief::AnswerHeld { resent: true, .. }
            ) {
                out.push(Action::PubrelShort { pid: *raw_pid });
            }
            // Another message under the identifier was handed back, and the
            // adapter asks for the end of the exchange.
            if slot.belief == Belief::AwaitPubrel && !shadow.published_here(*raw_pid) {
                out.push(Action::Replace { pid: *raw_pid });
                out.push(Action::ReplaceShort { pid: *raw_pid });
            }
        }
    }
    out.push(Action::Reconnect);
    if shadow.wake_owed() {
        out.push(Action::Wake);
    }
    if shadow.continuation.is_some() {
        out.push(Action::Continue);
    }
    for raw_pid in PIDS {
        let Some(slot) = shadow.slots.get(&raw_pid) else {
            continue;
        };
        let live = match slot.belief {
            Belief::AdmissionPending { op } | Belief::ReleasePending { op } => Some(op),
            Belief::ReleaseFenced { op } => {
                out.push(Action::Deadline { op });
                None
            }
            Belief::AnswerHeld { .. } | Belief::AwaitPubrel | Belief::ReleaseRequested => None,
        };
        if let Some(op) = live {
            for outcome in answers(shadow.ops[op].kind, false) {
                out.push(Action::Result {
                    op,
                    effect: EffectChoice::Persist,
                    outcome,
                });
            }
            if shadow.ops[op].deadline.is_some() {
                out.push(Action::Deadline { op });
            }
            if !shadow.ops[op].resolutions.is_empty() {
                out.push(Action::Result {
                    op,
                    effect: EffectChoice::Latest,
                    outcome: OutcomeChoice::Committed,
                });
            }
        }
    }
    out
}

/// The outcomes a store reports for a command of `kind`; `all` adds the
/// ones the probes alone use.
fn answers(kind: OpKind, all: bool) -> Vec<OutcomeChoice> {
    let mut out = vec![OutcomeChoice::Committed];
    match kind {
        OpKind::Admit => out.push(OutcomeChoice::RejectedCapacity),
        OpKind::Release => out.push(OutcomeChoice::RejectedFenced),
    }
    out.push(OutcomeChoice::Unknown);
    if all {
        out.push(OutcomeChoice::CommittedOtherFacts);
        if kind == OpKind::Release {
            out.push(OutcomeChoice::RejectedPrecondition);
        }
        out.push(OutcomeChoice::Retired);
    }
    out
}

/// The probes from a pre-state; `true` marks the ones run at several
/// fillings of the box.
fn probes(world: &World) -> Vec<(Action, bool)> {
    let shadow = &world.shadow;
    let mut out = Vec::new();
    if let Some(op) = shadow.owed_answer {
        for outcome in answers(shadow.ops[op].kind, true) {
            out.push((
                Action::Result {
                    op,
                    effect: EffectChoice::Persist,
                    outcome,
                },
                true,
            ));
        }
        return out;
    }
    if shadow.answered_on_accept && shadow.control.is_some() {
        return out;
    }
    if shadow.conn.is_some() {
        for raw_pid in PIDS {
            out.push((
                Action::Publish {
                    pid: raw_pid,
                    big: false,
                },
                true,
            ));
            if !shadow.slots.contains_key(&raw_pid) {
                out.push((
                    Action::Publish {
                        pid: raw_pid,
                        big: true,
                    },
                    false,
                ));
            } else {
                out.push((Action::PublishAnother { pid: raw_pid }, true));
            }
            out.push((Action::Replace { pid: raw_pid }, true));
            out.push((Action::Pubrel { pid: raw_pid }, true));
        }
    }
    // The adapter asks for the wake while one is owed, and receipt
    // maintenance asks with the same input at any time: while the
    // continuation is outstanding the ask is coalesced, and with nothing
    // selected it does nothing (both mandatory coverage). Before the first
    // operation the same input would register receipts, which no S0
    // profile does. The continuation the wake draws is stepped whatever it
    // then selects.
    if !shadow.ops.is_empty() || shadow.wake_owed() || shadow.continuation.is_some() {
        out.push((Action::Wake, true));
    }
    if shadow.continuation.is_some() {
        out.push((Action::Continue, true));
    }
    for (op, record) in shadow.ops.iter().enumerate() {
        let mut effects = vec![EffectChoice::Persist];
        if !record.resolutions.is_empty() {
            effects.push(EffectChoice::Latest);
        }
        if shadow.ops.len() > 1 {
            effects.push(EffectChoice::Foreign);
        }
        for effect in effects {
            for outcome in answers(record.kind, true) {
                let primary = effect == EffectChoice::Persist
                    && !matches!(
                        outcome,
                        OutcomeChoice::CommittedOtherFacts
                            | OutcomeChoice::RejectedPrecondition
                            | OutcomeChoice::Retired
                    );
                out.push((
                    Action::Result {
                        op,
                        effect,
                        outcome,
                    },
                    primary,
                ));
            }
        }
    }
    out
}

/// Whether the store of `profile` never produces `action`.
fn excluded(profile: &Profile, action: &Action) -> bool {
    BACKINGS.iter().any(|(_, backing)| match backing {
        Backing::ProfileExclusion { applies, .. } => {
            applies(profile)
                && matches!(
                    action,
                    Action::Result {
                        outcome: OutcomeChoice::Retired,
                        ..
                    }
                )
        }
        _ => false,
    })
}

/// Explores `profile` to `depth` actions and checks every probe.
pub fn explore(registry: &Registry, profile: Profile, depth: usize, report: &mut Report) {
    let mut seen: HashSet<String> = HashSet::new();
    let start = World::new(profile);
    seen.insert(signature(&start));
    drop(start);
    let mut frontier: Vec<Vec<Action>> = vec![Vec::new()];
    let mut states = 0;
    for level in 0..=depth {
        let mut next = Vec::new();
        for trace in &frontier {
            let Some(world) = replay(profile, trace) else {
                continue;
            };
            states += 1;
            check_state(&world, trace, report);
            let sig = signature(&world);
            for (probe, fanned) in probes(&world) {
                if excluded(&profile, &probe) {
                    report.excluded += 1;
                    continue;
                }
                let free = profile.box_slots;
                let inbound = derive(registry, &world, &probe, free).map(|derived| derived.demand);
                let companion = registry.companion.as_deref().and_then(|companion| {
                    super::continuation::derive(companion, &world, &probe, free)
                        .map(|point| point.demand)
                });
                let Some(demand) = inbound.into_iter().chain(companion).max() else {
                    continue;
                };
                let mut fills = vec![0];
                if fanned {
                    for room in [0, demand.saturating_sub(1), demand] {
                        let fill = free.saturating_sub(room);
                        if !fills.contains(&fill) {
                            fills.push(fill);
                        }
                    }
                }
                for fill in fills {
                    run_probe(registry, profile, trace, &sig, &probe, fill, report);
                }
            }
            if level < depth {
                for action in successors(&world) {
                    let mut child = trace.clone();
                    child.push(action);
                    if let Some(world) = replay(profile, &child)
                        && seen.insert(signature(&world))
                    {
                        next.push(child);
                    }
                }
            }
        }
        frontier = next;
    }
    *report.states.entry(profile.name).or_default() += states;
}

/// The checks of a reached state: the shadow agrees with the stored data,
/// and every state invariant backing an UNREACHABLE row holds.
fn check_state(world: &World, trace: &[Action], report: &mut Report) {
    report.state_checks += 1;
    for raw_pid in PIDS {
        let stored = world.owner.raw_exchange(PRODUCER, pid(raw_pid));
        if let Some(detail) = divergence(&world.shadow, raw_pid, stored.as_ref()) {
            report.record(Finding {
                rule: "shadow".into(),
                kind: Kind::ShadowDivergence,
                cause: Cause::Unclassified,
                profile: world.profile.name,
                trace: trace.to_vec(),
                probe: None,
                fill: 0,
                point: String::new(),
                variant: detail.clone(),
                detail,
            });
        }
    }
    // The shadow's release continuation agrees with what the owner owes.
    if world.owner.release_wake_owed() != world.shadow.wake_owed() {
        let detail = format!(
            "the shadow believes a wake {} owed, the owner {}",
            if world.shadow.wake_owed() {
                "is"
            } else {
                "is not"
            },
            if world.owner.release_wake_owed() {
                "owes one"
            } else {
                "owes none"
            }
        );
        report.record(Finding {
            rule: "shadow".into(),
            kind: Kind::ShadowDivergence,
            cause: Cause::Unclassified,
            profile: world.profile.name,
            trace: trace.to_vec(),
            probe: None,
            fill: 0,
            point: String::new(),
            variant: detail.clone(),
            detail,
        });
    }
    for (rule, backing) in BACKINGS {
        if let Backing::StateInvariant { check, .. } = backing
            && let Err(detail) = check(world)
        {
            report.record(Finding {
                rule: (*rule).into(),
                kind: Kind::BackingViolated,
                cause: Cause::Unclassified,
                profile: world.profile.name,
                trace: trace.to_vec(),
                probe: None,
                fill: 0,
                point: String::new(),
                variant: detail.clone(),
                detail,
            });
        }
    }
}

/// Replays `trace`, leaves `fill` filler effects in the box, steps `probe`
/// and compares the owner with the row of its guard point.
#[allow(clippy::too_many_arguments)]
pub fn run_probe(
    registry: &Registry,
    profile: Profile,
    trace: &[Action],
    sig: &str,
    probe: &Action,
    fill: usize,
    report: &mut Report,
) {
    let Some(mut world) = replay(profile, trace) else {
        return;
    };
    world.fill(fill);
    let free = world.owner.outbox().free_slots();
    let companion = registry.companion.as_deref().and_then(|companion| {
        super::continuation::derive(companion, &world, probe, free).map(|point| (companion, point))
    });
    let Some(derived) = derive(registry, &world, probe, free) else {
        if let Some((companion, point)) = companion {
            run_continuation_probe(
                companion, profile, trace, sig, probe, fill, &mut world, &point, report,
            );
        }
        return;
    };
    if let Some((companion, point)) = companion {
        // The same step is an event of both machines: check the
        // continuation's row on a world of its own.
        if let Some(mut twin) = replay(profile, trace) {
            twin.fill(fill);
            run_continuation_probe(
                companion, profile, trace, sig, probe, fill, &mut twin, &point, report,
            );
        }
    }
    let context = variant_context(&world, probe, fill);
    let cause = cause(&derived, probe);
    let finding = |rule: &str, kind: Kind, point: String, detail: String| Finding {
        rule: rule.into(),
        kind,
        cause,
        profile: profile.name,
        trace: trace.to_vec(),
        probe: Some(*probe),
        fill,
        point,
        variant: format!("{detail} | {context}"),
        detail,
    };
    let state = match &derived.class {
        Class::Modelled(name) => *name,
        Class::Unmodelled(name) => {
            let key = format!("{} x {}", name, derived.event);
            report.record(finding(
                &format!("{}.{}", registry.machine, key),
                Kind::UnmodelledState,
                key,
                "the exchange's stored state has no state class".into(),
            ));
            return;
        }
    };
    for (rule, backing) in BACKINGS {
        if let Backing::GuardContradiction { excludes, .. } = backing
            && excludes(&derived)
        {
            report.record(finding(
                rule,
                Kind::BackingViolated,
                point_key(state, derived.event, &derived.point),
                "the deriver produced a point the catalogue excludes".into(),
            ));
        }
    }
    // A PUBLISH the pending control result holds back is handed back
    // intact; once the result is in, the input handed back passes the gate.
    let gated = derived.facts.get("publish_gate") == Some("held") && world.shadow.control.is_some();
    let Some((stepped, returned)) = judge(
        registry, profile, trace, sig, probe, fill, &mut world, &derived, state, None, report,
    ) else {
        return;
    };
    if !gated {
        return;
    }
    // Handed back to wait for the result, not for a capacity: only that
    // deferral is the gate's.
    let StepOutcome::NeedCapacity { input, need, .. } = stepped.outcome else {
        return;
    };
    if need.resource != Resource::ResultSlots || need.wake != WakeCondition::ResultDelivered {
        return;
    }
    if returned == Some(true) && stepped.effects.is_empty() {
        report.held_deferred += 1;
    }
    let mut after = trace.to_vec();
    after.push(Action::ControlResult);
    // The result is delivered with the box emptied, its answer taking a
    // place; the retry runs at the same filling as the probe.
    world.drain();
    let answered = world.act(&Action::ControlResult).map(|done| done.outcome);
    if !matches!(answered, Some(StepOutcome::Applied { .. })) {
        let detail = format!("the control result is not applied: {answered:?}");
        report.record(Finding {
            rule: "control".into(),
            kind: Kind::Disposition,
            cause: Cause::Unclassified,
            profile: profile.name,
            trace: after,
            probe: None,
            fill,
            point: String::new(),
            variant: detail.clone(),
            detail,
        });
        return;
    }
    world.drain();
    world.fill(fill);
    let free = world.owner.outbox().free_slots();
    let Some(retried) = derive(registry, &world, probe, free) else {
        return;
    };
    let (Class::Modelled(state), Some("open" | "another_message")) =
        (retried.class.clone(), retried.facts.get("publish_gate"))
    else {
        let detail = format!(
            "the retry after the control result is at {} with publish_gate {:?}",
            retried.class,
            retried.facts.get("publish_gate")
        );
        report.record(Finding {
            rule: "control".into(),
            kind: Kind::Disposition,
            cause: Cause::Unclassified,
            profile: profile.name,
            trace: after,
            probe: Some(*probe),
            fill,
            point: String::new(),
            variant: detail.clone(),
            detail,
        });
        return;
    };
    let sig = signature(&world);
    if let Some((stepped, _)) = judge(
        registry,
        profile,
        &after,
        &sig,
        probe,
        fill,
        &mut world,
        &retried,
        state,
        Some(input),
        report,
    ) && matches!(stepped.outcome, StepOutcome::Applied { .. })
    {
        report.retry_passed += 1;
    }
}

/// Selects the row of `derived` (`state` its class), records its coverage,
/// steps `probe` on `world`, or `input` when it is the retry of an input
/// handed back, and compares the owner with the row. Returns the step and
/// whether an input handed back is the one given.
#[allow(clippy::too_many_arguments)]
fn judge(
    registry: &Registry,
    profile: Profile,
    trace: &[Action],
    sig: &str,
    probe: &Action,
    fill: usize,
    world: &mut World,
    derived: &Derived,
    state: &'static str,
    input: Option<Input>,
    report: &mut Report,
) -> Option<(super::world::Stepped, Option<bool>)> {
    let retry = input.is_some();
    let context = variant_context(world, probe, fill);
    let cause = cause(derived, probe);
    let finding = |rule: &str, kind: Kind, point: String, detail: String| {
        let detail = if retry {
            format!("retry of the PUBLISH handed back, after the control result: {detail}")
        } else {
            detail
        };
        Finding {
            rule: rule.into(),
            kind,
            cause,
            profile: profile.name,
            trace: trace.to_vec(),
            probe: Some(*probe),
            fill,
            point,
            variant: format!("{detail} | {context}"),
            detail,
        }
    };
    let key = point_key(state, derived.event, &derived.point);
    let index = match registry.select(state, derived.event, &derived.point) {
        Ok(index) => index,
        Err(detail) => {
            report.record(finding("selection", Kind::Disposition, key, detail));
            return None;
        }
    };
    let rule = &registry.rules[index];
    report.transitions += 1;
    let coverage = report.coverage.entry(key.clone()).or_default();
    coverage.rule.clone_from(&rule.id);
    coverage.disposition.clone_from(&rule.disposition);
    coverage.steps += 1;
    coverage.max_demand = coverage.max_demand.max(derived.demand);
    coverage.states.insert(sig.to_owned());
    let witness = finding(&rule.id, Kind::Disposition, key.clone(), String::new());
    if coverage
        .witness
        .as_ref()
        .is_none_or(|old| (witness.trace.len(), witness.fill) < (old.trace.len(), old.fill))
    {
        coverage.witness = Some(witness);
    }
    let shadow_before = world.shadow.clone();
    let pre_raw = world.owner.raw_exchange(PRODUCER, pid(derived.pid));
    let revision = world.owner.revision();
    let (expected, stepped) = match input {
        Some(input) => (world.copy_input(&input), world.step(input)),
        None => (world.input(probe), world.act(probe)?),
    };
    let absorbed = world.owner.last_step_absorbed();
    let returned_input_matches = match &stepped.outcome {
        StepOutcome::NeedCapacity { input, .. } | StepOutcome::Exhausted { input, .. } => {
            Some(expected.as_ref() == Some(input))
        }
        _ => None,
    };
    let post_raw = world.owner.raw_exchange(PRODUCER, pid(derived.pid));
    let attributed: Attributed = attribute(
        &shadow_before,
        derived.bystander,
        derived.pid,
        &stepped.effects,
    );
    let observation = Observation {
        stepped: &stepped,
        absorbed,
        revision_moved: world.owner.revision() != revision,
        returned_input_matches,
        pre_raw,
        post_raw,
        post_class: None,
        attributed: &attributed,
    };
    if rule.disposition == "UNREACHABLE" {
        report.record(finding(
            &rule.id,
            Kind::UnreachableReached,
            key.clone(),
            format!(
                "the owner did {}; the exchange is then {}",
                super::check::observed(
                    &stepped,
                    absorbed,
                    attributed.addressed.contains(&"CloseConnection")
                ),
                class_of(post_raw.as_ref())
            ),
        ));
        return Some((stepped, returned_input_matches));
    }
    for (kind, detail) in compare(rule, &observation) {
        report.record(finding(&rule.id, kind, key.clone(), detail));
    }
    Some((stepped, returned_input_matches))
}

/// The context that tells occurrences of one finding apart: the shape of
/// the probe, whether the producer has a connection, whether another
/// exchange holds its answer, and whether the box was filled.
fn variant_context(world: &World, probe: &Action, fill: usize) -> String {
    let shape = match probe {
        Action::Publish { big, .. } => format!("PUBLISH{}", if *big { " oversized" } else { "" }),
        Action::PublishAnother { .. } => "PUBLISH of another message".into(),
        Action::Replace { .. } => "ReplaceExchange".into(),
        Action::Pubrel { .. } => "PUBREL".into(),
        Action::Result {
            effect, outcome, ..
        } => format!("result {effect:?} {outcome:?}"),
        other => format!("{other}"),
    };
    let held = PIDS.iter().any(|other| {
        matches!(
            world
                .owner
                .raw_exchange(PRODUCER, pid(*other))
                .map(|r| r.state),
            Some(RawExchangeState::AnswerHeld { .. })
        )
    });
    format!(
        "{shape}; connected {}; a held answer {}; box filled {}",
        world.shadow.conn.is_some(),
        held,
        fill > 0
    )
}

/// Steps `probe` on `world` (its box filled) and compares the owner with
/// the row of the machine `release_continuation` at `point`.
#[allow(clippy::too_many_arguments)]
fn run_continuation_probe(
    registry: &Registry,
    profile: Profile,
    trace: &[Action],
    sig: &str,
    probe: &Action,
    fill: usize,
    world: &mut World,
    point: &super::continuation::Point,
    report: &mut Report,
) {
    let context = variant_context(world, probe, fill);
    let key = point_key(point.state, point.event, &point.point);
    let finding = |rule: &str, kind: Kind, detail: String| Finding {
        rule: rule.into(),
        kind,
        cause: Cause::Unclassified,
        profile: profile.name,
        trace: trace.to_vec(),
        probe: Some(*probe),
        fill,
        point: key.clone(),
        variant: format!("{detail} | {context}"),
        detail,
    };
    let index = match registry.select(point.state, point.event, &point.point) {
        Ok(index) => index,
        Err(detail) => {
            report.record(finding("selection", Kind::Disposition, detail));
            return;
        }
    };
    let rule = &registry.rules[index];
    report.transitions += 1;
    if let Some(mandatory) = MANDATORY_ROWS.iter().find(|row| **row == rule.id) {
        report
            .mandatory
            .entry(profile.name)
            .or_default()
            .insert(mandatory);
    }
    let coverage = report.coverage.entry(key.clone()).or_default();
    coverage.rule.clone_from(&rule.id);
    coverage.disposition.clone_from(&rule.disposition);
    coverage.steps += 1;
    coverage.max_demand = coverage.max_demand.max(point.demand);
    coverage.states.insert(sig.to_owned());
    let witness = finding(&rule.id, Kind::Disposition, String::new());
    if coverage
        .witness
        .as_ref()
        .is_none_or(|old| (witness.trace.len(), witness.fill) < (old.trace.len(), old.fill))
    {
        coverage.witness = Some(witness);
    }
    let shadow_before = world.shadow.clone();
    let revision = world.owner.revision();
    let expected = world.input(probe);
    let Some(stepped) = world.act(probe) else {
        return;
    };
    let absorbed = world.owner.last_step_absorbed();
    let returned_input_matches = match &stepped.outcome {
        StepOutcome::NeedCapacity { input, .. } | StepOutcome::Exhausted { input, .. } => {
            Some(expected.as_ref() == Some(input))
        }
        _ => None,
    };
    let attributed = super::continuation::attribute(&shadow_before, point, &stepped.effects);
    let observation = Observation {
        stepped: &stepped,
        absorbed,
        revision_moved: world.owner.revision() != revision,
        returned_input_matches,
        pre_raw: None,
        post_raw: None,
        post_class: Some(super::continuation::state(&world.shadow)),
        attributed: &attributed,
    };
    if rule.disposition == "UNREACHABLE" {
        report.record(finding(
            &rule.id,
            Kind::UnreachableReached,
            format!(
                "the owner did {}",
                super::check::observed(&stepped, absorbed, false)
            ),
        ));
        return;
    }
    for (kind, detail) in compare(rule, &observation) {
        report.record(finding(&rule.id, kind, detail));
    }
}
