//! The mechanical check of the P1 registry, machine `inbound_qos2`, against
//! the real owner (stage 1).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Instant;

use mqttiumd_lab::registry_check::check::Kind;
use mqttiumd_lab::registry_check::explore::Report;
use mqttiumd_lab::registry_check::gaps::{Cause, KNOWN_GAPS};
use mqttiumd_lab::registry_check::registry::Registry;
use mqttiumd_lab::registry_check::world::{Action, EffectChoice, OutcomeChoice};
use mqttiumd_lab::registry_check::{DEPTH, MACHINE, load, run};

fn contracts() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts/v1")
}

fn registry() -> Registry {
    load(&contracts(), MACHINE).expect("the registry loads")
}

/// A readable summary of a report.
fn summary(registry: &Registry, report: &Report) -> String {
    let mut out = machine_summary(registry, report);
    if let Some(companion) = registry.companion.as_deref() {
        out.push_str(&format!("machine {}:\n", companion.machine));
        out.push_str(&machine_summary(companion, report));
    }
    out.push_str(&format!(
        "mandatory: {} PUBLISHes held by a pending control result handed back intact, \
         {} retried after its result and applied\n",
        report.held_deferred, report.retry_passed
    ));
    out.push_str(&format!("findings ({}):\n", report.groups.len()));
    for ((rule, kind, cause), group) in &report.groups {
        out.push_str(&format!("- {rule} / {kind} / {cause:?} x{}\n", group.count));
        for (variant, (count, example)) in &group.variants {
            out.push_str(&format!(
                "  * x{count} {variant}\n    at {}\n    {}\n",
                example.point,
                example.reproducer().replace('\n', "\n    ")
            ));
        }
    }
    out
}

/// The coverage of one machine's guard points.
fn machine_summary(registry: &Registry, report: &Report) -> String {
    let points = registry.points().expect("structurally complete");
    let unreachable = points
        .iter()
        .filter(|(_, _, _, rule)| registry.rules[*rule].disposition == "UNREACHABLE")
        .count();
    let mut out = format!(
        "{} rules, {} guard points ({} UNREACHABLE); states {:?}; {} transitions checked; \
         {} probes excluded by profile; {} state checks\n",
        registry.rules.len(),
        points.len(),
        unreachable,
        report.states,
        report.transitions,
        report.excluded,
        report.state_checks
    );
    let mut never = Vec::new();
    for (state, event, point, rule) in &points {
        let key = mqttiumd_lab::registry_check::registry::point_key(state, event, point);
        let rule = &registry.rules[*rule];
        match report.coverage.get(&key) {
            Some(coverage) => out.push_str(&format!(
                "  {key} -> {} : {} steps from {} pre-states\n",
                rule.id,
                coverage.steps,
                coverage.states.len()
            )),
            None => {
                let value = |name: &str| {
                    point
                        .iter()
                        .find(|(dimension, _)| dimension == name)
                        .map(|(_, value)| value.as_str())
                };
                let twin: Vec<(String, String)> = point
                    .iter()
                    .map(|(d, v)| {
                        if d == "effect_capacity" {
                            (d.clone(), "sufficient".to_owned())
                        } else {
                            (d.clone(), v.clone())
                        }
                    })
                    .collect();
                let twin = mqttiumd_lab::registry_check::registry::point_key(state, event, &twin);
                let why = if rule.disposition == "UNREACHABLE" {
                    "UNREACHABLE row"
                } else if value("refusal") == Some("fenced")
                    && value("outcome") != Some("rejected_certain")
                {
                    "refusal qualifies only a refusal"
                } else if state == "Absent" && value("connection") == Some("resumed") {
                    "no exchange, so no earlier PUBLISH: connection is same"
                } else if value("outcome") == Some("retired") {
                    "S0 store reports no RetiredOutcomeUnavailable"
                } else if value("effect_capacity") == Some("insufficient")
                    && report
                        .coverage
                        .get(&twin)
                        .is_some_and(|twin| twin.max_demand == 0)
                {
                    "the transition publishes nothing: no filling makes room short"
                } else {
                    "UNEXERCISED"
                };
                never.push((why, format!("{key} -> {} ({})", rule.id, rule.disposition)));
            }
        }
    }
    never.sort();
    out.push_str(&format!("never reached ({}):\n", never.len()));
    for (why, line) in never {
        out.push_str(&format!("  [{why}] {line}\n"));
    }
    out
}

#[test]
fn the_registry_agrees_with_the_owner_but_for_the_known_gaps() {
    let registry = registry();
    let started = Instant::now();
    // A deeper on-demand run: MQTTIUMD_REGISTRY_DEPTH=<actions>.
    let depth = std::env::var("MQTTIUMD_REGISTRY_DEPTH")
        .ok()
        .and_then(|depth| depth.parse().ok())
        .unwrap_or(DEPTH);
    let report = run(&registry, depth);
    let elapsed = started.elapsed();
    println!("{}", summary(&registry, &report));
    println!("explored in {elapsed:?}");
    let found = report.keys();
    let known: BTreeSet<(String, Kind, Cause)> = KNOWN_GAPS
        .iter()
        .filter(|gap| gap.expected_at(depth))
        .map(|gap| (gap.rule.to_owned(), gap.kind, gap.cause))
        .collect();
    let new: Vec<_> = found.difference(&known).collect();
    let gone: Vec<_> = known.difference(&found).collect();
    assert!(new.is_empty(), "unlisted disagreements: {new:?}");
    assert!(
        gone.is_empty(),
        "listed gaps that no longer disagree: {gone:?}"
    );
}

#[test]
fn every_unreachable_row_has_an_executable_backing_and_no_other_row_has_one() {
    use mqttiumd_lab::registry_check::unreachable::BACKINGS;
    let registry = registry();
    let unreachable: BTreeSet<&str> = registry
        .rules
        .iter()
        .filter(|rule| rule.disposition == "UNREACHABLE")
        .map(|rule| rule.id.as_str())
        .collect();
    let backed: BTreeSet<&str> = BACKINGS.iter().map(|(id, _)| *id).collect();
    assert_eq!(unreachable, backed);
    assert_eq!(backed.len(), BACKINGS.len(), "one backing per row");
}

#[test]
fn every_stage_one_profile_is_an_s0_profile() {
    use mqttiumd_lab::registry_check::world::PROFILES;
    // The profile exclusions of the retired rows hold only where the store
    // retires nothing.
    assert!(PROFILES.iter().all(|profile| !profile.receipts));
}

#[test]
fn a_slot_without_an_exchange_makes_every_result_stale() {
    use mqttiumd_lab::registry_check::check::{derive, identity};
    use mqttiumd_lab::registry_check::explore::replay;
    use mqttiumd_lab::registry_check::world::PROFILES;
    let registry = registry();
    // The admission of PID 1 is refused, then its release would be: the
    // slot is empty again, and the results of the ended operation are
    // stale whatever they report.
    let trace = [
        Action::Publish { pid: 1, big: false },
        Action::Result {
            op: 0,
            effect: EffectChoice::Persist,
            outcome: OutcomeChoice::RejectedCapacity,
        },
    ];
    let world = replay(PROFILES[0], &trace).expect("applied");
    assert!(world.shadow.slots.is_empty());
    assert_eq!(identity(&world.shadow, 0), "stale");
    for outcome in [
        OutcomeChoice::Committed,
        OutcomeChoice::RejectedCapacity,
        OutcomeChoice::Unknown,
    ] {
        let probe = Action::Result {
            op: 0,
            effect: EffectChoice::Persist,
            outcome,
        };
        let derived = derive(&registry, &world, &probe, 6).expect("an event of the machine");
        assert!(
            derived
                .point
                .contains(&("identity".to_owned(), "stale".to_owned()))
        );
    }
}

#[test]
fn the_release_invariant_fires_when_violated() {
    use mqttiumd_lab::registry_check::explore::replay;
    use mqttiumd_lab::registry_check::unreachable::no_release_before_pubrel;
    use mqttiumd_lab::registry_check::world::PROFILES;
    // PID 1 awaits its PUBREL; a shadow that wrongly records a release
    // command for its exchange must be refused.
    let trace = [
        Action::Publish { pid: 1, big: false },
        Action::Result {
            op: 0,
            effect: EffectChoice::Persist,
            outcome: OutcomeChoice::Committed,
        },
    ];
    let mut world = replay(PROFILES[0], &trace).expect("applied");
    assert_eq!(no_release_before_pubrel(&world), Ok(()));
    world
        .shadow
        .slots
        .get_mut(&1)
        .expect("PID 1")
        .releases
        .push(0);
    assert!(no_release_before_pubrel(&world).is_err());
}

#[test]
fn the_checker_reports_the_reverted_repair_of_the_fenced_release() {
    // The repair that made a fenced release arm a deadline instead of
    // persisting a new preparation at once (the row required Persist),
    // reverted in a copy of the registry held in memory: the checker must
    // report what the repaired row does not, with a reproducer.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    const ROW: &str = "inbound_qos2.release_pending.rejected.prepare_again";
    let details = |registry: &Registry| {
        let mut report = Report::default();
        explore(registry, PROFILES[0], 3, &mut report);
        report
    };
    let repaired = details(&registry());
    let mut reverted = registry();
    let rule = reverted
        .rules
        .iter_mut()
        .find(|rule| rule.id == ROW)
        .expect("the row");
    rule.required = vec!["Persist".into()];
    rule.forbidden = vec!["EmitPubcomp".into(), "EmitPubcompNotFound".into()];
    let report = details(&reverted);
    let groups = |report: &Report| -> Vec<mqttiumd_lab::registry_check::explore::Group> {
        report
            .groups
            .iter()
            .filter(|((rule, kind, _), _)| rule == ROW && *kind == Kind::RequiredEffectMissing)
            .map(|(_, group)| group.clone())
            .collect()
    };
    let before: BTreeSet<String> = groups(&repaired)
        .iter()
        .flat_map(|group| group.variants.keys().cloned())
        .collect();
    let reported = groups(&report);
    assert!(!reported.is_empty(), "the reverted row is reported");
    let (_, example) = reported
        .iter()
        .flat_map(|group| group.variants.iter())
        .find(|(variant, _)| {
            variant.starts_with("Persist missing") && !before.contains(variant.as_str())
        })
        .map(|(_, example)| example)
        .expect("a disagreement the repaired row does not have");
    println!("{}\n{}", example.detail, example.reproducer());
    assert_eq!(
        example.trace,
        [
            Action::Publish { pid: 1, big: false },
            Action::Result {
                op: 0,
                effect: EffectChoice::Persist,
                outcome: OutcomeChoice::Committed,
            },
            Action::Pubrel { pid: 1 },
        ]
    );
}

#[test]
fn the_gate_refuses_a_planted_required_effect() {
    // A wrong required effect planted in a row that agrees with the owner:
    // the checker reports it under a key no known gap lists.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    const ROW: &str = "inbound_qos2.await_pubrel.pubrel.release";
    let mut planted = registry();
    planted
        .rules
        .iter_mut()
        .find(|rule| rule.id == ROW)
        .expect("the row")
        .required
        .push("EmitPubcomp".into());
    let mut report = Report::default();
    explore(&planted, PROFILES[0], 2, &mut report);
    let (_, group) = report
        .groups
        .iter()
        .find(|((rule, kind, _), _)| rule == ROW && *kind == Kind::RequiredEffectMissing)
        .expect("the planted effect is reported");
    println!("{}\n{}", group.example.detail, group.example.reproducer());
    assert!(group.example.detail.starts_with("EmitPubcomp missing"));
    assert!(
        !KNOWN_GAPS
            .iter()
            .any(|gap| gap.rule == ROW && gap.kind == Kind::RequiredEffectMissing)
    );
}

#[test]
fn the_requested_release_and_its_continuation_are_checked_on_both_sides_of_their_capacity() {
    // Record 0074 joins the checked perimeter: the PUBREL consumed into a
    // requested release, the wake asked, and the attempt of the shared
    // continuation, each stepped with room and one place short of it.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    let registry = registry();
    let mut report = Report::default();
    explore(&registry, PROFILES[0], DEPTH, &mut report);
    let exercised: BTreeSet<&str> = report
        .coverage
        .values()
        .map(|coverage| coverage.rule.as_str())
        .collect();
    for rule in [
        "inbound_qos2.await_pubrel.pubrel.release",
        "inbound_qos2.await_pubrel.pubrel.request",
        "inbound_qos2.answer_held_resent.pubrel.release",
        "inbound_qos2.answer_held_resent.pubrel.request",
        "inbound_qos2.release_requested.pubrel.repeat",
        "inbound_qos2.release_requested.publish.close",
        "inbound_qos2.release_requested.publish.defer",
        "inbound_qos2.release_requested.wake.submit",
        "inbound_qos2.release_requested.wake.defer",
        "release_continuation.idle.asked.draw",
        "release_continuation.idle.asked.draw_defer",
        "release_continuation.outstanding.continuation.requested",
        "release_continuation.outstanding.continuation.defer",
        "release_continuation.outstanding.asked.coalesced",
        "release_continuation.idle.asked.nothing",
    ] {
        assert!(exercised.contains(rule), "{rule} is never stepped");
    }
    assert!(report.groups.is_empty(), "{:?}", report.keys());
}

#[test]
fn the_checker_reports_a_pubrel_short_of_capacity_handed_back() {
    // The row record 0074 replaced, planted back in a copy of the registry
    // held in memory: a PUBREL short of room handed back with nothing
    // changed. The owner consumes it into a requested release: the
    // checker must report the row.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    const ROW: &str = "inbound_qos2.await_pubrel.pubrel.request";
    let mut planted = registry();
    let rule = planted
        .rules
        .iter_mut()
        .find(|rule| rule.id == ROW)
        .expect("the row");
    rule.disposition = "DEFER".into();
    rule.next_state_class = "AwaitPubrel".into();
    let mut report = Report::default();
    explore(&planted, PROFILES[0], 3, &mut report);
    let (_, group) = report
        .groups
        .iter()
        .find(|((rule, kind, _), _)| rule == ROW && *kind == Kind::Disposition)
        .expect("the planted deferral is reported");
    println!("{}\n{}", group.example.detail, group.example.reproducer());
    assert!(
        group
            .example
            .detail
            .starts_with("row says DEFER, the owner did Applied")
    );
}

/// The comparison of one step of the release continuation's machine on
/// `world` with the effects `effects` in place of those the owner emitted.
fn continuation_verdict(
    registry: &Registry,
    shadow: &mqttiumd_lab::registry_check::shadow::Shadow,
    point: &mqttiumd_lab::registry_check::continuation::Point,
    world: &mqttiumd_lab::registry_check::world::World,
    stepped: &mqttiumd_lab::registry_check::world::Stepped,
) -> (String, Vec<(Kind, String)>) {
    use mqttiumd_lab::registry_check::check::{Observation, compare};
    use mqttiumd_lab::registry_check::continuation;
    let companion = registry.companion.as_deref().expect("the companion");
    let rule = &companion.rules[companion
        .select(point.state, point.event, &point.point)
        .expect("one row")];
    let attributed = continuation::attribute(shadow, point, &stepped.effects);
    let observation = Observation {
        stepped,
        absorbed: world.owner.last_step_absorbed(),
        revision_moved: false,
        returned_input_matches: None,
        pre_raw: None,
        post_raw: None,
        post_class: Some(continuation::state(&world.shadow)),
        attributed: &attributed,
    };
    (rule.id.clone(), compare(rule, &observation))
}

#[test]
fn the_checker_reports_a_second_copy_of_the_continuation_token() {
    // One continuation is outstanding at most (record 0074): the draw
    // emits exactly one `Continue`, and asking again while it is
    // outstanding emits none. The owner's own steps agree; the same steps
    // with a second copy of the drawn token, or a copy on the coalesced
    // ask, must be reported.
    use mqttiumd_core::contract::effects::Effect;
    use mqttiumd_lab::registry_check::continuation::derive;
    use mqttiumd_lab::registry_check::explore::replay;
    use mqttiumd_lab::registry_check::world::PROFILES;
    let registry = registry();
    let companion = registry.companion.as_deref().expect("the companion");
    let trace = [
        Action::Publish { pid: 1, big: false },
        Action::Result {
            op: 0,
            effect: EffectChoice::Persist,
            outcome: OutcomeChoice::Committed,
        },
        Action::PubrelShort { pid: 1 },
    ];
    let mut world = replay(PROFILES[0], &trace).expect("applied");
    world.drain();
    assert!(world.shadow.wake_owed(), "the release is requested");
    let free = world.owner.outbox().free_slots();
    let point = derive(companion, &world, &Action::Wake, free).expect("an event");
    let shadow = world.shadow.clone();
    let mut stepped = world.act(&Action::Wake).expect("applies");
    let (rule, verdict) = continuation_verdict(&registry, &shadow, &point, &world, &stepped);
    assert_eq!(rule, "release_continuation.idle.asked.draw");
    assert!(verdict.is_empty(), "{verdict:?}");
    let draw = stepped
        .effects
        .iter()
        .find(|(_, effect)| matches!(effect, Effect::Continue { .. }))
        .cloned()
        .expect("the draw");
    stepped.effects.push(draw.clone());
    let (_, verdict) = continuation_verdict(&registry, &shadow, &point, &world, &stepped);
    assert!(
        verdict
            .iter()
            .any(|(kind, detail)| *kind == Kind::UnattributedEffect && detail.contains("Continue")),
        "two copies of the token pass: {verdict:?}"
    );
    // Asked again while the continuation is outstanding.
    world.drain();
    let free = world.owner.outbox().free_slots();
    let point = derive(companion, &world, &Action::Wake, free).expect("an event");
    let shadow = world.shadow.clone();
    let mut stepped = world.act(&Action::Wake).expect("applies");
    let (rule, verdict) = continuation_verdict(&registry, &shadow, &point, &world, &stepped);
    assert_eq!(rule, "release_continuation.outstanding.asked.coalesced");
    assert!(verdict.is_empty(), "{verdict:?}");
    stepped.effects.push(draw);
    let (_, verdict) = continuation_verdict(&registry, &shadow, &point, &world, &stepped);
    assert!(
        verdict
            .iter()
            .any(|(kind, _)| *kind == Kind::ForbiddenEffectPresent),
        "a copy on the coalesced ask passes: {verdict:?}"
    );
}

#[test]
fn a_publish_held_by_a_pending_control_waits_intact_and_passes_once_it_is_answered() {
    // Record 0074, as amended: a pending control result holds every
    // PUBLISH back, handed back intact; once the result is in, the input
    // handed back passes the gate. Both observations are mandatory.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    let registry = registry();
    let mut report = Report::default();
    explore(&registry, PROFILES[0], 3, &mut report);
    assert!(report.groups.is_empty(), "{:?}", report.keys());
    assert!(report.held_deferred > 0, "no PUBLISH was held back");
    assert!(report.retry_passed > 0, "no retry passed the gate");
    let exercised: BTreeSet<&str> = report
        .coverage
        .values()
        .map(|coverage| coverage.rule.as_str())
        .collect();
    for rule in [
        "inbound_qos2.absent.publish.held",
        "inbound_qos2.admission_pending.publish.held",
        "inbound_qos2.await_pubrel.publish.held",
    ] {
        assert!(exercised.contains(rule), "{rule} is never stepped");
    }
    // A run that never makes them fails.
    let mut empty = Report::default();
    empty.require_mandatory();
    let missing: u64 = empty
        .groups
        .iter()
        .filter(|((_, kind, _), _)| *kind == Kind::MandatoryCoverage)
        .map(|(_, group)| group.count)
        .sum();
    assert_eq!(missing, 2 + 2 * PROFILES.len() as u64);
}

#[test]
fn the_checker_reports_a_held_gate_row_that_lets_the_publish_through() {
    // A broken held-gate row planted in a copy of the registry held in
    // memory: the PUBLISH admitted while a control result is pending. The
    // owner hands it back: the checker must report the row.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    const ROW: &str = "inbound_qos2.absent.publish.held";
    let mut planted = registry();
    let rule = planted
        .rules
        .iter_mut()
        .find(|rule| rule.id == ROW)
        .expect("the row");
    rule.disposition = "TRANSITION".into();
    rule.next_state_class = "AdmissionPending".into();
    rule.required = vec!["Persist".into()];
    rule.forbidden.clear();
    let mut report = Report::default();
    explore(&planted, PROFILES[0], 2, &mut report);
    let (_, group) = report
        .groups
        .iter()
        .find(|((rule, kind, _), _)| rule == ROW && *kind == Kind::Disposition)
        .expect("the planted row is reported");
    println!("{}\n{}", group.example.detail, group.example.reproducer());
    assert!(
        group
            .example
            .detail
            .starts_with("row says TRANSITION, the owner did NeedCapacity")
    );
    assert_eq!(group.example.trace, [Action::Subscribe]);
}

#[test]
fn an_identifier_used_again_is_checked_in_every_state_of_the_old_exchange() {
    // Record 0001, "An identifier used again": another message waits for the
    // end of the old exchange, which the adapter asks for, and a PUBREL of
    // another connection is not of an admission that is pending.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    let registry = registry();
    let mut report = Report::default();
    explore(&registry, PROFILES[0], DEPTH, &mut report);
    let exercised: BTreeSet<&str> = report
        .coverage
        .values()
        .map(|coverage| coverage.rule.as_str())
        .collect();
    for rule in [
        "inbound_qos2.admission_pending.publish.another_message",
        "inbound_qos2.await_pubrel.publish.another_message",
        "inbound_qos2.release_requested.publish.another_message",
        "inbound_qos2.release_pending.publish.another_message",
        "inbound_qos2.admission_pending.pubrel.close",
        "inbound_qos2.admission_pending.pubrel.not_found",
        "inbound_qos2.await_pubrel.replaced.release",
        "inbound_qos2.await_pubrel.replaced.request",
        "inbound_qos2.await_pubrel.replaced.same_connection",
    ] {
        assert!(exercised.contains(rule), "{rule} is never stepped");
    }
    assert!(report.groups.is_empty(), "{:?}", report.keys());
}

#[test]
fn the_checker_reports_another_message_taken_for_a_copy() {
    // The rule before record 0001 was amended, planted back in a copy of the
    // registry held in memory: PUBREC for whatever carries the identifier.
    use mqttiumd_lab::registry_check::explore::{Report, explore};
    use mqttiumd_lab::registry_check::world::PROFILES;
    const ROW: &str = "inbound_qos2.await_pubrel.publish.another_message";
    let mut planted = registry();
    let rule = planted
        .rules
        .iter_mut()
        .find(|rule| rule.id == ROW)
        .expect("the row");
    rule.disposition = "TRANSITION".into();
    rule.required = vec!["EmitPubrec".into()];
    rule.forbidden.clear();
    let mut report = Report::default();
    explore(&planted, PROFILES[0], 3, &mut report);
    let (_, group) = report
        .groups
        .iter()
        .find(|((rule, kind, _), _)| rule == ROW && *kind == Kind::RequiredEffectMissing)
        .expect("the planted row is reported");
    println!("{}\n{}", group.example.detail, group.example.reproducer());
    assert_eq!(group.example.probe, Some(Action::PublishAnother { pid: 1 }));
    assert!(group.example.trace.contains(&Action::Reconnect));
}
