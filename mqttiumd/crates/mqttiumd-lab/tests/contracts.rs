//! The example corpus is discriminating: valid documents are accepted and
//! each invalid document is refused for its declared reason, not for any
//! reason at all.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use mqttiumd_lab::diagnostic::code;
use mqttiumd_lab::manifest;
use mqttiumd_lab::workspace::Workspace;
use serde_json::Value;

const INDEX: &str = "contracts/examples/v1/index.json";

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn workspace() -> Workspace {
    Workspace::open(&root(), Path::new("contracts/v1")).expect("the contract directory opens")
}

fn index() -> Value {
    let bytes = fs::read(root().join(INDEX)).expect("the example index is readable");
    serde_json::from_slice(&bytes).expect("the example index is JSON")
}

#[test]
fn the_contract_directory_is_accepted() {
    for (path, report) in workspace().check_contracts() {
        assert!(
            report.is_accepted(),
            "{}: {:?}",
            path.display(),
            report.diagnostics
        );
    }
}

/// A PASS requires a complete registry: every guard point of every cell of
/// the P1 machines has exactly one rule. That a seed lists its holes
/// instead of hiding them stays covered by the toy seed of the corpus and
/// by `review_l0.rs`.
#[test]
fn the_p1_registry_is_complete_and_has_no_hole() {
    let path = Path::new("contracts/v1/p1.transitions.json");
    let bytes = fs::read(root().join(path)).expect("the registry is readable");
    let registry: Value = serde_json::from_slice(&bytes).expect("the registry is JSON");
    assert_eq!(registry["status"], "complete");
    let report = workspace().check_file(path);
    assert!(report.is_accepted(), "{:?}", report.diagnostics);
    assert!(report.notes.is_empty(), "{:?}", report.notes);
}

/// The same registry with one rule removed is refused, whichever rule it
/// is: completeness is checked, not declared.
#[test]
fn the_p1_registry_without_any_one_of_its_rules_has_a_hole() {
    let path = "contracts/v1/p1.transitions.json";
    let bytes = fs::read(root().join(path)).expect("the registry is readable");
    let registry: Value = serde_json::from_slice(&bytes).expect("the registry is JSON");
    let rules = registry["rules"].as_array().expect("rules");
    assert!(rules.len() >= 90);
    let workspace = workspace();
    for (index, rule) in rules.iter().enumerate() {
        let mut without = registry.clone();
        without["rules"]
            .as_array_mut()
            .expect("rules")
            .remove(index);
        let report = workspace.check_value(&without);
        assert!(
            report
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == code::REGISTRY_HOLE),
            "without {}: {:?}",
            rule["id"],
            report.diagnostics
        );
    }
}

#[test]
fn the_example_index_is_accepted() {
    let report = workspace().check_file(Path::new(INDEX));
    assert!(report.is_accepted(), "{:?}", report.diagnostics);
}

#[test]
fn every_valid_example_is_accepted() {
    let workspace = workspace();
    let index = index();
    let valid = index["valid"].as_array().expect("valid list");
    assert!(valid.len() >= 10);
    for file in valid {
        let file = file.as_str().expect("path");
        let report = workspace.check_file(Path::new(file));
        assert!(report.is_accepted(), "{file}: {:?}", report.diagnostics);
    }
}

#[test]
fn every_invalid_example_is_refused_for_its_declared_reason() {
    let workspace = workspace();
    let index = index();
    let invalid = index["invalid"].as_array().expect("invalid list");
    assert!(invalid.len() >= 60);
    for case in invalid {
        let file = case["file"].as_str().expect("path");
        let expected = case["code"].as_str().expect("code");
        let pointer = case["pointer"].as_str().expect("pointer");
        let report = workspace.check_file(Path::new(file));
        assert!(!report.is_accepted(), "{file} was accepted");
        for diagnostic in &report.diagnostics {
            assert_eq!(
                diagnostic.code, expected,
                "{file}: refused for another reason: {diagnostic}"
            );
        }
        assert!(
            report
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.pointer == pointer),
            "{file}: no diagnostic at {pointer:?}: {:?}",
            report.diagnostics
        );
    }
}

/// One misplaced member is one diagnostic: a reader that reports the same
/// mistake twice, or lets it cascade, spends the bounded report on noise.
#[test]
fn a_scenario_with_one_misplaced_step_gets_one_diagnostic() {
    let workspace = workspace();
    for name in [
        "scenario-deliver-while-crashed.json",
        "scenario-second-wait-on-a-holding-fault.json",
        "scenario-release-twice.json",
        "scenario-release-before-hold.json",
        "scenario-inspect-while-crashed.json",
    ] {
        let file = format!("contracts/examples/v1/invalid/{name}");
        let report = workspace.check_file(Path::new(&file));
        assert_eq!(
            report.diagnostics.len(),
            1,
            "{file}: {:?}",
            report.diagnostics
        );
    }
}

/// DEM-018: the three orders of QABS are scenarios of their own, each
/// with the injections that produce its order.
#[test]
fn the_qabs_scenarios_are_accepted_and_differ_by_their_injections() {
    let workspace = workspace();
    let mut actions = Vec::new();
    for letter in ["A", "B", "C"] {
        let file = format!("tests/scenarios/qabs/QABS-{letter}.json");
        let report = workspace.check_file(Path::new(&file));
        assert!(report.is_accepted(), "{file}: {:?}", report.diagnostics);
        let bytes = fs::read(root().join(&file)).expect("scenario");
        let scenario: Value = serde_json::from_slice(&bytes).expect("JSON");
        assert_eq!(scenario["id"], format!("QABS-{letter}"));
        let fence: Vec<String> = scenario["faults"]
            .as_array()
            .expect("faults")
            .iter()
            .filter(|fault| fault["point"] == "store.fence.transit")
            .map(|fault| fault["action"].as_str().expect("action").to_owned())
            .collect();
        actions.push(fence);
    }
    assert_eq!(
        actions,
        [
            vec!["hold_command"],
            vec!["hold_command"],
            vec!["refuse_fence"]
        ]
    );
}

#[test]
fn every_example_file_is_indexed_exactly_once() {
    let index = index();
    let mut indexed: Vec<String> = index["valid"]
        .as_array()
        .expect("valid list")
        .iter()
        .map(|file| file.as_str().expect("path").to_owned())
        .chain(
            index["invalid"]
                .as_array()
                .expect("invalid list")
                .iter()
                .map(|case| case["file"].as_str().expect("path").to_owned()),
        )
        .filter(|file| file.starts_with("contracts/examples/"))
        .collect();
    indexed.sort();
    let mut present = Vec::new();
    for directory in ["valid", "invalid"] {
        let relative = format!("contracts/examples/v1/{directory}");
        for entry in fs::read_dir(root().join(&relative)).expect("example directory") {
            let name = entry.expect("entry").file_name();
            present.push(format!("{relative}/{}", name.to_string_lossy()));
        }
    }
    present.sort();
    assert_eq!(indexed, present);
}

#[test]
fn the_corpus_exercises_every_code_it_can() {
    let index = index();
    let exercised: BTreeSet<&str> = index["invalid"]
        .as_array()
        .expect("invalid list")
        .iter()
        .map(|case| case["code"].as_str().expect("code"))
        .collect();
    // Tested where they are raised, because no static example can carry
    // them: a schema file that is not local, a decimal string that a lax
    // schema validator would let through, a reference cycle that the
    // acyclic format table already excludes, a 16 MiB document, and a
    // qualifying result, which names files and contracts by digest and is
    // built by `tests/qualifying.rs`.
    let elsewhere = [
        code::SCHEMA_NOT_LOCAL,
        code::U64_NOT_CANONICAL,
        code::REFERENCE_CYCLE,
        code::FILE_TOO_LARGE,
        code::RESULT_INCOMPLETE,
    ];
    for known in code::ALL {
        assert!(
            exercised.contains(known) || elsewhere.contains(&known),
            "no invalid example is refused with {known}"
        );
    }
    for used in exercised {
        assert!(code::ALL.contains(&used), "{used} is not a known code");
    }
}

#[test]
fn the_scenario_file_is_the_text_of_the_specification() {
    let chapter = fs::read_to_string(root().join("docs/spec/fr/chapitre-4.md")).expect("chapter 4");
    let scenario = fs::read_to_string(root().join("tests/scenarios/p1/P1-02.json")).expect("P1-02");
    assert!(
        chapter.contains(scenario.trim_end()),
        "P1-02.json drifted from DEM-017"
    );
}

#[test]
fn a_collected_manifest_satisfies_its_schema() {
    let manifest =
        manifest::collect(&root(), Path::new("contracts/v1")).expect("the manifest is collected");
    let report = workspace().check_value(&manifest);
    assert!(report.is_accepted(), "{:?}", report.diagnostics);
    let contracts = manifest["contracts"].as_array().expect("contracts");
    assert!(
        contracts
            .iter()
            .any(|file| file["path"] == "contracts/schema/v1/primitives.schema.json")
    );
    assert!(
        contracts
            .iter()
            .any(|file| file["path"] == "contracts/v1/p1.transitions.json")
    );
}

fn lab(arguments: &[&str]) -> Option<i32> {
    Command::new(env!("CARGO_BIN_EXE_mqttiumd-lab"))
        .args(arguments)
        .current_dir(root())
        .output()
        .expect("the bench runs")
        .status
        .code()
}

#[test]
fn exit_codes_follow_the_verdict_table() {
    let contracts = ["validate", "--contracts", "contracts/v1"];
    assert_eq!(
        lab(&[
            &contracts[..],
            &["--scenario", "tests/scenarios/p1/P1-02.json"]
        ]
        .concat()),
        Some(0)
    );
    assert_eq!(
        lab(&[
            &contracts[..],
            &[
                "--scenario",
                "contracts/examples/v1/invalid/scenario-u64-overflow.json"
            ]
        ]
        .concat()),
        Some(2)
    );
    assert_eq!(
        lab(&[
            &contracts[..],
            &["--scenario", "tests/scenarios/p1/absent.json"]
        ]
        .concat()),
        Some(2)
    );
    // The contract directory may be spelled with a trailing separator.
    assert_eq!(
        lab(&[
            "validate",
            "--contracts",
            "contracts/v1/",
            "--scenario",
            "tests/scenarios/p1/P1-02.json"
        ]),
        Some(0)
    );
    assert_eq!(lab(&["validate"]), Some(2));
    assert_eq!(lab(&["validate", "--contracts", "contracts/v9"]), Some(2));
    assert_eq!(lab(&[]), Some(2));
    // A command that does not exist yet reports no verdict at all.
    for command in ["run", "replay", "minimize"] {
        assert_eq!(lab(&[command]), Some(2), "{command}");
    }
}

#[test]
fn the_contract_digest_does_not_depend_on_how_the_directory_is_spelled() {
    let digest = |spelling: &str| {
        Workspace::open(&root(), Path::new(spelling))
            .expect("the contract directory opens")
            .contracts_digest()
            .to_owned()
    };
    let reference = digest("contracts/v1");
    assert_eq!(reference.len(), 64);
    assert_eq!(digest("contracts/v1/"), reference);
    assert_eq!(digest("./contracts/v1"), reference);
    assert!(Workspace::open(&root(), Path::new("contracts/../contracts/v1")).is_err());
}

/// The reason a refusing PUBREC carries, as the transition catalogue
/// states it for `EmitPubrecRefusal`, is the reason of the contract: the
/// oracle judges traces against the first, the core answers with the
/// second.
#[test]
fn the_reasons_of_a_refusal_are_those_of_the_contract() {
    use mqttiumd_contract::capacity::Resource;
    use mqttiumd_contract::outcome::RejectReason;
    use mqttiumd_contract::packet::AckReason;

    let bytes = fs::read(root().join("contracts/v1/p1.catalog.json")).expect("catalogue");
    let catalogue: Value = serde_json::from_slice(&bytes).expect("JSON");
    let table = catalogue
        .pointer("/refusal_reasons")
        .and_then(Value::as_object)
        .expect("the catalogue states the reasons of EmitPubrecRefusal");
    let rejections = [
        (
            "CapacityExceeded",
            RejectReason::CapacityExceeded(Resource::PayloadBytes),
        ),
        ("Fenced", RejectReason::Fenced),
        ("PreconditionFailed", RejectReason::PreconditionFailed),
        ("EpochClosed", RejectReason::EpochClosed),
    ];
    assert_eq!(table.len(), rejections.len(), "{table:?}");
    for (name, rejection) in rejections {
        let stated = table.get(name).and_then(Value::as_str);
        let reason = format!("{:?}", AckReason::refusing(rejection));
        assert_eq!(stated, Some(reason.as_str()), "{name}");
    }
}

/// The cases of the order of a recovery inventory hold for the contract's
/// rule. The oracle runs the same file through its own copy.
#[test]
fn the_recovery_order_cases_hold_for_the_contract() {
    use mqttiumd_contract::effects::{OrderRefused, RecoveryOrder};
    use mqttiumd_lab::semantic::representative_fact;

    let path = root().join("crates/mqttiumd-lab/tests/support/recovery-order-cases.json");
    let cases: Value = serde_json::from_slice(&fs::read(path).expect("cases")).expect("JSON");
    let cases = cases["cases"].as_array().expect("cases");
    assert!(cases.len() >= 10);
    for case in cases {
        let mut order = RecoveryOrder::new();
        let mut found = Vec::new();
        for (index, fact) in case["facts"].as_array().expect("facts").iter().enumerate() {
            let kind = fact[0].as_str().expect("kind");
            let topic = fact.get(1).and_then(Value::as_str).unwrap_or_default();
            let fact = representative_fact(kind, topic).expect("a kind of fact");
            if let Err(refusal) = order.admit(&fact) {
                let name = match refusal {
                    OrderRefused::RankDecreased { .. } => "RankDecreased",
                    OrderRefused::Repeated(_) => "Repeated",
                    OrderRefused::RoutesUnsorted => "RoutesUnsorted",
                };
                found.push(serde_json::json!([index, name]));
            }
        }
        assert_eq!(Value::Array(found), case["refused"], "{}", case["name"]);
    }
}

/// A `.json` file of the schema directory that is not a schema is refused
/// when the contracts are opened, as the oracle refuses it: it would be
/// hashed into the contract digest and never read as a rule.
#[test]
fn a_file_of_the_schema_directory_that_is_not_a_schema_is_refused() {
    let base = std::env::temp_dir().join(format!("mqttiumd-l3-schema-dir-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    for directory in ["contracts/v1", "contracts/schema/v1"] {
        fs::create_dir_all(base.join(directory)).expect("directory");
        for entry in fs::read_dir(root().join(directory)).expect("listing") {
            let entry = entry.expect("entry");
            if entry.path().is_file() {
                fs::copy(entry.path(), base.join(directory).join(entry.file_name())).expect("copy");
            }
        }
    }
    assert!(Workspace::open(&base, Path::new("contracts/v1")).is_ok());
    // The foreign file is itself a valid local schema: only its place
    // refuses it.
    fs::write(
        base.join("contracts/schema/v1/notes.json"),
        b"{\"$schema\": \"https://json-schema.org/draft/2020-12/schema\"}\n",
    )
    .expect("write");
    let refused = Workspace::open(&base, Path::new("contracts/v1"));
    let _ = fs::remove_dir_all(&base);
    let diagnostic = refused
        .err()
        .expect("a foreign file in the schema directory is refused");
    assert_eq!(diagnostic.code, code::SCHEMA_NOT_LOCAL, "{diagnostic:?}");
}

/// A release the store refused for certain is prepared again only when it
/// was fenced, one resolution delay later and without a bound; any other
/// refusal stops the owner, and nothing is persisted or acknowledged
/// (record 0013, line 4, as amended). Without the reason the registry
/// prepared again whatever the refusal, which loops for ever on a
/// definitive one.
#[test]
fn a_release_refused_for_good_is_never_prepared_again() {
    let bytes = fs::read(root().join("contracts/v1/p1.transitions.json")).expect("registry");
    let registry: Value = serde_json::from_slice(&bytes).expect("JSON");
    let rules = registry["rules"].as_array().expect("rules");
    let rule = |id: &str| {
        rules
            .iter()
            .find(|rule| rule["id"] == id)
            .unwrap_or_else(|| panic!("no rule {id}"))
    };
    let again = rule("inbound_qos2.release_pending.rejected.prepare_again");
    assert_eq!(
        again["guard_partition"]["refusal"],
        serde_json::json!(["fenced"])
    );
    let defer = rule("inbound_qos2.release_pending.rejected.defer");
    assert_eq!(
        defer["guard_partition"]["refusal"],
        serde_json::json!(["fenced"])
    );
    // A fence is overcome by a new preparation one resolution delay later,
    // without a bound (record 0013, line 4, as amended): the result arms
    // the deadline and persists nothing.
    assert_eq!(
        again["required_effects"],
        serde_json::json!(["ArmDeadline"])
    );
    assert!(
        again["forbidden_effects"]
            .as_array()
            .expect("forbidden effects")
            .contains(&serde_json::json!("Persist"))
    );
    assert!(
        rules
            .iter()
            .all(|rule| rule["id"] != "inbound_qos2.release_pending.rejected.fenced_at_bound.stop")
    );
    for (id, refusal) in [(
        "inbound_qos2.release_pending.rejected.definitive.stop",
        "definitive",
    )] {
        let stop = rule(id);
        assert_eq!(stop["disposition"], "FAULT", "{id}");
        assert_eq!(
            stop["guard_partition"]["refusal"],
            serde_json::json!([refusal]),
            "{id}"
        );
        assert_eq!(stop["next_state_class"], "ReleasePending", "{id}");
        assert_eq!(stop["required_effects"], serde_json::json!([]), "{id}");
        for effect in ["Persist", "EmitPubcomp", "EmitPubcompNotFound"] {
            assert!(
                stop["forbidden_effects"]
                    .as_array()
                    .expect("effects")
                    .iter()
                    .any(|forbidden| forbidden == effect),
                "{id} must forbid {effect}"
            );
        }
    }
}

/// A PUBREL of a known exchange whose release lacks capacity is consumed
/// into a requested release with no effect, and submitted later by a wake
/// (record 0074, an amendment of revision 1). Before it, the row handed the
/// PUBREL back (`DEFER`), and a publication waiting at the head of the
/// deferred packets for the slot that exchange holds waited for ever.
#[test]
fn a_pubrel_short_of_capacity_is_consumed_into_a_requested_release() {
    let bytes = fs::read(root().join("contracts/v1/p1.transitions.json")).expect("registry");
    let registry: Value = serde_json::from_slice(&bytes).expect("JSON");
    let rules = registry["rules"].as_array().expect("rules");
    assert!(
        rules
            .iter()
            .all(|rule| rule["id"] != "inbound_qos2.await_pubrel.pubrel.defer")
    );
    let request = rules
        .iter()
        .find(|rule| rule["id"] == "inbound_qos2.await_pubrel.pubrel.request")
        .expect("the amended row");
    assert_eq!(request["state_class"], "AwaitPubrel");
    assert_eq!(request["event_class"], "Pubrel");
    assert_eq!(
        request["guard_partition"],
        serde_json::json!({"effect_capacity": ["insufficient"]})
    );
    assert_eq!(request["disposition"], "TRANSITION");
    assert_eq!(request["next_state_class"], "ReleaseRequested");
    assert_eq!(request["required_effects"], serde_json::json!([]));
    for effect in [
        "Persist",
        "ArmDeadline",
        "EmitPubcomp",
        "EmitPubcompNotFound",
    ] {
        assert!(
            request["forbidden_effects"]
                .as_array()
                .expect("effects")
                .iter()
                .any(|forbidden| forbidden == effect),
            "the request must forbid {effect}"
        );
    }
    // The requested state leaves only by its wake, which submits the
    // release (a Persist, no PUBCOMP); no other rule of its cells requires
    // a Persist, a deadline or a PUBCOMP.
    let submit = rules
        .iter()
        .find(|rule| rule["id"] == "inbound_qos2.release_requested.wake.submit")
        .expect("the wake");
    assert_eq!(submit["state_class"], "ReleaseRequested");
    assert_eq!(submit["event_class"], "ReleaseWake");
    assert_eq!(submit["next_state_class"], "ReleasePending");
    assert_eq!(submit["required_effects"], serde_json::json!(["Persist"]));
    for rule in rules.iter().filter(|rule| {
        rule["state_class"] == "ReleaseRequested"
            && rule["id"] != "inbound_qos2.release_requested.wake.submit"
    }) {
        assert_eq!(
            rule["next_state_class"], "ReleaseRequested",
            "{}",
            rule["id"]
        );
        for effect in ["Persist", "ArmDeadline", "EmitPubcomp"] {
            assert!(
                !rule["required_effects"]
                    .as_array()
                    .expect("effects")
                    .iter()
                    .any(|required| required == effect),
                "{} requires {effect}",
                rule["id"]
            );
        }
    }
}

/// The P1 catalogue and registry.
fn p1() -> (Value, Value) {
    let read = |path: &str| -> Value {
        let bytes = fs::read(root().join(path)).expect("readable");
        serde_json::from_slice(&bytes).expect("JSON")
    };
    (
        read("contracts/v1/p1.catalog.json"),
        read("contracts/v1/p1.transitions.json"),
    )
}

/// The one rule of `machine` that covers `point` of the cell `state` x
/// `event`; a dimension absent from `point` is not constrained.
fn covering<'a>(
    registry: &'a Value,
    machine: &str,
    state: &str,
    event: &str,
    point: &[(&str, &str)],
) -> &'a Value {
    let rules: Vec<&Value> = registry["rules"]
        .as_array()
        .expect("rules")
        .iter()
        .filter(|rule| {
            rule["machine"] == machine
                && rule["state_class"] == state
                && rule["event_class"] == event
        })
        .filter(|rule| {
            point.iter().all(|(dimension, value)| {
                rule["guard_partition"]
                    .get(*dimension)
                    .is_none_or(|values| {
                        values
                            .as_array()
                            .expect("values")
                            .iter()
                            .any(|v| v == value)
                    })
            })
        })
        .collect();
    assert_eq!(rules.len(), 1, "{machine} {state} x {event} {point:?}");
    rules[0]
}

fn names_of(value: &Value) -> Vec<&str> {
    value
        .as_array()
        .expect("a list")
        .iter()
        .map(|item| item.as_str().expect("a name"))
        .collect()
}

/// Record 0074, as amended: the wake of the requested releases is one
/// continuation the owner shares with the known fenced releases awaiting
/// their fresh preparation (and the control work of deliveries). It selects
/// what it serves when it is stepped, a fenced retry first: it is modelled
/// at owner level. The per-exchange `ReleaseWake` is the attempt made for
/// the exchange it selected, which is in `ReleaseRequested`; no other state
/// of an exchange receives it.
#[test]
fn the_release_wake_is_one_owner_continuation_that_selects_when_stepped() {
    let (catalog, registry) = p1();
    let machine = catalog["machines"]
        .as_array()
        .expect("machines")
        .iter()
        .find(|machine| machine["name"] == "release_continuation")
        .expect("the shared continuation is a machine of the owner");
    assert_eq!(
        names_of(&machine["state_classes"]),
        ["WakeIdle", "WakeOutstanding"]
    );
    assert_eq!(
        names_of(&machine["event_classes"]),
        ["ReleaseWakeAsked", "ReleaseContinuation"]
    );
    let selection = catalog["guard_dimensions"]
        .as_array()
        .expect("dimensions")
        .iter()
        .find(|dimension| dimension["name"] == "selection")
        .expect("what a step selects");
    let values: Vec<&str> = selection["values"]
        .as_array()
        .expect("values")
        .iter()
        .map(|value| value["value"].as_str().expect("a value"))
        .collect();
    assert_eq!(
        values,
        ["fenced_retry", "requested", "other_control", "none"]
    );
    const MACHINE: &str = "release_continuation";
    let sufficient = ("effect_capacity", "sufficient");
    let insufficient = ("effect_capacity", "insufficient");
    // One continuation outstanding: asking again draws no second one.
    let again = covering(
        &registry,
        MACHINE,
        "WakeOutstanding",
        "ReleaseWakeAsked",
        &[],
    );
    assert!(names_of(&again["forbidden_effects"]).contains(&"Continue"));
    for selected in ["fenced_retry", "requested", "other_control"] {
        let draw = covering(
            &registry,
            MACHINE,
            "WakeIdle",
            "ReleaseWakeAsked",
            &[("selection", selected), sufficient],
        );
        assert_eq!(draw["next_state_class"], "WakeOutstanding", "{selected}");
        assert_eq!(
            names_of(&draw["required_effects"]),
            ["Continue"],
            "{selected}"
        );
        // The draw publishes the continuation: without a place for it the
        // request is handed back and nothing is drawn (the port after
        // record 0078).
        let short = covering(
            &registry,
            MACHINE,
            "WakeIdle",
            "ReleaseWakeAsked",
            &[("selection", selected), insufficient],
        );
        assert_eq!(short["disposition"], "DEFER", "{selected}");
        assert_eq!(short["next_state_class"], "WakeIdle", "{selected}");
        assert!(names_of(&short["forbidden_effects"]).contains(&"Continue"));
    }
    // Stepped, it serves a fenced retry first, else a requested release:
    // either is one submission, after which the continuation is consumed.
    for selected in ["fenced_retry", "requested"] {
        let step = covering(
            &registry,
            MACHINE,
            "WakeOutstanding",
            "ReleaseContinuation",
            &[("selection", selected), sufficient],
        );
        assert_eq!(step["disposition"], "TRANSITION", "{selected}");
        assert_eq!(step["next_state_class"], "WakeIdle", "{selected}");
        assert_eq!(
            names_of(&step["required_effects"]),
            ["Persist"],
            "{selected}"
        );
        let short = covering(
            &registry,
            MACHINE,
            "WakeOutstanding",
            "ReleaseContinuation",
            &[("selection", selected), insufficient],
        );
        assert_eq!(short["disposition"], "DEFER", "{selected}");
        assert_eq!(short["next_state_class"], "WakeOutstanding", "{selected}");
    }
    let none = covering(
        &registry,
        MACHINE,
        "WakeOutstanding",
        "ReleaseContinuation",
        &[("selection", "none"), sufficient],
    );
    assert_eq!(none["next_state_class"], "WakeIdle");
    assert!(names_of(&none["forbidden_effects"]).contains(&"Persist"));
    // The attempt after selection: only an exchange in ReleaseRequested is
    // ever selected.
    for state in [
        "Absent",
        "AdmissionPending",
        "AnswerHeldAccept",
        "AnswerHeldRefusal",
        "AnswerHeldResent",
        "AwaitPubrel",
        "ReleasePending",
    ] {
        let rule = covering(&registry, "inbound_qos2", state, "ReleaseWake", &[]);
        assert_eq!(rule["disposition"], "UNREACHABLE", "{state}");
    }
    let attempt = covering(
        &registry,
        "inbound_qos2",
        "ReleaseRequested",
        "ReleaseWake",
        &[sufficient],
    );
    assert_eq!(attempt["next_state_class"], "ReleasePending");
}

/// The meaning the catalogue gives `value` of the guard dimension
/// `dimension`.
fn meaning<'a>(catalog: &'a Value, dimension: &str, value: &str) -> &'a str {
    catalog["guard_dimensions"]
        .as_array()
        .expect("dimensions")
        .iter()
        .find(|item| item["name"] == dimension)
        .and_then(|item| {
            item["values"]
                .as_array()
                .expect("values")
                .iter()
                .find(|item| item["value"] == value)
        })
        .and_then(|item| item["meaning"].as_str())
        .expect("a meaning")
}

/// Record 0074, as amended: the capacity that selects the submission of a
/// release rather than its request is everything the core checks before
/// it submits: the effect box with the places receipt maintenance keeps, a
/// reservation of the box, the room for the answers of its commands and a
/// receipt for each. A box less these places that cannot hold a plan is not
/// a lack: it is permanent. The guard every PUBLISH meets first (a pending
/// control result or lifecycle transition) is not a capacity: it is the
/// guard `publish_gate`, and the rows of a PUBLISH at ReleaseRequested
/// apply past it (`the_publish_gate_precedes_every_publish_row`).
#[test]
fn release_capacity_is_what_the_core_checks_before_it_submits() {
    let (catalog, registry) = p1();
    let sufficient = meaning(&catalog, "effect_capacity", "sufficient");
    for part in [
        "receipt maintenance keeps",
        "reservation",
        "room for the answers",
        "a receipt",
    ] {
        assert!(
            sufficient.contains(part),
            "{part:?} missing from {sufficient:?}"
        );
    }
    let insufficient = meaning(&catalog, "effect_capacity", "insufficient");
    assert!(insufficient.contains("temporarily"), "{insufficient:?}");
    assert!(insufficient.contains("permanent"), "{insufficient:?}");
    for (point, disposition) in [("sufficient", "CLOSE"), ("insufficient", "DEFER")] {
        let rule = covering(
            &registry,
            "inbound_qos2",
            "ReleaseRequested",
            "PublishQos2",
            &[
                ("publish_gate", "open"),
                ("connection", "same"),
                ("effect_capacity", point),
            ],
        );
        assert_eq!(rule["disposition"], disposition);
        let justification = rule["justification"].as_str().expect("a justification");
        assert!(
            justification.contains("the guard every PUBLISH meets first"),
            "{}: {justification:?}",
            rule["id"]
        );
    }
}

/// Record 0074, as amended: the guard every PUBLISH meets first. While a
/// control result is pending or a lifecycle transition is under way, the
/// owner hands every PUBLISH back intact before it examines the slot of its
/// identifier (`Owner::plan_packet`): the guard takes precedence over every
/// other PUBLISH row of the inbound machine, in every state, whatever the
/// connection and the effect capacity. A PUBLISH handed back emits nothing.
#[test]
fn the_publish_gate_precedes_every_publish_row() {
    let (catalog, registry) = p1();
    let every = names_of(&catalog["effects"]);
    // AdmissionPending first: its rows absorbed a held repeat.
    for state in [
        "AdmissionPending",
        "Absent",
        "AwaitPubrel",
        "ReleaseRequested",
        "ReleasePending",
    ] {
        for connection in ["same", "resumed"] {
            for capacity in ["sufficient", "insufficient"] {
                let rule = covering(
                    &registry,
                    "inbound_qos2",
                    state,
                    "PublishQos2",
                    &[
                        ("publish_gate", "held"),
                        ("connection", connection),
                        ("effect_capacity", capacity),
                    ],
                );
                let context = format!("{state} {connection} {capacity}: {}", rule["id"]);
                assert_eq!(rule["disposition"], "DEFER", "{context}");
                assert_eq!(rule["next_state_class"], state, "{context}");
                assert_eq!(
                    names_of(&rule["required_effects"]),
                    Vec::<&str>::new(),
                    "{context}"
                );
                let forbidden = names_of(&rule["forbidden_effects"]);
                for effect in &every {
                    assert!(forbidden.contains(effect), "{context}: {effect}");
                }
            }
        }
    }
    let event = catalog["event_classes"]
        .as_array()
        .expect("events")
        .iter()
        .find(|event| event["name"] == "PublishQos2")
        .expect("PublishQos2");
    assert_eq!(
        names_of(&event["guard_dimensions"]).first(),
        Some(&"publish_gate"),
        "the gate is the first guard of a PUBLISH"
    );
    let held = meaning(&catalog, "publish_gate", "held");
    assert!(held.contains("pending control result"), "{held:?}");
    assert!(held.contains("lifecycle transition"), "{held:?}");
    let sufficient = meaning(&catalog, "effect_capacity", "sufficient");
    assert!(
        !sufficient.contains("control result"),
        "the gate is not a capacity: {sufficient:?}"
    );
}

/// The states that follow a committed admission: ReleaseRequested and its
/// two neighbours.
const FOLLOWING: [&str; 3] = ["ReleaseRequested", "AwaitPubrel", "ReleasePending"];

/// Record 0074, as amended (ADR 0001): a late result is first judged by
/// the effect it answers. One that answers no effect the owner retains for
/// the operation it names (a resolution no longer retained) is absorbed,
/// whatever it reports: a refusal naming the admission of the exchange,
/// known committed, on such an effect is reachable and absorbed at
/// ReleaseRequested and in its neighbouring states, and so is a late result
/// of an older release. At ReleasePending, the release the exchange waits
/// for is judged the same way.
#[test]
fn a_late_result_answering_no_retained_effect_is_absorbed() {
    let (_, registry) = p1();
    for state in FOLLOWING {
        // The consistent history first: the registry called this point
        // unreachable at ReleaseRequested.
        for history in ["consistent", "contradictory"] {
            for identity in ["current", "stale"] {
                for outcome in ["rejected_certain", "committed", "unknown", "retired"] {
                    let rule = covering(
                        &registry,
                        "inbound_qos2",
                        state,
                        "AdmissionResult",
                        &[
                            ("identity", identity),
                            ("outcome", outcome),
                            ("correlation", "unanswered"),
                            ("history", history),
                        ],
                    );
                    let context = format!("{state} {identity} {outcome} {history}: {}", rule["id"]);
                    assert_eq!(rule["disposition"], "IGNORE_STALE", "{context}");
                    assert_eq!(rule["next_state_class"], state, "{context}");
                    assert_eq!(
                        names_of(&rule["required_effects"]),
                        Vec::<&str>::new(),
                        "{context}"
                    );
                }
            }
            let identities: &[&str] = if state == "ReleasePending" {
                &["stale", "current"]
            } else {
                &["stale"]
            };
            for identity in identities {
                let rule = covering(
                    &registry,
                    "inbound_qos2",
                    state,
                    "ReleaseResult",
                    &[
                        ("identity", identity),
                        ("outcome", "committed"),
                        ("correlation", "unanswered"),
                        ("history", history),
                    ],
                );
                let context = format!("{state} {identity} {history}: {}", rule["id"]);
                assert_eq!(rule["disposition"], "IGNORE_STALE", "{context}");
                assert_eq!(
                    names_of(&rule["required_effects"]),
                    Vec::<&str>::new(),
                    "{context}"
                );
            }
        }
    }
}

/// Record 0074, as amended (DEM-010): a late result that answers a retained
/// effect of the operation it names and contradicts what the owner retains
/// of it is a fault, whatever its identity: a refusal of the release of an
/// earlier exchange of the identifier, whose committed history is retained,
/// faults at ReleaseRequested and in its neighbouring states; so does a
/// commit of an admission refused for good, or one whose facts differ.
#[test]
fn a_late_result_contradicting_a_retained_history_faults_whatever_its_identity() {
    let (catalog, registry) = p1();
    for state in FOLLOWING {
        for (event, identities) in [
            ("ReleaseResult", &["stale"][..]),
            ("AdmissionResult", &["stale", "current"][..]),
        ] {
            for identity in identities {
                for outcome in ["rejected_certain", "committed"] {
                    let rule = covering(
                        &registry,
                        "inbound_qos2",
                        state,
                        event,
                        &[
                            ("identity", identity),
                            ("outcome", outcome),
                            ("correlation", "answered"),
                            ("history", "contradictory"),
                        ],
                    );
                    let context = format!("{state} {event} {identity} {outcome}: {}", rule["id"]);
                    assert_eq!(rule["disposition"], "FAULT", "{context}");
                    let forbidden = names_of(&rule["forbidden_effects"]);
                    for effect in ["Persist", "EmitPubrec", "EmitPubrecRefusal", "EmitPubcomp"] {
                        assert!(forbidden.contains(&effect), "{context}: {effect}");
                    }
                }
            }
        }
    }
    // A consistent answer on a retained effect is absorbed; a refusal of
    // the committed admission of the exchange on a retained effect is never
    // consistent.
    for state in FOLLOWING {
        let rule = covering(
            &registry,
            "inbound_qos2",
            state,
            "ReleaseResult",
            &[
                ("identity", "stale"),
                ("outcome", "committed"),
                ("correlation", "answered"),
                ("history", "consistent"),
            ],
        );
        assert_eq!(rule["disposition"], "IGNORE_STALE", "{state}");
        let rule = covering(
            &registry,
            "inbound_qos2",
            state,
            "AdmissionResult",
            &[
                ("identity", "current"),
                ("outcome", "rejected_certain"),
                ("correlation", "answered"),
                ("history", "consistent"),
            ],
        );
        assert_eq!(rule["disposition"], "UNREACHABLE", "{state}");
    }
    for event in ["AdmissionResult", "ReleaseResult"] {
        let dimensions = catalog["event_classes"]
            .as_array()
            .expect("events")
            .iter()
            .find(|item| item["name"] == event)
            .map(|item| names_of(&item["guard_dimensions"]))
            .expect("the event");
        assert!(
            dimensions.contains(&"correlation") && dimensions.contains(&"history"),
            "{event}: {dimensions:?}"
        );
    }
}

/// Record 0074, as amended (DEM-010): a late admission result is judged
/// against the terminal history the owner retains for the operation it
/// names before anything else. A stale identity does not make a
/// contradiction harmless: a late commit of an admission refused for good,
/// whose identifier was reused since, faults at ReleaseRequested, and so
/// does a repeated commit whose facts differ; an answer that agrees with
/// the history is absorbed.
#[test]
fn a_late_admission_result_meets_its_history_first() {
    let (catalog, registry) = p1();
    let event = catalog["event_classes"]
        .as_array()
        .expect("events")
        .iter()
        .find(|event| event["name"] == "AdmissionResult")
        .expect("AdmissionResult");
    assert!(
        names_of(&event["guard_dimensions"]).contains(&"history"),
        "the history the owner retains is a guard of an admission result"
    );
    for identity in ["current", "stale"] {
        for outcome in ["committed", "rejected_certain", "unknown", "retired"] {
            let rule = covering(
                &registry,
                "inbound_qos2",
                "ReleaseRequested",
                "AdmissionResult",
                &[
                    ("identity", identity),
                    ("outcome", outcome),
                    ("correlation", "answered"),
                    ("history", "contradictory"),
                ],
            );
            assert_eq!(rule["disposition"], "FAULT", "{identity} {outcome}");
        }
    }
    for identity in ["current", "stale"] {
        let rule = covering(
            &registry,
            "inbound_qos2",
            "ReleaseRequested",
            "AdmissionResult",
            &[
                ("identity", identity),
                ("outcome", "committed"),
                ("correlation", "answered"),
                ("history", "consistent"),
            ],
        );
        assert_eq!(rule["disposition"], "IGNORE_STALE", "{identity}");
    }
}

/// Record 0074: a PUBREL consumed into a requested release, and a repeated
/// one, emit nothing at all. A row states an empty effect set by forbidding
/// every effect of the catalogue; otherwise a repeat that closed the
/// connection would satisfy it. The owner witness that checks it observes
/// no effect, identity or reservation (`recorded` in the core's
/// `release_requested.rs`).
#[test]
fn a_consumed_pubrel_forbids_every_effect_of_the_catalogue() {
    let (catalog, registry) = p1();
    let every = names_of(&catalog["effects"]);
    for id in [
        "inbound_qos2.await_pubrel.pubrel.request",
        "inbound_qos2.release_requested.pubrel.repeat",
    ] {
        let rule = registry["rules"]
            .as_array()
            .expect("rules")
            .iter()
            .find(|rule| rule["id"] == id)
            .expect("the rule");
        assert_eq!(
            names_of(&rule["required_effects"]),
            Vec::<&str>::new(),
            "{id}"
        );
        let forbidden = names_of(&rule["forbidden_effects"]);
        for effect in &every {
            assert!(forbidden.contains(effect), "{id} does not forbid {effect}");
        }
    }
}

/// The values of the guard dimension `dimension`, in catalogue order.
fn values_of<'a>(catalog: &'a Value, dimension: &str) -> Vec<&'a str> {
    catalog["guard_dimensions"]
        .as_array()
        .expect("dimensions")
        .iter()
        .find(|item| item["name"] == dimension)
        .map(|item| {
            item["values"]
                .as_array()
                .expect("values")
                .iter()
                .map(|value| value["value"].as_str().expect("a value"))
                .collect()
        })
        .unwrap_or_default()
}

/// The guard dimensions of the event class `event`.
fn dimensions_of<'a>(catalog: &'a Value, event: &str) -> Vec<&'a str> {
    catalog["event_classes"]
        .as_array()
        .expect("events")
        .iter()
        .find(|item| item["name"] == event)
        .map(|item| names_of(&item["guard_dimensions"]))
        .expect("the event")
}

/// Record 0074, as amended: a PUBLISH that carries the identifier of a
/// SUBSCRIBE or UNSUBSCRIBE waiting for its result on the same connection
/// closes the connection before the guard every PUBLISH meets is examined
/// (`Owner::plan_packet`, `Owner::control_collision`). With SUBSCRIBE(40)
/// pending, a valid QoS 2 PUBLISH(40) finds its slot Absent and the owner
/// closes; the row the registry gives that point must say so. The close
/// takes a place of the box: without a usable one the owner hands the
/// PUBLISH back intact, and its retry closes once (amended 8 December
/// 2026). No other inbound state of the identifier can meet the collision.
#[test]
fn an_identifier_collision_precedes_the_publish_gate() {
    let (catalog, registry) = p1();
    let every = names_of(&catalog["effects"]);
    // Where the registry puts the collision: its own value of the gate, or
    // else `held`, the pending control result that holds every PUBLISH back.
    let gate = values_of(&catalog, "publish_gate");
    let collision = if gate.contains(&"collision") {
        "collision"
    } else {
        "held"
    };
    for connection in ["same", "resumed"] {
        for capacity in ["sufficient", "insufficient"] {
            let rule = covering(
                &registry,
                "inbound_qos2",
                "Absent",
                "PublishQos2",
                &[
                    ("publish_gate", collision),
                    ("connection", connection),
                    ("effect_capacity", capacity),
                ],
            );
            let context = format!("{connection} {capacity}: {}", rule["id"]);
            assert_eq!(rule["next_state_class"], "Absent", "{context}");
            let forbidden = names_of(&rule["forbidden_effects"]);
            if capacity == "sufficient" {
                assert_eq!(rule["disposition"], "CLOSE", "{context}: the owner closes");
                assert_eq!(
                    names_of(&rule["required_effects"]),
                    ["CloseConnection"],
                    "{context}"
                );
                for effect in every.iter().filter(|effect| **effect != "CloseConnection") {
                    assert!(forbidden.contains(effect), "{context}: {effect}");
                }
            } else {
                // No usable place of the box for the close: the PUBLISH is
                // handed back intact, and its retry closes.
                assert_eq!(rule["disposition"], "DEFER", "{context}: handed back");
                assert_eq!(
                    names_of(&rule["required_effects"]),
                    Vec::<&str>::new(),
                    "{context}"
                );
                for effect in &every {
                    assert!(forbidden.contains(effect), "{context}: {effect}");
                }
            }
        }
    }
    for state in [
        "AdmissionPending",
        "AwaitPubrel",
        "ReleaseRequested",
        "ReleasePending",
    ] {
        let rule = covering(
            &registry,
            "inbound_qos2",
            state,
            "PublishQos2",
            &[("publish_gate", "collision")],
        );
        assert_eq!(rule["disposition"], "UNREACHABLE", "{state}");
    }
    assert_eq!(
        gate,
        ["collision", "held", "open"],
        "in order of precedence"
    );
    let held = meaning(&catalog, "publish_gate", "held");
    assert!(held.contains("collision"), "{held:?}");
}

/// Record 0074, as amended (record 0013, line 4): the first fenced refusal
/// of a release arms the deadline of its reissue and leaves the release
/// pending with its refusal retained. A second one, current, answered,
/// consistent and fenced, is the same point of the old guards, but the
/// owner absorbs it with no effect and the original deadline survives
/// (`Owner::plan_result`). A release awaiting its first terminal answer is
/// not one that retains it until its reissue.
#[test]
fn a_fenced_refusal_retained_until_reissue_arms_no_second_deadline() {
    let (catalog, registry) = p1();
    let every = names_of(&catalog["effects"]);
    let point = |answer: &'static str, outcome: &'static str, refusal: &'static str| {
        [
            ("identity", "current"),
            ("outcome", outcome),
            ("correlation", "answered"),
            ("history", "consistent"),
            ("refusal", refusal),
            ("effect_capacity", "sufficient"),
            ("terminal_answer", answer),
            // Record 0078: the guards it adds, at the values where the
            // rows above apply alike.
            ("session_connection", "attached"),
            ("deadline", "armed"),
        ]
    };
    let cell = |point: &[(&str, &str)]| {
        covering(
            &registry,
            "inbound_qos2",
            "ReleasePending",
            "ReleaseResult",
            point,
        )
    };
    let again = cell(&point("retained", "rejected_certain", "fenced"));
    let context = format!("{}", again["id"]);
    assert_eq!(
        names_of(&again["required_effects"]),
        Vec::<&str>::new(),
        "{context}: the repeat arms no second deadline"
    );
    assert_eq!(again["disposition"], "IGNORE_STALE", "{context}");
    assert_eq!(again["next_state_class"], "ReleasePending", "{context}");
    let forbidden = names_of(&again["forbidden_effects"]);
    for effect in &every {
        assert!(forbidden.contains(effect), "{context}: {effect}");
    }
    let first = cell(&point("awaited", "rejected_certain", "fenced"));
    assert_eq!(names_of(&first["required_effects"]), ["ArmDeadline"]);
    for (outcome, refusal) in [("rejected_certain", "definitive"), ("unknown", "fenced")] {
        let rule = cell(&point("retained", outcome, refusal));
        assert_eq!(rule["disposition"], "IGNORE_STALE", "{outcome} {refusal}");
        let rule = cell(&point("awaited", outcome, refusal));
        assert_ne!(rule["disposition"], "IGNORE_STALE", "{outcome} {refusal}");
    }
    let rule = cell(&point("retained", "committed", "fenced"));
    assert_eq!(
        rule["disposition"], "UNREACHABLE",
        "a commit contradicts it"
    );
    assert!(dimensions_of(&catalog, "ReleaseResult").contains(&"terminal_answer"));
    assert_eq!(
        values_of(&catalog, "terminal_answer"),
        ["awaited", "retained"]
    );
}

/// Record 0074, as amended (record 0050): an open gate does not make an
/// answer leave. A PUBLISH repeating an exchange at AwaitPubrel while an
/// earlier publication of the connection is unanswered has its PUBREC held
/// for reception order, with ample room or none (`Owner::plan_packet`).
/// Conversely, a step may emit, beside its own effects, the held answer of
/// another exchange that becomes eligible: the repeat of a pending
/// admission does, and a box too full for that answer hands the repeat
/// back. So does a repeat at AnswerHeldResent, whose PUBREC is already held,
/// when its step would release the eligible held answer of another exchange
/// (record 0078). A row describes the effects
/// of the exchange its event addresses; an answer held for reception order
/// is not emitted by the step.
#[test]
fn an_answer_held_for_reception_order_is_not_an_effect_of_the_step() {
    let (catalog, registry) = p1();
    let every = names_of(&catalog["effects"]);
    let repeat = |order: &'static str, capacity: &'static str| {
        covering(
            &registry,
            "inbound_qos2",
            "AwaitPubrel",
            "PublishQos2",
            &[
                ("publish_gate", "open"),
                ("connection", "same"),
                ("effect_capacity", capacity),
                ("answer_order", order),
            ],
        )
    };
    // The repeat's own PUBREC is held, with room or without: the exchange
    // goes to AnswerHeldResent and the step needs no place (record 0078,
    // which refines the rows of 8 December 2026 here). A second repeat
    // there may release another exchange's eligible held answer: without
    // room for it, that repeat is handed back.
    for capacity in ["sufficient", "insufficient"] {
        let held = repeat("preceded", capacity);
        let context = format!("{capacity}: {}", held["id"]);
        assert_eq!(
            names_of(&held["required_effects"]),
            Vec::<&str>::new(),
            "{context}: the PUBREC is held, not emitted"
        );
        assert_eq!(held["disposition"], "TRANSITION", "{context}");
        assert_eq!(held["next_state_class"], "AnswerHeldResent", "{context}");
        let forbidden = names_of(&held["forbidden_effects"]);
        for effect in &every {
            assert!(forbidden.contains(effect), "{context}: {effect}");
        }
    }
    for (capacity, disposition) in [("sufficient", "TRANSITION"), ("insufficient", "DEFER")] {
        let again = covering(
            &registry,
            "inbound_qos2",
            "AnswerHeldResent",
            "PublishQos2",
            &[
                ("publish_gate", "open"),
                ("connection", "same"),
                ("effect_capacity", capacity),
                ("answer_order", "preceded"),
            ],
        );
        let context = format!("{capacity}: {}", again["id"]);
        assert_eq!(
            names_of(&again["required_effects"]),
            Vec::<&str>::new(),
            "{context}"
        );
        assert_eq!(again["disposition"], disposition, "{context}");
        assert_eq!(again["next_state_class"], "AnswerHeldResent", "{context}");
    }
    assert_eq!(
        names_of(&repeat("first", "sufficient")["required_effects"]),
        ["EmitPubrec"]
    );
    assert_eq!(repeat("first", "insufficient")["disposition"], "DEFER");
    for connection in ["same", "resumed"] {
        for (capacity, disposition) in [("sufficient", "TRANSITION"), ("insufficient", "DEFER")] {
            let rule = covering(
                &registry,
                "inbound_qos2",
                "AdmissionPending",
                "PublishQos2",
                &[
                    ("publish_gate", "open"),
                    ("connection", connection),
                    ("effect_capacity", capacity),
                ],
            );
            let context = format!("{connection} {capacity}: {}", rule["id"]);
            assert_eq!(rule["disposition"], disposition, "{context}");
            assert_eq!(
                names_of(&rule["required_effects"]),
                Vec::<&str>::new(),
                "{context}"
            );
            assert!(
                names_of(&rule["forbidden_effects"]).contains(&"EmitPubrec"),
                "{context}: no PUBREC of its own exchange"
            );
        }
    }
    assert!(dimensions_of(&catalog, "PublishQos2").contains(&"answer_order"));
    let preceded = meaning(&catalog, "answer_order", "preceded");
    assert!(preceded.contains("not an effect of"), "{preceded:?}");
    let sufficient = meaning(&catalog, "effect_capacity", "sufficient");
    assert!(sufficient.contains("held answer"), "{sufficient:?}");
}

/// Record 0074, as amended 8 December 2026: the row for a retired outcome
/// of a release at ReleasePending is unreachable under the profile S0
/// only. In a product that collects receipts, a late
/// RetiredOutcomeUnavailable for a release that retains its fenced refusal
/// is absorbed (`registry_fidelity::a_retired_answer_to_a_release_that_retains_its_fenced_refusal_is_absorbed`):
/// the row says so, and is no product evidence for that point.
#[test]
fn the_retired_release_row_keeps_its_profile_qualification_explicit() {
    let (_, registry) = p1();
    let row = registry["rules"]
        .as_array()
        .expect("rules")
        .iter()
        .find(|rule| rule["id"] == "inbound_qos2.release_pending.retired.unreachable")
        .expect("the row");
    assert_eq!(row["disposition"], "UNREACHABLE");
    let justification = row["justification"].as_str().expect("a justification");
    for phrase in [
        "under S0 only",
        "collects receipts",
        "inbound_qos2.release_pending.release_result.retained",
        "no product evidence",
    ] {
        assert!(justification.contains(phrase), "{phrase}: {justification}");
    }
}
