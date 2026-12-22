"""Tests of ``check_models.py``. Standard library only.

Run from ``mqttiumd/``::

    python -m unittest discover -s models -p "test_*.py"

Each test copies the real ``models/`` tree, breaks one thing and expects
the script to name it. The unbroken copy must stay consistent.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_models  # noqa: E402


def run_on(change: Callable[[Path], None]) -> tuple[int, str]:
    """Run the script on a changed copy; return its exit code and its defects."""
    code, defects, _ = run_with_output(change)
    return code, defects


def run_with_output(change: Callable[[Path], None]) -> tuple[int, str, str]:
    """Run the script on a changed copy; return its exit code, defects and report."""
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / "models"
        shutil.copytree(HERE, root, ignore=shutil.ignore_patterns("__pycache__"))
        copy_proof_inputs(Path(scratch))
        change(root)
        defects, report = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(defects), contextlib.redirect_stdout(report):
            code = check_models.main(root)
        return code, defects.getvalue(), report.getvalue()


def copy_proof_inputs(scratch: Path) -> None:
    """The pins of the proofs and every input they record, beside the copy
    of the models: the ``proved_by`` links are checked against them."""
    product = HERE.parent
    for pin in sorted((product / "proofs" / "pins").glob("*.json")):
        names = [f"proofs/pins/{pin.name}", *json.loads(pin.read_text(encoding="utf-8"))["inputs"]]
        for name in names:
            if name.startswith("models/"):
                continue
            target = scratch / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(product / name, target)


def edit(name: str, old: str, new: str) -> Callable[[Path], None]:
    def change(root: Path) -> None:
        path = root / "m1" / name
        text = path.read_text(encoding="utf-8")
        assert old in text, (name, old)
        path.write_text(text.replace(old, new, 1), encoding="utf-8")

    return change


def append(name: str, text: str) -> Callable[[Path], None]:
    def change(root: Path) -> None:
        path = root / "m1" / name
        path.write_text(path.read_text(encoding="utf-8") + text, encoding="utf-8")

    return change


def sidecar(name: str, change_data: Callable[[dict], None]) -> Callable[[Path], None]:
    def change(root: Path) -> None:
        path = root / "m1" / name
        data = json.loads(path.read_text(encoding="utf-8"))
        change_data(data)
        path.write_text(json.dumps(data), encoding="utf-8")

    return change


def entry(data: dict, config: str) -> dict:
    return next(item for item in data["configs"] if item["config"] == config)


class CheckModels(unittest.TestCase):
    def refused(self, change: Callable[[Path], None], reason: str) -> None:
        code, defects = run_on(change)
        self.assertEqual(code, 1, defects)
        self.assertIn(reason, defects)

    def test_the_tree_as_it_is_is_consistent(self) -> None:
        self.assertEqual(run_on(lambda root: None), (0, ""))

    # A proof link against the reviewed pin of its proof: the six refusals.
    def test_a_stale_proof_link_is_refused(self) -> None:
        self.refused(
            edit("M1a.tla", "(* M1a: admission of", "(* M1a: the admission of"),
            "M1a: proved_by Submit by m1a_submit_refines: stale: model_rev",
        )

    def test_a_missing_proof_link_is_refused(self) -> None:
        def no_harness(data: dict) -> None:
            del data["proved_by"][0]["harness"]

        self.refused(sidecar("M1a.json", no_harness), "missing ['harness']")
        self.refused(
            sidecar("M1a.json", lambda data: data["proved_by"].pop(0)),
            "M1a: missing: pin command proves Submit by m1a_submit_refines, "
            "and no proved_by names it",
        )

        def no_pin(data: dict) -> None:
            data["proved_by"][1]["result_manifest"] = "nothing"

        self.refused(sidecar("M1a.json", no_pin), "missing: no pin proofs/pins/nothing.json")

    def test_a_proof_link_to_the_wrong_action_is_refused(self) -> None:
        def other(data: dict) -> None:
            data["proved_by"][0]["action"] = "Timeout"

        self.refused(
            sidecar("M1a.json", other),
            "proved_by Timeout by m1a_submit_refines: wrong action: the pin proves Submit",
        )

        def unknown(data: dict) -> None:
            data["proved_by"][0]["action"] = "Frobnicate"

        self.refused(sidecar("M1a.json", unknown), "Frobnicate is not an action of Next")

    def test_a_proof_link_to_the_wrong_config_is_refused(self) -> None:
        def other(data: dict) -> None:
            data["proved_by"][2]["config"] = "M1a-mut-unknown-as-rejection.cfg"

        self.refused(
            sidecar("M1a.json", other),
            "wrong config: M1a-mut-unknown-as-rejection.cfg is not a passing configuration",
        )

        def passing(data: dict) -> None:
            data["proved_by"][2]["config"] = "M1a-live-path.cfg"
            data["proved_by"][2]["model_rev"] = check_models.run_proofs.model_rev(
                HERE / "m1", "M1a", "M1a-live-path.cfg"
            )

        self.refused(sidecar("M1a.json", passing), "wrong config: the pin proves M1a-safety.cfg")

    def test_a_proof_link_with_the_wrong_bound_is_refused(self) -> None:
        def other(data: dict) -> None:
            data["proved_by"][1]["bound"] = "every phase and every result"

        self.refused(
            sidecar("M1a.json", other),
            "proved_by DeliverResult by m1a_deliver_result_refines: wrong bound",
        )

    def test_proof_links_exchanged_on_both_sides_are_refused(self) -> None:
        def exchange(root: Path) -> None:
            for path, key in (
                (root / "m1/M1a.json", "proved_by"),
                (root.parent / "proofs/pins/command.json", "models"),
            ):
                data = json.loads(path.read_text(encoding="utf-8"))
                submit, _, timeout = data[key]
                submit["harness"], timeout["harness"] = timeout["harness"], submit["harness"]
                path.write_text(json.dumps(data), encoding="utf-8")

        self.refused(
            exchange, "m1a_timeout_refines has no cover 'refines m1/M1a Submit under M1a-safety.cfg'"
        )

    def test_a_proof_link_given_twice_is_refused(self) -> None:
        self.refused(
            sidecar("M1a.json", lambda data: data["proved_by"].append(data["proved_by"][0])),
            "proved_by links an action twice: ['Submit under M1a-safety.cfg']",
        )

    def test_a_proof_link_to_a_model_with_an_unknown_module_is_refused(self) -> None:
        self.refused(
            edit("M1a.tla", "\nEXTENDS ", "\nEXTENDS Absent,\n  "),
            "module Absent is neither beside it nor standard",
        )

    def test_a_transitive_change_under_a_proof_link_is_refused(self) -> None:
        def change(root: Path) -> None:
            path = root.parent / "crates/mqttiumd-core/src/command.rs"
            text = path.read_text(encoding="utf-8")
            path.write_text(text.replace("/// Where a command stands.", "/// Where it stands."))

        self.refused(
            change,
            "transitive change: inputs of the proof differ from its pin: "
            "crates/mqttiumd-core/src/command.rs: digest",
        )

    # One temporal property per configuration, however it is spelled: TLC
    # does not say which property a temporal violation belongs to.
    def test_a_second_property_under_the_plural_keyword_is_seen(self) -> None:
        self.refused(
            append("M1a-live-path-no-rearm.cfg", "PROPERTIES RecoveryCompletes\n"),
            "M1a/M1a-live-path-no-rearm.cfg: PROPERTY ['LivePathResolves', 'RecoveryCompletes']",
        )

    def test_a_second_property_after_the_same_keyword_is_seen(self) -> None:
        self.refused(
            edit(
                "M1a-live-path.cfg",
                "PROPERTY LivePathResolves",
                "PROPERTY LivePathResolves\n    RecoveryCompletes",
            ),
            "M1a/M1a-live-path.cfg: PROPERTY ['LivePathResolves', 'RecoveryCompletes']",
        )

    def test_a_property_in_a_configuration_that_declares_none_is_seen(self) -> None:
        self.refused(
            append("M1a-safety.cfg", "PROPERTIES\n    LivePathResolves\n"),
            "M1a/M1a-safety.cfg: PROPERTY ['LivePathResolves']",
        )

    def test_plural_and_multi_line_invariants_are_read(self) -> None:
        change = edit(
            "M1a-mut-recipe-change.cfg",
            "INVARIANT TypeOK\nINVARIANT OneRecipePerIdentity",
            "INVARIANTS\n    TypeOK\n    OneRecipePerIdentity",
        )
        self.assertEqual(run_on(change), (0, ""))

    # A directory is checked as soon as it holds a model file.
    def test_a_directory_with_model_files_and_no_sidecar_is_reported(self) -> None:
        def change(root: Path) -> None:
            (root / "m2").mkdir()
            (root / "m2" / "M2.tla").write_text("---- MODULE M2 ----\n====\n", encoding="utf-8")
            (root / "m2" / "M2.cfg").write_text("SPECIFICATION Spec\n", encoding="utf-8")

        code, defects = run_on(change)
        self.assertEqual(code, 1)
        self.assertIn("m2/M2.tla: belongs to no sidecar", defects)
        self.assertIn("m2/M2.cfg: belongs to no sidecar", defects)

    def test_a_directory_without_model_files_is_not_a_model_directory(self) -> None:
        def change(root: Path) -> None:
            (root / "notes").mkdir()
            (root / "notes" / "README.md").write_text("Notes.\n", encoding="utf-8")

        self.assertEqual(run_on(change), (0, ""))

    # A passing configuration states what it checks.
    def test_a_passing_configuration_that_lost_its_invariants_is_seen(self) -> None:
        def change(root: Path) -> None:
            path = root / "m1" / "M1a-safety.cfg"
            kept = [
                line
                for line in path.read_text(encoding="utf-8").splitlines()
                if not line.startswith("INVARIANT")
            ]
            path.write_text("\n".join(kept) + "\n", encoding="utf-8")

        self.refused(change, "M1a/M1a-safety.cfg: INVARIANT [] differs from the sidecar's")

    def test_a_passing_configuration_that_lost_one_invariant_is_seen(self) -> None:
        self.refused(
            edit("M1b-safety-epoch.cfg", "INVARIANT NoStaleTarget\n", ""),
            "M1b/M1b-safety-epoch.cfg: INVARIANT",
        )

    def test_a_passing_entry_that_states_nothing_is_refused(self) -> None:
        def change_data(data: dict) -> None:
            del entry(data, "M1a-safety.cfg")["invariants"]

        self.refused(
            sidecar("M1a.json", change_data),
            "M1a/M1a-safety.cfg: a passing configuration states its invariants or its property",
        )

    def test_an_entry_that_lists_an_invariant_the_configuration_lacks_is_seen(self) -> None:
        def change_data(data: dict) -> None:
            entry(data, "M1a-safety.cfg")["invariants"].append("NoSuspension")

        self.refused(sidecar("M1a.json", change_data), "M1a/M1a-safety.cfg: INVARIANT")

    # What the runner refuses, this script refuses too, with the runner's words.
    def test_what_the_runner_refuses_is_refused(self) -> None:
        def change_data(data: dict) -> None:
            entry(data, "M1a-safety.cfg")["expect"] = "maybe"

        self.refused(sidecar("M1a.json", change_data), "unknown expectation 'maybe'")

    # A replay names a test function that exists, in a file of 'tests'.
    def test_a_replay_naming_a_missing_test_function_is_refused(self) -> None:
        def change_data(data: dict) -> None:
            data["replays"][0]["test"] = "a_test_that_does_not_exist"

        self.refused(
            sidecar("M1Answers.json", change_data),
            "M1Answers: replay a_test_that_does_not_exist is not a test of "
            "mqttiumd/crates/mqttiumd-core/src/owner/tests.rs",
        )

    def test_a_replay_in_a_file_outside_tests_is_refused(self) -> None:
        def change_data(data: dict) -> None:
            data["replays"][0]["file"] = "mqttiumd/crates/mqttiumd-core/src/lib.rs"

        self.refused(
            sidecar("M1Answers.json", change_data),
            "M1Answers: replay file mqttiumd/crates/mqttiumd-core/src/lib.rs is not in 'tests'",
        )

    def test_a_refinement_model_names_its_replays(self) -> None:
        def change_data(data: dict) -> None:
            del data["replays"]

        self.refused(
            sidecar("M1Answers.json", change_data),
            "M1Answers: a refinement model names the test functions that replay it",
        )

    def test_a_readme_that_names_code_which_does_not_exist_is_refused(self) -> None:
        self.refused(
            append("README.md", "\nSee `Owner::no_such_member_anywhere`.\n"),
            "m1/README.md: names Owner::no_such_member_anywhere; "
            "nothing under crates/ declares no_such_member_anywhere",
        )
        self.refused(
            append("README.md", "\nSee `NoSuchTypeAnywhere::step`.\n"),
            "m1/README.md: names NoSuchTypeAnywhere::step; no type NoSuchTypeAnywhere under crates/",
        )

    def test_a_readme_may_name_real_code_and_types_of_other_crates(self) -> None:
        code, defects = run_on(
            append("README.md", "\n`Owner::step`, `Shutdown::Both`, and prose Not::code.\n")
        )
        self.assertEqual(code, 0, defects)

    def test_a_sidecar_that_is_not_an_object_is_refused(self) -> None:
        def change(root: Path) -> None:
            (root / "m1" / "Stray.json").write_text("[]", encoding="utf-8")

        self.refused(change, "Stray.json: a sidecar is an object")


# --- Acceptance 2 -------------------------------------------------------------

# A small module that meets every acceptance rule; each test below breaks one.
OWNER_TESTS = "mqttiumd/crates/mqttiumd-core/src/owner/tests.rs"
OWNER_TEST = "resolutions_whose_answers_arrive_after_four_newer_ones_still_commit"
LOOM_TESTS = "mqttiumd/crates/mqttiumd/src/delivery_shard/loom_tests.rs"
LOOM_TEST = "loom_inline_lease_stale_publish_rejected"

ACCEPT_TLA = """\
------------------------------ MODULE MAccept ------------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES phase, count

vars == <<phase, count>>

Init == phase = "idle" /\\ count = 0

Start ==
    /\\ phase = "idle"
    /\\ phase' = "busy"
    /\\ UNCHANGED count

Finish ==
    /\\ phase = "busy"
    /\\ phase' = "done"
    /\\ count' = IF Mutation = "SkipCount" THEN count ELSE count + 1

Terminal == phase = "done"
Quiescent == Terminal /\\ UNCHANGED vars

Next == Start \\/ Finish \\/ Quiescent

Spec == Init /\\ [][Next]_vars
FairSpec == Spec /\\ WF_vars(Finish)

Rank(p) ==
    CASE p = "idle" -> 0
      [] p = "busy" -> 1
      [] p = "done" -> 2

TypeOK == phase \\in {"idle", "busy", "done"} /\\ count \\in 0..1
Counted == Terminal => count = 1
Ordered == Rank(phase) >= count
NoBusyWitness == phase # "busy"
Progress == (phase = "busy") ~> (phase = "done")
=============================================================================
"""

ACCEPT_CONFIGS = {
    "MAccept-repaired-safety.cfg": "INVARIANT TypeOK Counted Ordered\n",
    "MAccept-repaired-progress.cfg": "PROPERTY Progress\n",
    "MAccept-reach-busy.cfg": "INVARIANT NoBusyWitness\n",
    "MAccept-released-skip-count.cfg": "INVARIANT Counted\n",
}

ACCEPT_README = """\
# MAccept

## Correspondence

| Model action | Code | Replay |
| --- | --- | --- |
| `Start` | the start | the owner test |
| `Finish` | the end | the owner test |
| `Quiescent` | nothing left | none needed |
"""


def accept_sidecar() -> dict:
    return {
        "module": "MAccept.tla",
        "status": "refinement",
        "acceptance": 2,
        "applies_to": "head",
        "summary": "A phase that starts, finishes and counts once.",
        "issues": [1],
        "tests": [OWNER_TESTS],
        "replays": [{"file": OWNER_TESTS, "test": OWNER_TEST}],
        "witnesses": {"Progress": ["MAccept-reach-busy.cfg"]},
        "configs": [
            {
                "config": "MAccept-repaired-safety.cfg",
                "kind": "repaired",
                "expect": "pass",
                "invariants": ["TypeOK", "Counted", "Ordered"],
            },
            {
                "config": "MAccept-repaired-progress.cfg",
                "kind": "repaired",
                "expect": "pass",
                "property": "Progress",
            },
            {
                "config": "MAccept-reach-busy.cfg",
                "kind": "reach",
                "expect": "violation",
                "invariant": "NoBusyWitness",
            },
            {
                "config": "MAccept-released-skip-count.cfg",
                "kind": "released",
                "expect": "violation",
                "invariant": "Counted",
                "fixed_by": check_models.LEGACY_ORIGIN[:12],
                "replayed_by": [{"file": OWNER_TESTS, "test": OWNER_TEST}],
            },
        ],
    }


def write_accept(root: Path, data: dict | None = None, tla: str = ACCEPT_TLA) -> Path:
    directory = root / "accept"
    directory.mkdir(exist_ok=True)
    (directory / "MAccept.tla").write_text(tla, encoding="utf-8")
    for name, body in ACCEPT_CONFIGS.items():
        spec = "FairSpec" if "progress" in name else "Spec"
        mutation = "SkipCount" if "skip-count" in name else "none"
        (directory / name).write_text(
            f'SPECIFICATION {spec}\nCONSTANT Mutation = "{mutation}"\n{body}', encoding="utf-8"
        )
    (directory / "README.md").write_text(ACCEPT_README, encoding="utf-8")
    sidecar_data = accept_sidecar() if data is None else data
    (directory / "MAccept.json").write_text(json.dumps(sidecar_data), encoding="utf-8")
    return directory


def accepted(
    change_data: Callable[[dict], None] | None = None,
    tla: Callable[[str], str] | None = None,
    after: Callable[[Path], None] | None = None,
) -> Callable[[Path], None]:
    """The copy with MAccept added, its sidecar or module changed first."""

    def change(root: Path) -> None:
        data = accept_sidecar()
        if change_data is not None:
            change_data(data)
        directory = write_accept(root, data, tla(ACCEPT_TLA) if tla else ACCEPT_TLA)
        if after is not None:
            after(directory)

    return change


def config_of(data: dict, config: str) -> dict:
    return entry(data, f"MAccept-{config}.cfg")


@contextlib.contextmanager
def environment(**values: str) -> Iterator[None]:
    names = (check_models.GATE, check_models.ALLOW_PENDING)
    with mock.patch.dict(os.environ, {}, clear=False):
        for name in names:
            os.environ.pop(name, None)
        os.environ.update(values)
        yield


def git(repository: Path, *args: str) -> str:
    return subprocess.run(
        [
            "git",
            "-C",
            str(repository),
            "-c",
            "user.name=check",
            "-c",
            "user.email=check@example.invalid",
            *args,
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def overlapping(tla: str) -> str:
    return tla.replace('[] p = "busy" -> 1', '[] p # "idle" -> 1')


class Acceptance(unittest.TestCase):
    def setUp(self) -> None:
        context = environment()
        context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        for cache in (check_models._commit_state, check_models._origin_has):
            cache.cache_clear()
            self.addCleanup(cache.cache_clear)

    def refused(self, change: Callable[[Path], None], reason: str) -> None:
        code, defects = run_on(change)
        self.assertEqual(code, 1, defects)
        self.assertIn(reason, defects)

    def passes(self, change: Callable[[Path], None]) -> str:
        code, defects, report = run_with_output(change)
        self.assertEqual((code, defects), (0, ""))
        return report

    # The unbroken copy, with a module that declares acceptance 2.
    def test_a_module_that_meets_every_rule_passes(self) -> None:
        report = self.passes(accepted())
        self.assertIn("accept: MAccept consistent", report)
        self.assertNotIn("SKIPPED", report)

    # 1. Opt-in and the legacy ratchet.
    def test_the_legacy_modules_are_listed(self) -> None:
        report = self.passes(accepted())
        self.assertIn("legacy modules (", report)
        self.assertIn("ready-deadline/MReadyWork", report)
        self.assertNotIn("accept/MAccept", report.split("\n")[0])

    def test_a_new_module_without_the_declaration_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: data.pop("acceptance")),
            'accept/MAccept: declares no "acceptance": 2 and is not in acceptance-legacy.txt',
        )

    def test_the_legacy_list_does_not_grow(self) -> None:
        def listed(directory: Path) -> None:
            legacy = directory.parent / check_models.LEGACY_LIST
            legacy.write_text(legacy.read_text(encoding="utf-8") + "accept/MAccept\n")

        self.refused(
            accepted(lambda data: data.pop("acceptance"), after=listed),
            "acceptance-legacy.txt: accept/MAccept did not exist at ae54e8a4a",
        )

    def test_a_listed_module_that_declares_acceptance_is_refused(self) -> None:
        def declared(root: Path) -> None:
            sidecar("M1a.json", lambda data: data.update(acceptance=2))(root)

        self.refused(declared, "acceptance-legacy.txt: m1/M1a declares acceptance 2")

    def test_a_stale_legacy_entry_is_refused(self) -> None:
        def stale(root: Path) -> None:
            legacy = root / check_models.LEGACY_LIST
            legacy.write_text(legacy.read_text(encoding="utf-8") + "m1/MGone\n")

        self.refused(stale, "acceptance-legacy.txt: m1/MGone names no module")

    def test_an_unknown_acceptance_level_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: data.update(acceptance=3)),
            "accept/MAccept: 'acceptance' is 2 or absent",
        )

    # 2. Per-configuration fields.
    def test_a_configuration_without_its_kind_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: config_of(data, "reach-busy").pop("kind")),
            "MAccept/MAccept-reach-busy.cfg: 'kind' is one of",
        )

    def test_a_reach_configuration_names_a_witness(self) -> None:
        def change_data(data: dict) -> None:
            config_of(data, "released-skip-count").update(kind="reach")
            config_of(data, "released-skip-count").pop("fixed_by")

        self.refused(
            accepted(change_data),
            "MAccept/MAccept-released-skip-count.cfg: a reach configuration expects "
            "a violation of a No<Event>Witness",
        )

    def test_a_released_configuration_that_passes_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: config_of(data, "repaired-safety").update(kind="released")),
            "MAccept/MAccept-repaired-safety.cfg: a released configuration keeps a counterexample",
        )

    def test_applies_to_is_required_and_proposed_fails_the_gate(self) -> None:
        self.refused(
            accepted(lambda data: data.pop("applies_to")),
            "MAccept: 'applies_to' is head or proposed",
        )
        self.passes(accepted(lambda data: data.update(applies_to="proposed")))
        with environment(**{check_models.GATE: "1"}):
            self.refused(
                accepted(lambda data: data.update(applies_to="proposed")),
                "MAccept: applies_to is proposed; the gate accepts head only",
            )

    def test_fixed_by_is_required_and_null_only_while_proposed(self) -> None:
        self.refused(
            accepted(lambda data: config_of(data, "released-skip-count").pop("fixed_by")),
            "MAccept-released-skip-count.cfg: 'fixed_by' names the commit of the repair",
        )
        self.refused(
            accepted(lambda data: config_of(data, "released-skip-count").update(fixed_by=None)),
            "'fixed_by' is null only while applies_to is proposed",
        )

    def test_fixed_by_belongs_to_released_configurations(self) -> None:
        self.refused(
            accepted(lambda data: config_of(data, "reach-busy").update(fixed_by="abcdef0")),
            "MAccept-reach-busy.cfg: 'fixed_by' belongs to a released configuration",
        )

    def test_fixed_by_is_an_ancestor_of_head(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            repository = Path(scratch)
            git(repository, "init", "-q", "-b", "main")
            git(repository, "commit", "-q", "--allow-empty", "-m", "base")
            base = git(repository, "rev-parse", "HEAD")
            git(repository, "checkout", "-q", "-b", "side")
            git(repository, "commit", "-q", "--allow-empty", "-m", "side")
            side = git(repository, "rev-parse", "HEAD")
            git(repository, "checkout", "-q", "main")
            with mock.patch.object(check_models, "GIT_ROOT", repository):

                def fixed_by(sha: str) -> Callable[[Path], None]:
                    return accepted(
                        lambda data: config_of(data, "released-skip-count").update(fixed_by=sha)
                    )

                self.refused(fixed_by(side), f"fixed_by {side} is not an ancestor of HEAD")
                self.refused(
                    fixed_by("0123456789abcdef"), "fixed_by 0123456789abcdef is not a commit"
                )
                code, defects = run_on(fixed_by(base))
                self.assertNotIn(f"fixed_by {base}", defects)

    def test_outside_a_git_checkout_the_check_is_skipped_visibly(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            with mock.patch.object(check_models, "GIT_ROOT", Path(scratch)):
                report = self.passes(accepted())
                self.assertIn(
                    "SKIPPED MAccept/MAccept-released-skip-count.cfg: fixed_by "
                    f"{check_models.LEGACY_ORIGIN[:12]}: not a git checkout",
                    report,
                )
                self.assertIn("SKIPPED acceptance-legacy.txt: m1/M1a: not a git checkout", report)
                with environment(**{check_models.GATE: "1"}):
                    self.refused(accepted(), "not a git checkout (a skipped check fails under")

    def test_a_commit_absent_from_a_shallow_clone_is_skipped(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            origin, clone = Path(scratch) / "origin", Path(scratch) / "clone"
            origin.mkdir()
            git(origin, "init", "-q", "-b", "main")
            git(origin, "commit", "-q", "--allow-empty", "-m", "old")
            old = git(origin, "rev-parse", "HEAD")
            git(origin, "commit", "-q", "--allow-empty", "-m", "new")
            git(Path(scratch), "clone", "-q", "--depth", "1", f"file://{origin}", str(clone))
            with mock.patch.object(check_models, "GIT_ROOT", clone):
                _, _, report = run_with_output(
                    accepted(
                        lambda data: config_of(data, "released-skip-count").update(fixed_by=old)
                    )
                )
                self.assertIn(f"fixed_by {old}: absent from a shallow clone", report)

    def test_released_and_guard_configurations_name_their_evidence(self) -> None:
        self.refused(
            accepted(lambda data: config_of(data, "released-skip-count").pop("replayed_by")),
            "MAccept-released-skip-count.cfg: a released configuration names its evidence: "
            "replayed_by or verified_by",
        )

    def test_a_replay_that_is_not_a_test_is_refused(self) -> None:
        self.refused(
            accepted(
                lambda data: config_of(data, "released-skip-count")["replayed_by"][0].update(
                    test="no_such_test"
                )
            ),
            f"replayed_by no_such_test is not a test of {OWNER_TESTS}",
        )

    def test_a_loom_test_is_evidence_and_must_exist(self) -> None:
        def loom(name: str) -> Callable[[dict], None]:
            def change_data(data: dict) -> None:
                released = config_of(data, "released-skip-count")
                released.pop("replayed_by")
                released["verified_by"] = [{"file": LOOM_TESTS, "test": name}]

            return change_data

        self.passes(accepted(loom(LOOM_TEST)))
        self.refused(accepted(loom("no_such_loom_test")), "verified_by no_such_loom_test")

    def test_non_product_is_only_for_comparison(self) -> None:
        def change_data(data: dict) -> None:
            released = config_of(data, "released-skip-count")
            released.pop("replayed_by")
            released.pop("fixed_by")
            released.update(kind="comparison", non_product="a design that was never shipped")

        self.passes(accepted(change_data))
        self.refused(
            accepted(lambda data: config_of(data, "released-skip-count").update(non_product="why")),
            "'non_product' belongs to a comparison configuration",
        )

    def test_a_guard_may_name_a_neighbouring_test_and_how_it_differs(self) -> None:
        def guard(**neighbour: object) -> Callable[[dict], None]:
            def change_data(data: dict) -> None:
                config = config_of(data, "released-skip-count")
                config.pop("replayed_by")
                config.pop("fixed_by")
                config.update(kind="guard", neighbour=neighbour)

            return change_data

        test = {"file": OWNER_TESTS, "test": OWNER_TEST}
        report = self.passes(accepted(guard(tests=[test], differs="another order of the steps")))
        self.assertIn("accept: MAccept consistent, 1 guards with neighbouring evidence", report)
        for differs in ({}, {"differs": ""}, {"differs": "  "}):
            self.refused(
                accepted(guard(tests=[test], **differs)),
                "'neighbour' says how its schedule differs ('differs')",
            )
        self.refused(
            accepted(guard(tests=[{"file": OWNER_TESTS, "test": "no_such_test"}], differs="x")),
            f"neighbour no_such_test is not a test of {OWNER_TESTS}",
        )
        self.refused(
            accepted(guard(tests=[{"file": LOOM_TESTS, "test": LOOM_TEST}], differs="x")),
            f"neighbour file {LOOM_TESTS} is not in 'tests'",
        )

        def with_pending(data: dict) -> None:
            guard(tests=[test], differs="x")(data)
            config_of(data, "released-skip-count")["pending"] = {
                "date": "2026-12-18",
                "reason": "the replay is being written",
            }

        self.refused(accepted(with_pending), "'neighbour' and 'pending' exclude each other")
        self.refused(
            accepted(
                lambda data: config_of(data, "released-skip-count").update(
                    neighbour={"tests": [test], "differs": "x"}
                )
            ),
            "'neighbour' belongs to a guard configuration, not a released one",
        )

    def test_replay_test_pending_is_refused_under_head(self) -> None:
        def pending(directory: Path) -> None:
            readme = directory / "README.md"
            readme.write_text(readme.read_text(encoding="utf-8") + "\nREPLAY-TEST-PENDING\n")

        self.refused(
            accepted(after=pending),
            "MAccept: README.md says REPLAY-TEST-PENDING under applies_to head",
        )

    def test_a_dated_pending_replay_is_accepted_only_off_the_gate(self) -> None:
        def change_data(data: dict) -> None:
            released = config_of(data, "released-skip-count")
            released.pop("replayed_by")
            released["pending"] = {"date": "2026-12-18", "reason": "the replay is being written"}

        self.refused(accepted(change_data), "'pending' replay since 2026-12-18 is refused")
        with environment(**{check_models.ALLOW_PENDING: "1"}):
            report = self.passes(accepted(change_data))
            self.assertIn(
                "PENDING MAccept/MAccept-released-skip-count.cfg: since 2026-12-18", report
            )
        with environment(**{check_models.ALLOW_PENDING: "1", check_models.GATE: "1"}):
            self.refused(accepted(change_data), "'pending' replay since 2026-12-18 is refused")

    # 3. The actions coverage is judged on.
    def test_disabled_actions_name_actions_of_next_with_a_reason(self) -> None:
        self.refused(
            accepted(
                lambda data: config_of(data, "repaired-safety").update(
                    disabled_actions={"Restart": "no restart in this run"}
                )
            ),
            "MAccept-repaired-safety.cfg: disabled action Restart is not an action of Next",
        )
        self.refused(
            accepted(
                lambda data: config_of(data, "repaired-safety").update(
                    disabled_actions={"Start": ""}
                )
            ),
            "'disabled_actions' maps each action to its reason",
        )
        self.refused(
            accepted(
                lambda data: config_of(data, "reach-busy").update(disabled_actions={"Start": "why"})
            ),
            "'disabled_actions' belongs to a repaired configuration",
        )

    def test_mutant_actions_name_actions_of_next(self) -> None:
        self.refused(
            accepted(lambda data: data.update(mutant_actions={"Lose": "only a mutation loses"})),
            "MAccept: mutant action Lose is not an action of Next",
        )

    # 4. Reach witnesses of leads-to properties.
    def test_a_leads_to_property_without_its_witness_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: data.pop("witnesses")),
            "MAccept: property Progress has 1 leads-to clause(s) and 0 reach configuration(s)",
        )

    def test_a_witness_is_a_reach_configuration(self) -> None:
        self.refused(
            accepted(
                lambda data: data["witnesses"]["Progress"].append("MAccept-released-skip-count.cfg")
            ),
            "witness MAccept-released-skip-count.cfg of Progress is not a reach configuration",
        )

    def test_a_stale_witness_entry_is_refused(self) -> None:
        self.refused(
            accepted(lambda data: data["witnesses"].update(Gone=["MAccept-reach-busy.cfg"])),
            "MAccept: 'witnesses' names Gone, no leads-to property checked to pass",
        )

    # 5. Static checks on the module.
    def test_an_overlapping_case_is_refused(self) -> None:
        self.refused(accepted(tla=overlapping), "MAccept: case-guards: CASE in Rank (line 29)")

    def test_a_case_finding_is_suppressed_only_by_a_reasoned_exception(self) -> None:
        exception = {"rule": "case-guards", "subject": "Rank", "reason": "first arm wins"}
        self.passes(accepted(lambda data: data.update(lint_exceptions=[exception]), overlapping))
        self.refused(
            accepted(
                lambda data: data.update(lint_exceptions=[{**exception, "reason": ""}]),
                overlapping,
            ),
            "MAccept: 'lint_exceptions' is a list of {rule, subject, reason}",
        )
        self.refused(
            accepted(lambda data: data.update(lint_exceptions=[exception])),
            "MAccept: lint exception case-guards Rank matches no finding",
        )

    def test_a_state_value_written_only_by_a_mutation_and_read_by_an_invariant(self) -> None:
        def latch(tla: str) -> str:
            return tla.replace(
                '    /\\ phase\' = "done"\n',
                '    /\\ phase\' = IF Mutation = "Half" THEN "half" ELSE "done"\n',
            ).replace("Counted == Terminal", 'Counted == phase # "half" /\\ Terminal')

        self.refused(
            accepted(tla=latch),
            'MAccept: mutant-only-state: state value "half" is written only inside a Mutation '
            "branch and read by Counted",
        )

    def test_a_variable_written_only_by_a_mutation_and_read_by_an_invariant(self) -> None:
        def latch(tla: str) -> str:
            return (
                tla.replace("VARIABLES phase, count", "VARIABLES phase, count, lost")
                .replace("vars == <<phase, count>>", "vars == <<phase, count, lost>>")
                .replace(
                    'Init == phase = "idle" /\\ count = 0',
                    'Init == phase = "idle" /\\ count = 0 /\\ lost = FALSE',
                )
                .replace("    /\\ UNCHANGED count\n", "    /\\ UNCHANGED <<count, lost>>\n")
                .replace(
                    "    /\\ count' = IF",
                    '    /\\ IF Mutation = "Lose" THEN lost\' = TRUE ELSE UNCHANGED lost\n'
                    "    /\\ count' = IF",
                )
                .replace("Counted == Terminal", "Counted == ~lost /\\ Terminal")
            )

        self.refused(
            accepted(tla=latch),
            "MAccept: mutant-only-state: variable lost is written only inside a Mutation branch "
            "and read by Counted",
        )

    def test_an_invariant_that_reads_the_mutation_is_refused(self) -> None:
        def shortcut(tla: str) -> str:
            return tla.replace(
                "Counted == Terminal", 'Counted == Mutation = "SkipCount" \\/ Terminal'
            )

        self.refused(
            accepted(tla=shortcut),
            "MAccept: mutant-only-state: the invariant side Counted reads Mutation",
        )

    # Deadlock checking.
    def test_a_repaired_configuration_keeps_deadlock_checking(self) -> None:
        def no_deadlock(directory: Path) -> None:
            config = directory / "MAccept-repaired-safety.cfg"
            config.write_text(config.read_text(encoding="utf-8") + "CHECK_DEADLOCK FALSE\n")

        self.refused(
            accepted(after=no_deadlock),
            "MAccept/MAccept-repaired-safety.cfg: a repaired configuration keeps deadlock checking on",
        )

    def test_a_configuration_without_deadlock_checking_states_why(self) -> None:
        def no_deadlock(directory: Path) -> None:
            config = directory / "MAccept-released-skip-count.cfg"
            config.write_text(config.read_text(encoding="utf-8") + "CHECK_DEADLOCK FALSE\n")

        self.refused(
            accepted(after=no_deadlock),
            "MAccept-released-skip-count.cfg: CHECK_DEADLOCK FALSE needs 'allow_deadlock'",
        )
        self.passes(
            accepted(
                lambda data: config_of(data, "released-skip-count").update(
                    allow_deadlock="the run stops at the violation"
                ),
                after=no_deadlock,
            )
        )
        self.refused(
            accepted(
                lambda data: config_of(data, "released-skip-count").update(allow_deadlock="why")
            ),
            "'allow_deadlock' on a configuration that checks deadlock",
        )


# --- Action coverage (``run_tlc.py``) -------------------------------------------

# As TLC 2.19 prints it with ``-coverage 1``: the initial predicate first, a
# sub-expression line under each action, the invariants without counts, and a
# disjunct TLC cannot name reported under Next with its location.
COVERAGE = """\
The coverage statistics at 2026-12-18 16:15:14
<Init line 9, col 1 to line 9, col 4 of module MAccept>: 1:1
<Start line 160, col 1 to line 160, col 4 of module MAccept>: 3:3
<Start line 11, col 1 to line 11, col 5 of module MAccept>: 1:1
  line 12, col 5 to line 12, col 20 of module MAccept: 1
<Finish line 16, col 1 to line 16, col 6 of module MAccept (17 5 19 70)>: 1:1
<Quiescent line 22, col 1 to line 22, col 9 of module MAccept>: 0:0
<Next line 24, col 1 to line 24, col 4 of module MAccept (25 8 25 40)>: 0:0
<Next line 24, col 1 to line 24, col 4 of module MAccept (26 8 26 38)>: 2:5
<TypeOK line 34, col 1 to line 34, col 6 of module MAccept>
End of statistics.
"""


def covered(**fields: object) -> run_tlc.Check:
    values: dict = {
        "model": "MAccept",
        "module": Path("MAccept.tla"),
        "config": Path("MAccept-repaired-safety.cfg"),
        "expect": "pass",
        "invariant": None,
        "kind": "repaired",
        "covered": True,
    }
    values.update(fields)
    return run_tlc.Check(**values)


def outcome_of(output: str) -> run_tlc.Outcome:
    return run_tlc.classify(
        output + "Model checking completed. No error has been found.\n", "MAccept"
    )


run_tlc = check_models.run_tlc


class Coverage(unittest.TestCase):
    def test_the_last_report_is_read_per_action(self) -> None:
        earlier = COVERAGE.replace(
            "Quiescent line 22, col 1 to line 22, col 9 of module MAccept>: 0:0",
            "Quiescent line 22, col 1 to line 22, col 9 of module MAccept>: 9:9",
        )
        counts = run_tlc.parse_coverage(earlier + COVERAGE, "MAccept")
        self.assertEqual(
            counts,
            {
                "Start": (4, 4),
                "Finish": (1, 1),
                "Quiescent": (0, 0),
                "Next@25": (0, 0),
                "Next@26": (2, 5),
            },
        )
        self.assertIsNone(run_tlc.parse_coverage("Model checking completed.", "MAccept"))

    def test_an_action_that_never_fires_is_refused(self) -> None:
        defects = run_tlc.coverage_defects(covered(), outcome_of(COVERAGE))
        self.assertIn("action Quiescent never fires and is not in disabled_actions", defects)
        self.assertIn("action Next@25 never fires and is not in disabled_actions", defects)

    def test_disabled_and_mutant_only_actions_are_exempt_and_must_not_fire(self) -> None:
        check = covered(
            disabled=frozenset({"Quiescent", "Start"}), mutant_only=frozenset({"Next@25", "Finish"})
        )
        self.assertEqual(
            run_tlc.coverage_defects(check, outcome_of(COVERAGE)),
            [
                "action Finish is in mutant_actions and fires",
                "action Start is in disabled_actions and fires",
            ],
        )

    def test_a_named_action_tlc_does_not_report_is_refused(self) -> None:
        check = covered(
            disabled=frozenset({"Quiescent", "Gone"}), mutant_only=frozenset({"Next@25"})
        )
        self.assertEqual(
            run_tlc.coverage_defects(check, outcome_of(COVERAGE)),
            ["action Gone is named by the sidecar and not reported by TLC"],
        )

    def test_a_run_without_a_report_is_refused(self) -> None:
        self.assertEqual(
            run_tlc.coverage_defects(covered(), outcome_of("")),
            ["TLC printed no coverage report"],
        )

    def test_across_repaired_configurations_every_action_fires_once(self) -> None:
        first = (covered(disabled=frozenset({"Quiescent", "Next@25"})), outcome_of(COVERAGE))
        fired = COVERAGE.replace("MAccept>: 0:0\n<Next", "MAccept>: 0:3\n<Next")
        second = (covered(disabled=frozenset({"Next@25"})), outcome_of(fired))
        self.assertEqual(
            run_tlc.module_coverage_defects([first, second]),
            ["action Next@25 fires in none of the repaired configurations"],
        )
        mutant = frozenset({"Next@25"})
        first = (covered(mutant_only=mutant, disabled=frozenset({"Quiescent"})), first[1])
        second = (covered(mutant_only=mutant), second[1])
        self.assertEqual(run_tlc.module_coverage_defects([first, second]), [])

    def test_only_repaired_configurations_of_an_accepted_sidecar_are_covered(self) -> None:
        data = accept_sidecar()
        data["_path"] = HERE / "accept" / "MAccept.json"
        data["mutant_actions"] = {"Lose": "only a mutation"}
        config_of(data, "repaired-safety")["disabled_actions"] = {"Quiescent": "why"}
        checks = {check.config.name: check for check in run_tlc.checks_for(data)}
        safety = checks["MAccept-repaired-safety.cfg"]
        self.assertTrue(safety.covered)
        self.assertEqual(safety.disabled, frozenset({"Quiescent"}))
        self.assertEqual(safety.mutant_only, frozenset({"Lose"}))
        self.assertFalse(checks["MAccept-reach-busy.cfg"].covered)
        data.pop("acceptance")
        self.assertFalse(any(check.covered for check in run_tlc.checks_for(data)))


if __name__ == "__main__":
    unittest.main()
