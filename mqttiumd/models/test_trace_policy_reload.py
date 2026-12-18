"""Selftests of the trace family ``policy-reload`` (``trace_policy_reload.py``).

Run from ``mqttiumd/`` (TLC needs Java)::

    python -B models/test_trace_policy_reload.py

``test_check_trace.py`` runs them too. The kept traces get their four
verdicts (accepted, model-refused, coverage-refused, and malformed once
edited); each other test starts from the accepted run, changes one thing
and expects a refusal by the stage that should give it.
"""

from __future__ import annotations

import json
import sys
import unittest
from collections.abc import Callable
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_trace  # noqa: E402

PR_DIR = HERE / "policy-reload" / "trace"
FULL = (PR_DIR / "reload.ndjson").read_text(encoding="utf-8")
NO_FENCE = (PR_DIR / "reload-no-fence-on-deferral.ndjson").read_text(encoding="utf-8")
ONE_PAGE = (PR_DIR / "reload-one-page.ndjson").read_text(encoding="utf-8")


def rows(text: str) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(text: str, change: Callable[[dict, list[dict]], None]) -> str:
    header, records = rows(text)
    change(header, records)
    return "\n".join(json.dumps(row) for row in [header, *records]) + "\n"


def renumbered(records: list[dict]) -> None:
    """Every actor's sequence 0, 1, 2, ... and the ordinals 1..N, in the
    file's order."""
    seqs: dict[str, int] = {}
    for ordinal, row in enumerate(records, 1):
        row["ord"] = ordinal
        row["seq"] = seqs.get(row["actor"], 0)
        seqs[row["actor"]] = row["seq"] + 1


def find(records: list[dict], action: str, nth: int = 0, **obs) -> dict:
    return [
        row
        for row in records
        if row["action"] == action and all(row["obs"].get(k) == v for k, v in obs.items())
    ][nth]


def index_of(records: list[dict], row: dict) -> int:
    return next(i for i, other in enumerate(records) if other is row)


class PolicyReload(unittest.TestCase):
    """The family policy-reload: two events with a deferred page, a held
    CONNECT and a revocation; the same run under the writer mutant
    NoFenceOnDeferral; one clean one-page reload."""

    def verdict(self, text: str) -> check_trace.Verdict:
        return check_trace.judge(text)

    def kind(self, text: str, expected: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, expected, verdict.account)

    def malformed(self, text: str, why: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "malformed", verdict.account)
        self.assertIn(why, verdict.account)

    # The four verdicts.

    def test_the_full_run_is_accepted(self):
        self.kind(FULL, "accepted")

    def test_the_planted_run_is_refused_by_the_model(self):
        self.kind(NO_FENCE, "model-refused")

    def test_the_one_page_reload_is_refused_for_coverage_only(self):
        self.kind(ONE_PAGE, "coverage-refused")

    def test_an_observation_deleted_is_malformed(self):
        def deleted(_, records):
            del find(records, "Exec")["obs"]["purging"]

        self.malformed(edited(FULL, deleted), "observes")

    # The kept runs are the runs they name.

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        header, records = rows(FULL)
        self.assertEqual(header["family"], "policy-reload")
        self.assertEqual((header["scope"]["run"], header["scope"]["planted"]), ("full", "none"))
        self.assertEqual(sum(row["action"] == "Sighup" for row in records), 2)
        deferred = find(records, "Exec", outcome="deferred")
        self.assertTrue(deferred["obs"]["purging"], "the fence is up on the deferred page")
        self.assertEqual(rows(NO_FENCE)[0]["scope"]["planted"], "no-fence-on-deferral")
        self.assertEqual(rows(ONE_PAGE)[0]["scope"]["run"], "one-page")
        self.assertEqual(sum(row["action"] == "Exec" for row in rows(ONE_PAGE)[1]), 1)

    def test_the_planted_refusal_is_the_deferred_page_without_its_fence(self):
        # The planted run with the fence observed up on its deferred page
        # is accepted: the model refuses that record.
        deferred = find(rows(NO_FENCE)[1], "Exec", outcome="deferred")
        self.assertFalse(deferred["obs"]["purging"])

        def fenced(_, records):
            find(records, "Exec", outcome="deferred")["obs"]["purging"] = True

        self.kind(edited(NO_FENCE, fenced), "accepted")

    # Edits of the accepted run the model refuses.

    def test_a_fence_down_after_a_page_that_has_more_is_refused(self):
        def down(_, records):
            find(records, "Exec", outcome="more")["obs"]["purging"] = False

        self.kind(edited(FULL, down), "model-refused")

    def test_a_page_that_removes_nothing_said_to_remove_is_refused(self):
        def removes(header, records):
            last = [row for row in records if row["action"] == "Exec"][-1]
            last["obs"]["removed"] = not last["obs"]["removed"]

        self.kind(edited(FULL, removes), "model-refused")

    def test_an_answer_delivered_before_its_page_ran_is_refused(self):
        def early(_, records):
            at = index_of(records, find(records, "Exec", outcome="more"))
            self.assertEqual(records[at + 1]["action"], "Deliver")
            records[at], records[at + 1] = records[at + 1], records[at]
            renumbered(records)

        self.kind(edited(FULL, early), "model-refused")

    def test_an_event_completed_with_its_removed_session_held_is_refused(self):
        # The step that completes the first event observes the session
        # still there.
        def held(_, records):
            completing = next(
                row
                for row in records
                if row["action"] == "Step"
                and row["obs"]["gen"] != records[0]["obs"]["gen"]
            )
            previous = next(
                row
                for row in reversed(records[: index_of(records, completing)])
                if row["actor"] == "coord"
            )
            completing["obs"] = json.loads(json.dumps(previous["obs"]))
            for key in ("next", "immediate", "due", "covers"):
                completing["obs"].pop(key, None)
            completing["obs"]["gen"] = records[0]["obs"]["gen"] + 1

        self.kind(edited(FULL, held), "model-refused")

    def test_a_wait_without_the_deferred_pages_instant_is_refused(self):
        def unbounded(_, records):
            find(records, "Drain", next="wait", due=50)["obs"]["due"] = None

        self.kind(edited(FULL, unbounded), "model-refused")

    def test_a_wait_past_the_deferred_pages_instant_is_refused(self):
        def late(_, records):
            find(records, "Drain", next="wait", due=50)["obs"]["covers"] = False

        self.kind(edited(FULL, late), "model-refused")

    def test_a_wait_over_immediate_work_is_refused(self):
        # A pass that went on, said to wait for a signal.
        def waits(_, records):
            row = find(records, "Drain", next="scan")
            row["obs"]["next"] = "wait"
            row["obs"]["due"] = None

        self.kind(edited(FULL, waits), "model-refused")

    def test_a_connect_released_during_the_second_event_is_refused(self):
        def released(_, records):
            second = records[0]["obs"]["gen"] + 2
            for row in records:
                ev = row["obs"].get("event")
                if ev is not None and ev["g"] == second and ev["held"] == 1:
                    ev["held"] = 0
                    return

        self.kind(edited(FULL, released), "model-refused")

    def test_a_record_dropped_is_refused(self):
        for action in ("Exec", "Deliver", "Head", "Step", "Drain", "Sighup", "Tick", "Connect"):
            with self.subTest(action=action):

                def dropped(_, records, action=action):
                    records.remove(find(records, action))
                    renumbered(records)

                verdict = self.verdict(edited(FULL, dropped))
                self.assertIn(verdict.kind, ("model-refused", "malformed"), verdict.account)

    # Malformed before TLC.

    def test_a_trace_cut_before_its_outcome_is_malformed(self):
        def cut(_, records):
            del records[-1]

        self.malformed(edited(FULL, cut), "truncated")

    def test_every_scope_value_changed_is_malformed(self):
        header, _ = rows(FULL)
        for key, value in header["scope"].items():
            with self.subTest(key=key):

                def changed(header, _, key=key, value=value):
                    header["scope"][key] = 1 if isinstance(value, str) else "1"

                self.assertEqual(self.verdict(edited(FULL, changed)).kind, "malformed")

    def test_an_unknown_label_is_malformed(self):
        def unknown(_, records):
            find(records, "Tick")["action"] = "Sleep"

        self.malformed(edited(FULL, unknown), "no model action")

    def test_a_third_sighup_is_malformed(self):
        def third(_, records):
            sighup = find(records, "Sighup")
            records.insert(index_of(records, sighup), dict(sighup))
            renumbered(records)

        self.malformed(edited(FULL, third), "SIGHUPs")

    def test_an_answer_received_twice_is_malformed(self):
        def twice(_, records):
            heads = [row for row in records if row["action"] == "Head" and "recv" in row]
            heads[1]["recv"] = heads[0]["recv"]

        self.malformed(edited(FULL, twice), "received twice")


if __name__ == "__main__":
    unittest.main()
