"""Selftests of the trace family ``reactor-wake`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/reactor-wake/trace/`` and changes one thing.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_trace  # noqa: E402


def _retrying(model_check):
    """The selftests run TLC hundreds of times: a run that concluded
    nothing (``inconclusive``: a process that failed, no final account) is
    run once more before a test reads its verdict. The checker itself never
    retries: inconclusive stays inconclusive there."""
    if getattr(model_check, "retries", False):
        return model_check

    def once_more(trace):
        verdict = model_check(trace)
        return model_check(trace) if verdict.kind == "inconclusive" else verdict

    once_more.retries = True
    return once_more


check_trace.model_check = _retrying(check_trace.model_check)

WAKE_DIR = HERE / "reactor-wake" / "trace"
WAKE = (WAKE_DIR / "wake.ndjson").read_text(encoding="utf-8")
WAKE_PLANTED = (WAKE_DIR / "wake-check-outside-lock.ndjson").read_text(encoding="utf-8")
REFUSED = ("malformed", "model-refused")


def rows(text: str = WAKE) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(change: Callable[[dict, list[dict]], None], text: str = WAKE) -> str:
    header, records = rows(text)
    change(header, records)
    return "\n".join(json.dumps(row) for row in [header, *records]) + "\n"


def of(records: list[dict], actor: str) -> list[dict]:
    return [row for row in records if row["actor"] == actor]


def renumbered(records: list[dict]) -> None:
    """Each thread's records numbered again in the file's order."""
    for actor in {row["actor"] for row in records}:
        for seq, row in enumerate(of(records, actor)):
            row["seq"], row["ord"] = seq, seq + 1


def find(records: list[dict], actor: str, action: str, nth: int = 0) -> dict:
    return [row for row in of(records, actor) if row["action"] == action][nth]


class ReactorWake(unittest.TestCase):
    """MWake against a run of `wake::tests::trace` on three threads."""

    def verdict(self, text: str) -> check_trace.Verdict:
        return check_trace.judge(text)

    def refused_by_model(self, text: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def malformed(self, text: str, why: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "malformed", verdict.account)
        self.assertIn(why, verdict.account)

    # The kept traces.

    def test_the_kept_run_is_accepted(self):
        verdict = self.verdict(WAKE)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(WAKE_PLANTED)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        header, records = rows(WAKE)
        self.assertEqual(header["scope"]["order"], check_trace.REAL_THREADS)
        self.assertEqual(header["scope"]["planted"], "none")
        self.assertEqual(
            [row["action"] for row in of(records, "producer2")], ["Publish", "Swap", "End"]
        )
        self.assertTrue(find(records, "producer2", "Swap")["obs"]["pending"])
        planted_header, planted = rows(WAKE_PLANTED)
        self.assertEqual(planted_header["scope"]["planted"], "check-outside-lock")
        # The planted consumer tests the signal outside the lock, first.
        check = find(planted, "consumer", "Check")
        self.assertEqual((check["seq"], check["sync"]), (1, []))

    def test_the_planted_refusal_is_its_check_outside_the_lock(self):
        # The same planted run with its first check moved under the lock it
        # takes next is refused only for its second check, also outside.
        def under_lock(_, records):
            consumer = of(records, "consumer")
            first, lock = consumer[1], consumer[2]
            first["sync"] = list(lock["sync"])
            first["seq"], lock["seq"] = lock["seq"], first["seq"]
            first["ord"], lock["ord"] = lock["ord"], first["ord"]

        self.refused_by_model(edited(under_lock, WAKE_PLANTED))

        def both_under_lock(header, records):
            under_lock(header, records)
            second = find(records, "consumer", "Check", 1)
            second["sync"] = list(find(records, "consumer", "Relock")["sync"])
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(both_under_lock, WAKE_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_without_a_coalesced_signal_lacks_coverage(self):
        # producer2 signals after the consumer's check took producer1's
        # signal: it notifies, and the signal is left pending.
        def uncoalesced(_, records):
            swap = find(records, "producer2", "Swap")
            swap["obs"]["pending"] = False
            end = find(records, "producer2", "End")
            notify = {**swap, "action": "Notify", "obs": {}, "sync": ["wl:4"]}
            records.insert(records.index(end), notify)
            find(records, "consumer", "Final")["obs"]["pending"] = True
            renumbered(records)

        self.assertEqual(self.verdict(edited(uncoalesced)).kind, "coverage-refused")

    # Every observation of every record.

    def test_every_observation_deleted_is_refused(self):
        _, records = rows()
        for index, record in enumerate(records):
            for key in record["obs"]:
                with self.subTest(record=index, action=record["action"], key=key):

                    def drop(_, records, index=index, key=key):
                        records[index]["obs"].pop(key)

                    self.malformed(edited(drop), "observes")

    def test_every_observation_corrupted_is_refused_by_the_model(self):
        _, records = rows()
        for index, record in enumerate(records):
            for key, value in record["obs"].items():
                with self.subTest(record=index, action=record["action"], key=key):

                    def corrupt(_, records, index=index, key=key, value=value):
                        records[index]["obs"][key] = (
                            not value if isinstance(value, bool) else value + 1
                        )

                    self.refused_by_model(edited(corrupt))

    # Dropped, reordered, truncated records.

    def test_every_record_dropped_is_refused(self):
        _, records = rows()
        for index, record in enumerate(records):
            with self.subTest(record=index, actor=record["actor"], action=record["action"]):

                def drop(_, records, index=index):
                    del records[index]
                    renumbered(records)

                self.assertIn(self.verdict(edited(drop)).kind, REFUSED)

    def test_every_step_exchanged_with_the_next_on_its_thread_is_refused(self):
        # Except the two joins, whose order the model does not fix, and the
        # pass with the join of producer1, which had ended before it: a join
        # is a stutter after the producer's end, wherever it falls.
        _, records = rows()
        for actor in {row["actor"] for row in records}:
            steps = of(records, actor)
            for first, second in zip(steps, steps[1:]):
                with self.subTest(actor=actor, first=first["seq"], second=second["seq"]):

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            mine[seq][key], mine[seq + 1][key] = mine[seq + 1][key], mine[seq][key]

                    kind = self.verdict(edited(exchange)).kind
                    if (first["action"], second["action"]) in (("Join", "Join"), ("Pass", "Join")):
                        self.assertEqual(kind, "accepted")
                    else:
                        self.assertIn(kind, REFUSED)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = WAKE.splitlines()
        final = next(n for n, line in enumerate(lines) if '"Final"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records Final")
        self.malformed(WAKE[: len(WAKE) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")

    # The three bad traces of the family's map.

    def test_a_signal_before_its_publication_is_refused_by_the_model(self):
        def early(_, records):
            publish, swap = of(records, "producer1")[:2]
            for key in ("seq", "ord"):
                publish[key], swap[key] = swap[key], publish[key]

        self.refused_by_model(edited(early))

    def test_one_signal_consumed_twice_is_refused_by_the_model(self):
        # The first check consumes a signal before the wait; the second
        # consumes one again: one swap set it.
        def twice(_, records):
            find(records, "consumer", "Check")["obs"]["pending"] = True

        self.refused_by_model(edited(twice))

    def test_a_time_out_is_not_the_notification(self):
        def timed_out(_, records):
            find(records, "consumer", "Relock")["obs"]["timed_out"] = True

        self.refused_by_model(edited(timed_out))

        def no_notify(_, records):
            records.remove(find(records, "producer1", "Notify"))
            for row in records:
                row["sync"] = ["wl:2" if section == "wl:3" else section for section in row["sync"]]
            renumbered(records)

        self.refused_by_model(edited(no_notify))

    # Threads and their edges.

    def test_a_missing_edge_is_refused(self):
        def unsectioned(_, records):
            find(records, "producer1", "Notify")["sync"] = []

        self.malformed(edited(unsectioned), "an edge is missing")

        def unreceived(_, records):
            find(records, "consumer", "Join").pop("recv")

        self.malformed(edited(unreceived), "has keys")

    def test_an_edge_to_a_record_that_does_not_exist_is_refused(self):
        def no_end(_, records):
            records.remove(find(records, "producer1", "End"))

        self.malformed(edited(no_end), "which no other thread sent")

        def beyond(_, records):
            find(records, "consumer", "Pass")["sync"] = ["ll:9"]

        self.malformed(edited(beyond), "an edge is missing")

    def test_a_cycle_is_refused(self):
        # The consumer's pass named the lane's first section and producer1's
        # publication its third: each would follow the other.
        def cycle(_, records):
            find(records, "consumer", "Pass")["sync"] = ["ll:1"]
            find(records, "producer1", "Publish")["sync"] = ["ll:3"]

        self.malformed(edited(cycle), "a cycle")

    def test_a_record_claimed_by_two_threads_is_refused(self):
        def moved(_, records):
            find(records, "producer1", "Swap")["thread"] = "producer2"

        self.malformed(edited(moved), "on thread")

        def shared(_, records):
            row = find(records, "producer1", "Swap")
            row["actor"] = row["thread"] = "producer2"

        self.assertEqual(self.verdict(edited(shared)).kind, "malformed")

    def test_a_section_split_across_threads_is_refused(self):
        def split(_, records):
            find(records, "producer1", "Notify")["sync"] = ["wl:1"]
            for row in records:
                if row["actor"] == "consumer":
                    row["sync"] = [
                        {"wl:3": "wl:2"}.get(section, section) for section in row["sync"]
                    ]

        self.malformed(edited(split), "not one run of one thread")

    # Identities and the scope.

    def test_identity_edits_are_refused(self):
        def third(_, records):
            for row in of(records, "producer2"):
                row["actor"] = row["thread"] = "producer3"

        self.malformed(edited(third), "not a record of")

        def foreign_end(_, records):
            find(records, "producer1", "End")["send"] = "exit:producer2"

        self.malformed(edited(foreign_end), "sent twice")

        def joined_twice(_, records):
            find(records, "consumer", "Join", 1)["recv"] = "exit:producer1"

        self.malformed(edited(joined_twice), "received twice")

        def producer_step(_, records):
            find(records, "consumer", "Pass")["action"] = "Publish"

        self.malformed(edited(producer_step), "not a record of")

    def test_every_scope_value_changed_is_refused(self):
        header, _ = rows()
        for key, value in header["scope"].items():
            with self.subTest(key=key):

                def change(header, _, key=key, value=value):
                    header["scope"][key] = (
                        value + 1
                        if isinstance(value, int)
                        else value + "x"
                        if isinstance(value, str)
                        else value[:1]
                    )

                self.malformed(edited(change), "header")

                def drop(header, _, key=key):
                    header["scope"].pop(key)

                self.malformed(edited(drop), "scope keys")

    def test_the_one_thread_order_is_refused(self):
        def one_thread(header, _):
            header["scope"]["order"] = "one thread: emission order"

        self.malformed(edited(one_thread), "scope order")

    def test_an_unsupported_step_is_refused(self):
        def expired(_, records):
            find(records, "consumer", "Relock")["action"] = "WaitExpired"

        self.malformed(edited(expired), "unsupported")

    def test_a_fixture_substituted_for_another_is_refused(self):
        # A fresh recording is judged by its verdict and its run, the kept
        # file is not compared byte by byte: each substitution must fail.
        family = check_trace.FAMILIES["reactor-wake"]
        recorded = next(fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == WAKE_DIR)
        self.assertIs(check_trace.FAMILIES["reactor-wake"], family)
        renamed = edited(lambda header, _: header["scope"].update(planted="check-outside-lock"))
        for accepted, planted in ((WAKE_PLANTED, WAKE), (WAKE, WAKE), (WAKE, renamed)):
            with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
                (Path(fresh) / "wake.ndjson").write_text(accepted)
                (Path(fresh) / "wake-check-outside-lock.ndjson").write_text(planted)
                with contextlib.redirect_stderr(io.StringIO()):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((WAKE_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)
        with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
            (Path(fresh) / "wake.ndjson").write_text(WAKE)
            (Path(fresh) / "wake-check-outside-lock.ndjson").write_text(WAKE_PLANTED)
            self.assertEqual(
                check_trace.judge_all_recorded(Path(fresh), ((WAKE_DIR, recorded),), False), 0
            )


if __name__ == "__main__":
    unittest.main()
