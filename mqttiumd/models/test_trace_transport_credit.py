"""Selftests of the trace family ``transport-credit`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/transport-credit/trace/`` and changes one thing.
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

CREDIT_DIR = HERE / "transport-credit" / "trace"
CREDIT = (CREDIT_DIR / "credit.ndjson").read_text(encoding="utf-8")
CREDIT_PLANTED = (CREDIT_DIR / "credit-finished-first.ndjson").read_text(encoding="utf-8")
REFUSED = ("malformed", "model-refused")


def rows(text: str = CREDIT) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(change: Callable[[dict, list[dict]], None], text: str = CREDIT) -> str:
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


def past_checks(change: Callable[[dict, list[dict]], None], text: str = CREDIT):
    """The kept trace parsed, then changed: what TLC gets of a trace the
    checks made before TLC would refuse (the run's own claims)."""
    trace = check_trace.parse(text)
    records = [row for rows_of in trace.actors.values() for row in rows_of]
    change(trace.scope, records)
    return trace


A, B = "1:1:1@1:1", "1:1:2@1:1"


def corrupted(key: str, value):
    """A value of the observation's type, different, that the script's
    checks accept: only the model can refuse it."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    if key == "frame":
        return B if value == A else A
    if key == "frames":
        return list(reversed(value)) if len(value) > 1 else ([B] if value == [A] else [A])
    if key == "receipt":
        return [value[0], "Complete" if value[1] != "Complete" else "Failed"]
    if key == "published":
        return [[value[0][0], "Failed"], *value[1:]]
    if key == "code":
        return "cancelled"
    if key == "sizes":
        return [value[0] + 1, *value[1:]]
    raise AssertionError(f"no corruption of {key}")


class TransportCredit(unittest.TestCase):
    """MTransportCredit against a run of `net::tests::credit_trace`: the core
    on the test thread, the task on its reactor thread."""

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
        verdict = self.verdict(CREDIT)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(CREDIT_PLANTED)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        _, records = rows()
        self.assertEqual(find(records, "task", "Retire")["obs"]["frames"], [A])
        self.assertEqual(find(records, "task", "End")["obs"]["code"], "write_timeout")
        # Every byte of the first frame left, and part of the second.
        peer = find(records, "core", "FinishClose")["obs"]["peer"]
        self.assertTrue(2 < peer < 16002, peer)
        self.assertEqual(find(records, "task", "Retire")["obs"]["offset"], peer)
        self.assertEqual(
            find(records, "task", "Publish")["obs"]["published"], [[A, "Complete"], [B, "Failed"]]
        )
        header, planted = rows(CREDIT_PLANTED)
        self.assertEqual(header["scope"]["planted"], "finished-first")
        self.assertEqual(
            [row["action"] for row in of(planted, "task")][:3], ["Take", "Start", "Flag"]
        )

    def test_the_planted_refusal_is_its_early_flag(self):
        # The planted run with its Flag moved after the publication is
        # the accepted run.
        def late(header, records):
            task = of(records, "task")
            flag = task[2]
            records.remove(flag)
            records.insert(records.index(task[-1]) + 1, flag)
            renumbered(records)
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(late, CREDIT_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_without_a_retired_prefix_lacks_coverage(self):
        # The task ends before any frame of its write is whole, one byte of
        # it gone: both fail. Not this run's claim, so past its checks.
        def none_whole(_, records):
            find(records, "task", "Retire")["obs"]["frames"] = []
            find(records, "task", "Retire")["obs"]["offset"] = 1
            find(records, "core", "FinishClose")["obs"]["peer"] = 1
            find(records, "task", "Publish")["obs"]["published"] = [[A, "Failed"], [B, "Failed"]]
            find(records, "core", "Collect")["obs"]["receipt"] = [A, "Failed"]

        self.malformed(edited(none_whole), "the peer read 1 bytes")
        verdict = check_trace.model_check(past_checks(none_whole))
        self.assertEqual(verdict.kind, "coverage-refused", verdict.account)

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
                        records[index]["obs"][key] = corrupted(key, value)

                    changed = edited(corrupt)
                    if record["action"] == "Submit" and key == "frame":
                        self.malformed(changed, "not in the scope's order")
                    elif key == "code":
                        self.malformed(changed, "not the write's write_timeout")
                    elif key == "taken":
                        self.malformed(changed, "of a drain that took")
                    else:
                        self.refused_by_model(changed)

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
        _, records = rows()
        for actor in {row["actor"] for row in records}:
            steps = of(records, actor)
            for first, second in zip(steps, steps[1:]):
                with self.subTest(actor=actor, first=first["action"], second=second["action"]):

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            mine[seq][key], mine[seq + 1][key] = mine[seq + 1][key], mine[seq][key]

                    self.assertIn(self.verdict(edited(exchange)).kind, REFUSED)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = CREDIT.splitlines()
        final = next(n for n, line in enumerate(lines) if '"FinishClose"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records")
        self.malformed(CREDIT[: len(CREDIT) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")

    # The bytes that left, the end's guard, the seal, the drain.

    def test_a_frame_retired_with_a_byte_short_is_refused(self):
        # The socket took one byte of the two-byte first frame, and the
        # retirement says that frame Complete.
        def one_byte(_, records):
            find(records, "task", "Retire")["obs"]["offset"] = 1
            find(records, "core", "FinishClose")["obs"]["peer"] = 1

        self.malformed(edited(one_byte), "the peer read 1 bytes")
        verdict = check_trace.model_check(past_checks(one_byte))
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

        # The task's offset alone, or the peer's count alone, changed.
        for actor, action, key in (("task", "Retire", "offset"), ("core", "FinishClose", "peer")):
            with self.subTest(observation=f"{action}.{key}"):

                def other(_, records, actor=actor, action=action, key=key):
                    find(records, actor, action)["obs"][key] += 1

                self.refused_by_model(edited(other))

    def test_a_write_whose_every_byte_left_retires_every_frame(self):
        # The socket took the last byte as the write's budget ran out: every
        # frame is retired Complete. Legal for the model, not this run.
        def whole(_, records):
            find(records, "task", "Retire")["obs"]["frames"] = [A, B]
            find(records, "task", "Retire")["obs"]["offset"] = 16002
            find(records, "core", "FinishClose")["obs"]["peer"] = 16002
            find(records, "task", "Publish")["obs"]["published"] = [[A, "Complete"], [B, "Complete"]]
            find(records, "core", "Collect", 1)["obs"]["receipt"] = [B, "Complete"]

        self.malformed(edited(whole), "the peer read 16002 bytes")
        verdict = check_trace.model_check(past_checks(whole))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

        # A byte short, the second frame is not whole.
        def short(scope, records):
            whole(scope, records)
            find(records, "task", "Retire")["obs"]["offset"] = 16001
            find(records, "core", "FinishClose")["obs"]["peer"] = 16001

        verdict = check_trace.model_check(past_checks(short))
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def test_a_receipt_lane_timeout_is_not_the_writes(self):
        def lane(_, records):
            find(records, "task", "End")["obs"]["code"] = "write_result_queue_full"

        self.malformed(edited(lane), "not the write's write_timeout")
        # The model: no receipt the lane refused is pending, the peer is
        # there, so the receipt guard cannot have ended the task.
        verdict = check_trace.model_check(past_checks(lane))
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def test_a_seal_that_leaves_admission_open_is_refused_by_the_model(self):
        def open_(_, records):
            find(records, "task", "Seal")["obs"]["accepting"] = True

        self.refused_by_model(edited(open_))

    def test_a_drain_split_over_two_sections_is_refused(self):
        # The two receipts one drain took under one guard, the second said
        # to be in the next section.
        def split(_, records):
            find(records, "core", "Collect", 1)["sync"] = ["rl:3"]

        self.malformed(edited(split), "of a drain that took")

    # The three bad traces of the family's map.

    def test_a_partial_write_completing_its_unwritten_frame_is_refused_by_the_model(self):
        def both(_, records):
            find(records, "task", "Retire")["obs"]["frames"] = [A, B]
            find(records, "task", "Publish")["obs"]["published"] = [[A, "Complete"], [B, "Complete"]]
            find(records, "core", "Collect", 1)["obs"]["receipt"] = [B, "Complete"]

        self.refused_by_model(edited(both))

    def test_a_started_after_its_frames_terminal_receipt_is_refused_by_the_model(self):
        def late_start(_, records):
            publish = find(records, "task", "Publish")
            publish["obs"]["published"].append([B, "Started"])
            collect = find(records, "core", "Collect", 1)
            extra = {**collect, "obs": {"receipt": [B, "Started"], "taken": 3}}
            records.insert(records.index(collect) + 1, extra)
            for row in of(records, "core"):
                if row["action"] == "Collect":
                    row["obs"]["taken"] = 3
            renumbered(records)

        self.refused_by_model(edited(late_start))

    def test_a_close_that_sweeps_a_published_completion_is_refused_by_the_model(self):
        # Under Preserve the core closes before it read the Complete the
        # task published: the sweep would fail that frame.
        def swept(_, records):
            for row in list(of(records, "core")):
                if row["action"] == "Collect":
                    records.remove(row)
            find(records, "core", "Ended")["sync"] = ["rl:2"]
            renumbered(records)

        self.refused_by_model(edited(swept))

    # Threads and their edges.

    def test_a_missing_edge_is_refused(self):
        def unsectioned(_, records):
            find(records, "task", "Take")["sync"] = []

        self.malformed(edited(unsectioned), "an edge is missing")

    def test_an_edge_to_a_record_that_does_not_exist_is_refused(self):
        def no_flag(_, records):
            records.remove(find(records, "task", "Flag"))

        self.malformed(edited(no_flag), "which no other thread sent")

    def test_a_cycle_is_refused(self):
        # The task's seal named the output lock's first section: the core's
        # submissions would follow it and the take would follow them.
        def cycle(_, records):
            find(records, "task", "Seal")["sync"] = ["ol:1"]
            find(records, "core", "Submit")["sync"] = ["ol:2"]
            find(records, "core", "Submit", 1)["sync"] = ["ol:3"]
            find(records, "task", "Take")["sync"] = ["ol:4"]

        self.malformed(edited(cycle), "a cycle")

    def test_a_record_claimed_by_two_threads_is_refused(self):
        def moved(_, records):
            find(records, "task", "Start")["thread"] = "core"

        self.malformed(edited(moved), "on thread")

    # Identities and the scope.

    def test_identity_edits_are_refused(self):
        def foreign(_, records):
            find(records, "task", "Take")["obs"]["frames"] = [A, "1:1:2@1:2"]

        self.malformed(edited(foreign), "not one of the scope's connection")

        def noncanonical(_, records):
            find(records, "core", "Submit")["obs"]["frame"] = "01:1:1@1:1"

        self.malformed(edited(noncanonical), "not a frame identity")

        def swapped(_, records):
            first, second = of(records, "core")[:2]
            first["obs"]["frame"], second["obs"]["frame"] = B, A

        self.malformed(edited(swapped), "not in the scope's order")

        def twice(_, records):
            find(records, "task", "Take")["obs"]["frames"] = [A, A]

        self.malformed(edited(twice), "a frame named twice")

        def renamed(_, records):
            for row in of(records, "task"):
                row["actor"] = row["thread"] = "reactor"

        self.malformed(edited(renamed), "is a record of task")

    def test_every_scope_value_changed_is_refused(self):
        header, _ = rows()
        for key, value in header["scope"].items():
            with self.subTest(key=key):

                def change(header, _, key=key, value=value):
                    header["scope"][key] = (
                        not value
                        if isinstance(value, bool)
                        else value + 1
                        if isinstance(value, int)
                        else value + "x"
                        if isinstance(value, str)
                        else value[:1]
                    )

                self.malformed(edited(change), "header")

    def test_a_planted_verdict_is_credited_only_for_its_early_flag(self):
        # The planted recording with a wrong retirement too is refused by
        # the model, but not only for its Flag: with the Flag after the
        # publication it is still refused.
        recorded = next(
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == CREDIT_DIR
        )

        def wrong_retire(_, records):
            find(records, "task", "Retire")["obs"]["frames"] = []

        with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
            (Path(fresh) / "credit.ndjson").write_text(CREDIT)
            (Path(fresh) / "credit-finished-first.ndjson").write_text(
                edited(wrong_retire, CREDIT_PLANTED)
            )
            with contextlib.redirect_stderr(io.StringIO()):
                status = check_trace.judge_all_recorded(
                    Path(fresh), ((CREDIT_DIR, recorded),), update=False
                )
            self.assertEqual(status, 1)
            (Path(fresh) / "credit-finished-first.ndjson").write_text(CREDIT_PLANTED)
            self.assertEqual(
                check_trace.judge_all_recorded(Path(fresh), ((CREDIT_DIR, recorded),), False), 0
            )

    def test_a_fixture_substituted_for_another_is_refused(self):
        recorded = next(
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == CREDIT_DIR
        )
        renamed = edited(lambda header, _: header["scope"].update(planted="finished-first"))
        for accepted, planted in ((CREDIT_PLANTED, CREDIT), (CREDIT, CREDIT), (CREDIT, renamed)):
            with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
                (Path(fresh) / "credit.ndjson").write_text(accepted)
                (Path(fresh) / "credit-finished-first.ndjson").write_text(planted)
                with contextlib.redirect_stderr(io.StringIO()):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((CREDIT_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)


if __name__ == "__main__":
    unittest.main()
