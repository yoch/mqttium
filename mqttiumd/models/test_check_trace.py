"""Tests of ``check_trace.py``: the checker refuses what it claims to check.

Run from ``mqttiumd/`` (TLC needs Java)::

    python -B models/test_check_trace.py

Each test starts from a kept trace, recorded from replay R2
(``models/shard-stop/trace/r2.ndjson``) or R1 and its control
(``models/session-open-batch/trace/``), which must be accepted, changes
one thing and expects a refusal by the stage that should give it: the
script's own checks, or TLC on the trace specification. A trace whose
records are left consistent with each other (sequence numbers renumbered,
causes kept) is refused only if the model refuses it.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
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

TRACE_DIR = HERE / "shard-stop" / "trace"
RECORDED = (TRACE_DIR / "r2.ndjson").read_text(encoding="utf-8")

# The verdict that says TLC ran and the model refused the trace.
BY_MODEL = "model-refused"


def rows(text: str = RECORDED) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def text_of(header: dict, records: list[dict]) -> str:
    return "\n".join(json.dumps(row) for row in [header, *records]) + "\n"


def changed(change: Callable[[dict, list[dict]], None]) -> str:
    header, records = rows()
    change(header, records)
    return text_of(header, records)


def find(records: list[dict], actor: str, action: str, nth: int = 0) -> dict:
    return [row for row in records if row["actor"] == actor and row["action"] == action][nth]


def renumber(records: list[dict], actor: str) -> None:
    """Make an actor's sequence 0, 1, 2, ... again in the file's order, and
    the emission ordinals 1..N in the file's order."""
    for seq, row in enumerate(row for row in records if row["actor"] == actor):
        row["seq"] = seq
    for ordinal, row in enumerate(records, 1):
        row["ord"] = ordinal


def swap_places(first: dict, second: dict) -> None:
    """Exchange two records' places in their actor's sequence and in the
    emission order."""
    for key in ("seq", "ord"):
        first[key], second[key] = second[key], first[key]


class Checker(unittest.TestCase):
    def refused(self, text: str, why: str) -> str:
        verdict = check_trace.judge(text)
        if why == BY_MODEL:
            self.assertEqual(verdict.kind, "model-refused", verdict.account)
        else:
            self.assertEqual(verdict.kind, "malformed", verdict.account)
            self.assertIn(why, verdict.account)
        return verdict.account

    def test_the_recorded_trace_is_accepted(self):
        verdict = check_trace.judge(RECORDED)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_kept_trace_is_the_text_the_script_reads(self):
        # The selftests below change this trace; a refusal of the original
        # would make each of them vacuous.
        header, records = rows()
        self.assertEqual(header["family"], "shard-stop")
        self.assertEqual(
            {row["actor"] for row in records}, {"coord", "writer", "shard1", "shard2"}
        )

    # The header.

    def test_an_unknown_schema_is_refused(self):
        text = changed(lambda header, _: header.update(schema="mqttiumd-trace/v2"))
        self.refused(text, "unknown schema")

    def test_an_unknown_family_is_refused(self):
        text = changed(lambda header, _: header.update(family="wake"))
        self.refused(text, "unknown family")

    def test_another_scope_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(shards=[1]))
        self.refused(text, "scope shards is [1]")

    # Dropped observations.

    def test_a_dropped_redrain_is_refused_by_the_model(self):
        def drop(_, records):
            records.remove(find(records, "shard1", "LaneRecv"))
            renumber(records, "shard1")

        self.refused(changed(drop), BY_MODEL)

    def test_a_dropped_lane_close_is_refused_by_the_model(self):
        def drop(_, records):
            records.remove(find(records, "coord", "CloseLane", 3))
            renumber(records, "coord")

        self.refused(changed(drop), BY_MODEL)

    def test_a_dropped_stop_load_is_refused_by_the_model(self):
        def drop(_, records):
            records.remove(find(records, "shard1", "StopLoad"))
            renumber(records, "shard1")

        self.refused(changed(drop), BY_MODEL)

    def test_a_dropped_record_with_its_number_is_refused(self):
        def drop(_, records):
            records.remove(find(records, "shard2", "LaneEmpty"))

        self.refused(changed(drop), "is not 0, 1, 2")

    # Reordered observations.

    def test_a_receive_before_the_stop_load_is_refused_by_the_model(self):
        def swap(_, records):
            swap_places(find(records, "shard1", "StopLoad"), find(records, "shard1", "LaneRecv"))

        self.refused(changed(swap), BY_MODEL)

    def test_lanes_closed_after_stop_was_accepted_are_refused_by_the_model(self):
        def swap(_, records):
            close = find(records, "coord", "CloseLane", 3)
            accept = find(records, "coord", "WriterAcceptStop")
            swap_places(close, accept)
            close["obs"]["closed"], accept["obs"]["closed"] = (
                accept["obs"]["closed"],
                close["obs"]["closed"][:3],
            )

        self.refused(changed(swap), BY_MODEL)

    def test_the_writer_asked_to_stop_before_the_joins_is_refused_by_the_model(self):
        def swap(_, records):
            swap_places(
                find(records, "coord", "CoordJoinsDone"),
                find(records, "coord", "WriterRequestStop"),
            )

        self.refused(changed(swap), BY_MODEL)

    # Truncated traces.

    def test_a_trace_cut_after_a_record_is_refused(self):
        lines = RECORDED.splitlines()
        self.refused("\n".join(lines[: len(lines) - 3]) + "\n", "truncated")

    def test_a_trace_cut_inside_a_record_is_refused(self):
        self.refused(RECORDED[: len(RECORDED) - 20], "not JSON")

    def test_a_trace_with_only_its_header_is_refused(self):
        self.refused(RECORDED.splitlines()[0] + "\n", "projection onto the model is empty")

    # Corrupted observations.

    def test_a_corrupted_stop_load_is_refused_by_the_model(self):
        text = changed(lambda _, r: find(r, "shard1", "StopLoad")["obs"].update(stop=False))
        self.refused(text, BY_MODEL)

    def test_a_corrupted_in_flight_count_at_exit_is_refused_by_the_model(self):
        text = changed(lambda _, r: find(r, "shard2", "ShardExitOk")["obs"].update(inflight=1))
        self.refused(text, BY_MODEL)

    def test_a_terminal_debt_is_refused_by_the_model(self):
        def debt(_, records):
            find(records, "shard2", "ShardExitOk")["obs"]["debts"]["work_reads"] = 1

        self.refused(changed(debt), BY_MODEL)

    def test_a_corrupted_close_count_is_refused_by_the_model(self):
        def close(_, records):
            find(records, "coord", "CloseLane", 1)["obs"]["closed"] = [[1, "request"]]

        self.refused(changed(close), BY_MODEL)

    def test_a_corrupted_outcome_is_refused_by_the_model(self):
        def report(_, records):
            obs = find(records, "coord", "CoordReport")["obs"]
            obs["outcome"], obs["stopped_journalled"] = "incomplete", False

        self.refused(changed(report), BY_MODEL)

    def test_a_join_of_a_shard_left_running_is_refused_by_the_model(self):
        def left(_, records):
            obs = find(records, "coord", "CoordJoinsDone")["obs"]
            obs["left_running"], obs["joined"] = True, [1]

        self.refused(changed(left), BY_MODEL)

    def test_an_unknown_label_is_refused(self):
        def label(_, records):
            find(records, "shard2", "LaneEmpty")["action"] = "LaneDropped"

        self.refused(changed(label), "no model action")

    def test_a_missing_observation_is_refused(self):
        text = changed(lambda _, r: find(r, "shard1", "StopLoad")["obs"].pop("stop"))
        self.refused(text, "observes")

    # Causes.

    def test_a_receive_that_nobody_sent_is_refused(self):
        text = changed(lambda _, r: find(r, "coord", "CoordSend").update(send="lane1:2"))
        self.refused(text, "which no other actor sent")

    def test_lane_messages_out_of_order_are_refused(self):
        def renamed(_, records):
            find(records, "coord", "CoordSend")["send"] = "lane1:2"
            find(records, "shard1", "LaneRecv")["recv"] = "lane1:2"

        self.refused(changed(renamed), "numbered")

    def test_a_record_of_another_actor_is_refused(self):
        text = changed(lambda _, r: find(r, "writer", "WriterConsumeStop").update(actor="coord"))
        self.refused(text, "is a record of writer")

    def test_a_shard_that_exits_without_stopping_is_refused_by_the_model(self):
        text = changed(lambda _, r: find(r, "shard2", "ShardExitOk")["obs"].update(stopping=False))
        self.refused(text, BY_MODEL)

    # The family's mutated trace: a wrong behaviour of the product.

    def test_the_recorded_run_without_the_redrain_is_refused_by_the_model(self):
        text = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
        self.refused(text, BY_MODEL)

    def test_a_mandatory_action_not_witnessed_is_refused_by_the_model(self):
        # A run where the shard had no message to re-drain: consistent, and
        # a correct behaviour, but it does not witness the re-drain.
        def no_message(_, records):
            records.remove(find(records, "coord", "CoordSend"))
            records.remove(find(records, "shard1", "LaneRecv"))
            renumber(records, "coord")
            renumber(records, "shard1")

        self.assertEqual(check_trace.judge(changed(no_message)).kind, "coverage-refused")


SOB_DIR = HERE / "session-open-batch" / "trace"
R1 = (SOB_DIR / "r1.ndjson").read_text(encoding="utf-8")
R1_CONTROL = (SOB_DIR / "r1-control.ndjson").read_text(encoding="utf-8")
R1_PLANTED = (SOB_DIR / "r1-undecided-as-refused.ndjson").read_text(encoding="utf-8")

# The kept traces of session-open-batch, their names in the tests below.
SOB_TRACES = {"r1": R1, "control": R1_CONTROL}


def edited(text: str, change: Callable[[dict, list[dict]], None]) -> str:
    header, records = rows(text)
    change(header, records)
    return text_of(header, records)


def renumbered(records: list[dict]) -> None:
    """Every actor's sequence 0, 1, 2, ... and the emission ordinals 1..N,
    in the file's order."""
    for actor in {row["actor"] for row in records}:
        renumber(records, actor)


def other_of(value, choices):
    """Another value among ``choices``."""
    return next(choice for choice in choices if choice != value)


def corrupted(key: str, value, record: dict, records: list[dict]):
    """A value of the observation's own type, different from ``value``,
    that the script's checks accept: only the model can refuse it."""
    ops = sorted({row["obs"]["op"] for row in records if "op" in row["obs"]})
    clients = sorted({row["obs"]["client"] for row in records if "client" in row["obs"]})
    if isinstance(value, bool):
        return not value
    if key == "op":
        return other_of(value, ops)
    if key == "client":
        return other_of(value, clients)
    if key in ("sessions", "capacity", "incarnation", "epoch"):
        return value + 1
    if key == "members":
        return list(reversed(value)) if len(value) > 1 else [other_of(value[0], ops)]
    if key == "receipts":
        return [other_of(value[0], ("committed", "refused")), *value[1:]]
    if key in ("store", "owner"):
        return value[1:] if value else clients[:1]
    if key in ("before", "after", "receipt"):
        return other_of(value, ("none", "committed", "fenced"))
    if key == "reply":
        return other_of(value, ("committed", "refused", "unknown"))
    if key == "outcome":
        return other_of(value, ("committed", "fenced"))
    raise AssertionError(f"no corruption of {key}")


class SessionOpenBatch(unittest.TestCase):
    """The family session-open-batch: replay R1, its refused control, and R1
    under the runtime mutant that applies an undecided answer as refused."""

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

    def test_r1_and_its_control_are_accepted(self):
        for name, text in SOB_TRACES.items():
            with self.subTest(name):
                verdict = self.verdict(text)
                self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        header, records = rows(R1)
        self.assertEqual(header["family"], "session-open-batch")
        self.assertEqual(header["scope"]["fault"], "lose-answer")
        self.assertEqual([row["action"] for row in records][-1], "Settled")
        self.assertEqual(rows(R1_CONTROL)[0]["scope"]["fault"], "withhold")
        self.assertEqual(rows(R1_PLANTED)[0]["scope"]["planted"], "undecided-as-refused")
        # The durable receipt of A's open is read from the store, committed,
        # while the reply the owner stepped first is unknown.
        group = next(row for row in records if row["action"] == "GroupCommit")
        self.assertEqual(group["obs"]["receipts"], ["committed", "committed"])
        first = next(row for row in records if row["action"] == "OwnerResult")
        self.assertEqual(first["obs"]["reply"], "unknown")

    # The planted run and coverage.

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        # model-refused is the verdict of the TLC run without coverage.
        self.refused_by_model(R1_PLANTED)

    def test_the_planted_refusal_is_the_reply_against_the_receipt(self):
        # The same run, the reply the owner stepped for A read as unknown
        # and A resolved from its receipt, as R1 does, is accepted: the
        # refusal comes from the refused reply of a committed open.
        _, planted = rows(R1_PLANTED)
        _, r1 = rows(R1)
        self.assertEqual(
            [row["action"] for row in planted[:5]], [row["action"] for row in r1[:5]]
        )
        first = next(row for row in planted if row["action"] == "OwnerResult")
        self.assertEqual(first["obs"]["reply"], "refused")
        self.assertEqual(first["obs"]["op"], planted[0]["obs"]["op"])
        group = next(row for row in planted if row["action"] == "GroupCommit")
        self.assertEqual(group["obs"]["receipts"][0], "committed")
        # The writer handed A's answer as unknown, as in R1.
        answer = next(row for row in planted if row["action"] == "Answer")
        self.assertEqual(answer["obs"], {"op": planted[0]["obs"]["op"], "reply": "unknown"})

    def test_a_legal_run_without_the_lost_answer_lacks_coverage(self):
        # A's answer arrives: no resolution. Legal, but R1's race is not
        # exercised.
        def answered(_, records):
            a_op = records[0]["obs"]["op"]
            answers = [r for r in records if r["action"] == "Answer" and r["obs"]["op"] == a_op]
            answers[0]["obs"]["reply"] = "committed"
            records.remove(answers[1])
            for row in [r for r in records if r["obs"].get("op") == a_op]:
                if row["action"] == "Answer":
                    continue
                elif row["action"] in ("ResolveAsk", "Resolve", "OwnerResult") and (
                    row["action"] != "OwnerResult" or row["obs"]["reply"] == "unknown"
                ):
                    records.remove(row)
            renumbered(records)

        self.assertEqual(self.verdict(edited(R1, answered)).kind, "coverage-refused")

    def test_r1_named_as_the_control_lacks_the_fence(self):
        def control(header, _):
            header["scope"].update(replay="r1-withheld-open", fault="withhold")

        self.assertEqual(self.verdict(edited(R1, control)).kind, "coverage-refused")

    # Every observation of every record.

    def test_every_observation_deleted_is_refused(self):
        for name, text in SOB_TRACES.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                for key in record["obs"]:
                    with self.subTest(trace=name, record=index, action=record["action"], key=key):

                        def drop(_, records, index=index, key=key):
                            records[index]["obs"].pop(key)

                        self.malformed(edited(text, drop), "observes")

    def test_every_observation_corrupted_is_refused_by_the_model(self):
        for name, text in SOB_TRACES.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                for key, value in record["obs"].items():
                    with self.subTest(trace=name, record=index, action=record["action"], key=key):

                        def corrupt(_, records, index=index, key=key, value=value):
                            records[index]["obs"][key] = corrupted(
                                key, value, records[index], records
                            )

                        if key == "incarnation":
                            # Every operation is then of another store.
                            self.malformed(edited(text, corrupt), "another store incarnation")
                        elif key == "epoch":
                            # Every operation is then of another epoch.
                            self.malformed(edited(text, corrupt), "another owner or epoch")
                        else:
                            self.refused_by_model(edited(text, corrupt))

    # Dropped, reordered, truncated records.

    def test_every_record_dropped_is_refused(self):
        for name, text in SOB_TRACES.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                with self.subTest(trace=name, record=index, action=record["action"]):

                    def drop(_, records, index=index):
                        del records[index]
                        renumbered(records)

                    changed_text = edited(text, drop)
                    if record["action"] == "Settled":
                        self.malformed(changed_text, "truncated")
                    else:
                        self.refused_by_model(changed_text)

    def test_a_record_dropped_with_its_number_is_refused(self):
        self.malformed(edited(R1, lambda _, records: records.pop(3)), "is not 0, 1, 2")

    def test_an_answer_stepped_before_the_writer_gave_it_is_refused(self):
        # The owner's unknown answer of A moved before the group commit: no
        # answer of A exists yet.
        def early(_, records):
            group = next(r for r in records if r["action"] == "GroupCommit")
            unknown = next(r for r in records if r["obs"].get("reply") == "unknown")
            records.remove(unknown)
            records.insert(records.index(group), unknown)
            renumbered(records)

        self.refused_by_model(edited(R1, early))

    def test_a_resolution_before_it_was_asked_is_refused(self):
        def early(_, records):
            ask = next(r for r in records if r["action"] == "ResolveAsk")
            resolve = next(r for r in records if r["action"] == "Resolve")
            records.remove(resolve)
            records.insert(records.index(ask), resolve)
            renumbered(records)

        self.refused_by_model(edited(R1, early))

    def test_a_committed_reply_applied_before_the_commit_is_refused(self):
        def early(_, records):
            group = next(r for r in records if r["action"] == "GroupCommit")
            reply = next(r for r in records if r["obs"].get("reply") == "committed")
            records.remove(reply)
            records.insert(records.index(group), reply)
            renumbered(records)

        self.refused_by_model(edited(R1, early))

    def test_the_recorded_order_is_followed(self):
        # Two records of two actors exchanged in the emission order only,
        # each actor's sequence kept: the writer takes a group of B's open
        # before the owner submitted it.
        def exchanged(_, records):
            group = next(r for r in records if r["action"] == "GroupTaken")
            submit = records[1]
            self.assertEqual(group["ord"], submit["ord"] + 1)
            group["ord"], submit["ord"] = submit["ord"], group["ord"]

        self.refused_by_model(edited(R1, exchanged))

    def test_a_trace_cut_before_it_settled_is_refused(self):
        lines = R1.splitlines()
        self.malformed("\n".join(lines[:-1]) + "\n", "truncated")

    def test_a_trace_cut_inside_a_record_is_refused(self):
        self.malformed(R1[:-20], "not JSON")

    def test_a_trace_with_only_its_header_is_refused(self):
        self.malformed(R1.splitlines()[0] + "\n", "projection onto the model is empty")

    # Identities, not counts.

    def test_a_group_naming_an_operation_never_submitted_is_refused(self):
        def stranger(_, records):
            group = next(r for r in records if r["action"] == "GroupCommit")
            group["obs"]["members"][1] = "1:0:1:9"

        self.refused_by_model(edited(R1, stranger))

    def test_operations_of_another_incarnation_are_refused(self):
        def stranger(_, records):
            for row in records:
                if row["obs"].get("op") == "1:0:1:2":
                    row["obs"]["op"] = "2:0:1:2"

        self.malformed(edited(R1, stranger), "another store incarnation")

    def test_a_third_client_is_beyond_the_scope(self):
        def third(_, records):
            records[-1]["obs"]["store"].append(["r1-c", "9", "none"])

        self.malformed(edited(R1, third), "beyond the scope")

    # The header's scope.

    def test_every_scope_value_changed_is_refused(self):
        header, _ = rows(R1)
        for key, value in header["scope"].items():
            with self.subTest(key=key):
                if isinstance(value, int):
                    other = value + 1
                elif isinstance(value, list):
                    other = [*value, "r1-c"]
                else:
                    other = value + "-other"

                def change(header, _, key=key, other=other):
                    header["scope"][key] = other

                self.malformed(edited(R1, change), "header")

    def test_a_scope_value_of_another_json_type_is_refused(self):
        for key, other in (("clients", 2.0), ("capacity", "4096"), ("max_concurrent", True)):
            with self.subTest(key=key):

                def change(header, _, key=key, other=other):
                    header["scope"][key] = other

                self.malformed(edited(R1, change), "header")

    def test_a_scope_mixing_two_runs_is_refused(self):
        def mixed(header, _):
            header["scope"]["replay"] = "r1-withheld-open"

        self.malformed(edited(R1, mixed), "no run of the family")

    def test_a_missing_scope_key_is_refused(self):
        self.malformed(
            edited(R1, lambda header, _: header["scope"].pop("fault")), "scope keys"
        )

    # Labels the family does not support.

    def test_a_resume_is_refused_by_the_model(self):
        def resume(_, records):
            records[0]["obs"].update(creates=False, member=True)

        self.refused_by_model(edited(R1, resume))

    def test_another_lifecycle_command_is_refused_as_unsupported(self):
        def other(_, records):
            records[0]["action"] = "SubmitOther"
            records[0]["obs"] = {"op": records[0]["obs"]["op"]}

        self.malformed(edited(R1, other), "unsupported")

    def test_a_commit_not_in_one_transaction_is_refused_as_unsupported(self):
        def other(_, records):
            next(r for r in records if r["action"] == "GroupCommit")["action"] = "GroupCommitOther"

        self.malformed(edited(R1, other), "unsupported")

    def test_a_record_of_another_actor_is_refused(self):
        def moved(_, records):
            next(r for r in records if r["action"] == "GroupCommit")["actor"] = "coord"

        self.malformed(edited(R1, moved), "is a record of writer")

    # A check that did not end proves nothing.

    def test_a_timed_out_check_is_inconclusive(self):
        original = check_trace.run_tlc_process

        def fake(*_args, **_kwargs):
            return check_trace.TlcRun(None, Inconclusive.VIOLATED, True)

        check_trace.run_tlc_process = fake
        self.addCleanup(setattr, check_trace, "run_tlc_process", original)
        self.assertEqual(self.verdict(R1).kind, "inconclusive")
        self.assertEqual(self.verdict(R1_PLANTED).kind, "inconclusive")

    def test_kept_traces_are_not_updated_unless_every_verdict_holds(self):
        with tempfile.TemporaryDirectory() as work:
            fresh, kept = Path(work) / "fresh", Path(work) / "kept"
            fresh.mkdir()
            kept.mkdir()
            (fresh / "r1.ndjson").write_text(R1, encoding="utf-8")
            (fresh / "r1-control.ndjson").write_text(R1_CONTROL, encoding="utf-8")
            # The planted run named as accepted: its verdict does not hold.
            (fresh / "r1-undecided-as-refused.ndjson").write_text(R1, encoding="utf-8")
            for name in check_trace.SOB_RECORDED:
                (kept / name).write_text("kept\n", encoding="utf-8")
            quiet = io.StringIO()
            with contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
                code = check_trace.judge_all_recorded(
                    fresh, ((kept, check_trace.SOB_RECORDED),), update=True
                )
            self.assertEqual(code, 1)
            for name in check_trace.SOB_RECORDED:
                self.assertEqual((kept / name).read_text(encoding="utf-8"), "kept\n")


class ThirdAudit(unittest.TestCase):
    """The traces the audit of 27a29023 found accepted, each refused now."""

    def verdict(self, text: str) -> str:
        return check_trace.judge(text).kind

    def test_s5c_1_the_lost_answer_moved_to_b_is_refused(self):
        # Submissions and the group commit untouched; A and B exchanged in
        # every record after the commit: B's answer lost, not A's.
        def moved(_, records):
            a_op, b_op = records[0]["obs"]["op"], records[1]["obs"]["op"]
            group = next(r for r in records if r["action"] == "GroupCommit")
            for row in records:
                if row["ord"] > group["ord"] and row["obs"].get("op") in (a_op, b_op):
                    row["obs"]["op"] = b_op if row["obs"]["op"] == a_op else a_op

        self.assertEqual(self.verdict(edited(R1, moved)), "model-refused")

    def second_answer(self, with_answer: bool) -> str:
        # Right after A's first unknown OwnerResult, A withheld again and
        # answered again.
        def again(_, records):
            first = next(r for r in records if r["obs"].get("reply") == "unknown")
            withheld = next(r for r in records if r["action"] == "Withheld")
            inserted = [json.loads(json.dumps(withheld))]
            if with_answer:
                answer = next(
                    r
                    for r in records
                    if r["action"] == "Answer" and r["obs"]["op"] == first["obs"]["op"]
                )
                inserted.append(json.loads(json.dumps(answer)))
            inserted.append(json.loads(json.dumps(first)))
            at = records.index(first) + 1
            records[at:at] = inserted
            renumbered(records)

        return edited(R1_CONTROL, again)

    def test_s5c_2_a_withheld_open_answered_twice_is_refused(self):
        self.assertEqual(self.verdict(self.second_answer(False)), "model-refused")

    def test_s5c_2_a_withheld_open_answered_twice_by_the_writer_is_refused(self):
        self.assertEqual(self.verdict(self.second_answer(True)), "model-refused")

    def install(self, sets, files: dict[str, str]) -> tuple[int, dict[str, str]]:
        with tempfile.TemporaryDirectory() as work:
            fresh, kept = Path(work) / "fresh", Path(work) / "kept"
            fresh.mkdir()
            kept.mkdir()
            for name, text in files.items():
                (fresh / name).write_text(text, encoding="utf-8")
                (kept / name).write_text("kept\n", encoding="utf-8")
            quiet = io.StringIO()
            with contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
                code = check_trace.judge_all_recorded(
                    fresh, tuple((kept, recorded) for recorded in sets), update=True
                )
            return code, {name: (kept / name).read_text(encoding="utf-8") for name in files}

    def test_s5c_3_a_copy_of_r1_is_not_installed_as_the_control(self):
        code, kept = self.install(
            (check_trace.SOB_RECORDED,),
            {"r1.ndjson": R1, "r1-control.ndjson": R1, "r1-undecided-as-refused.ndjson": R1_PLANTED},
        )
        self.assertEqual(code, 1)
        self.assertEqual(set(kept.values()), {"kept\n"})

    def test_s5c_3_the_control_is_not_installed_as_r2(self):
        # The first family: a trace of another family under R2's name.
        shard = {
            name: (TRACE_DIR / name).read_text(encoding="utf-8") for name in check_trace.RECORDED
        }
        shard["r2.ndjson"] = R1_CONTROL
        code, kept = self.install((check_trace.RECORDED,), shard)
        self.assertEqual(code, 1)
        self.assertEqual(set(kept.values()), {"kept\n"})

    def test_s5c_4_crossed_session_bindings_are_refused(self):
        # The owner's cache maps A's client to B's session and B's to A's.
        def crossed(_, records):
            owner = records[-1]["obs"]["owner"]
            self.assertIsInstance(owner[0], list, "no session of a client is recorded")
            owner[0][1], owner[1][1] = owner[1][1], owner[0][1]

        self.assertEqual(self.verdict(edited(R1, crossed)), "model-refused")

    def test_s5c_4_crossed_durable_bindings_are_refused(self):
        def crossed(_, records):
            store = records[-1]["obs"]["store"]
            self.assertIsInstance(store[0], list, "no session of a client is recorded")
            store[0][2], store[1][2] = store[1][2], store[0][2]

        self.assertEqual(self.verdict(edited(R1, crossed)), "model-refused")

    def test_s5c_5_an_operation_of_a_foreign_incarnation_is_refused(self):
        # B's operation of another store incarnation, everywhere.
        text = R1.replace('"1:0:1:2"', '"2:0:1:2"')
        self.assertNotEqual(text, R1)
        self.assertEqual(self.verdict(text), "malformed")

    def test_s5c_6_a_second_settled_record_is_refused(self):
        def twice(_, records):
            records.append(json.loads(json.dumps(records[-1])))
            renumbered(records)

        self.assertEqual(self.verdict(edited(R1, twice)), "malformed")

    def test_s5c_6_a_second_outcome_of_r2_is_refused(self):
        def twice(_, records):
            records.append(json.loads(json.dumps(records[-1])))
            renumbered(records)

        self.assertEqual(self.verdict(changed(twice)), "malformed")


class FourthAudit(unittest.TestCase):
    """The traces the audit of dc51fc9c found wrongly judged, each refused
    now."""

    def verdict(self, text: str) -> str:
        return check_trace.judge(text).kind

    def test_s5d_1_a_withheld_before_the_other_was_submitted_is_refused(self):
        # The control, A withheld, answered and sent for resolution before
        # B was submitted (the original ordinals 1,4,5,7,8,2,3,6,9,10,11,12).
        def early(_, records):
            a_op, b_op = records[0]["obs"]["op"], records[1]["obs"]["op"]

            def first(action, op=None, reply=None):
                return next(
                    r
                    for r in records
                    if r["action"] == action
                    and (op is None or r["obs"].get("op") == op)
                    and (reply is None or r["obs"].get("reply") == reply)
                )

            order = [records[0]]
            order += [r for r in records if r["action"] == "GroupTaken"]
            order += [
                first("Withheld"),
                first("Answer", a_op),
                first("OwnerResult", a_op, "unknown"),
                first("ResolveAsk"),
                records[1],
                first("GroupCommit"),
                first("Answer", b_op),
            ]
            rest = [r for r in records if all(r is not o for o in order)]
            records[:] = order + rest
            renumbered(records)

        self.assertEqual(self.verdict(edited(R1_CONTROL, early)), "model-refused")

    def test_s5d_2_the_writer_answers_out_of_the_group_order_are_refused(self):
        # R1, the two writer Answer records exchanged, the owner's untouched.
        def exchanged(_, records):
            answers = [i for i, r in enumerate(records) if r["action"] == "Answer"][:2]
            first, second = answers
            records[first], records[second] = records[second], records[first]
            renumbered(records)

        self.assertEqual(self.verdict(edited(R1, exchanged)), "model-refused")

    def test_s5d_3_an_operation_of_another_owner_is_refused(self):
        text = R1.replace('"1:0:1:2"', '"1:1:1:2"')
        self.assertNotEqual(text, R1)
        self.assertEqual(self.verdict(text), "malformed")

    def test_s5d_3_a_non_canonical_operation_is_refused(self):
        text = R1.replace('"1:0:1:2"', '"1:0:1:02"')
        self.assertNotEqual(text, R1)
        self.assertEqual(self.verdict(text), "malformed")

    def test_s5d_3_a_non_canonical_session_is_refused(self):
        def aliased(_, records):
            for row in records:
                for key in ("store", "owner"):
                    for binding in row["obs"].get(key, []):
                        if binding[1] == "2":
                            binding[1] = "01"

        text = edited(R1, aliased)
        self.assertNotEqual(text, R1)
        self.assertEqual(self.verdict(text), "malformed")

    def test_s5d_4_another_second_client_is_refused(self):
        text = R1.replace('"r1-b"', '"r1-c"')
        self.assertNotEqual(text, R1)
        self.assertEqual(self.verdict(text), "malformed")

    def test_s5d_5_a_shard_named_by_a_boolean_is_refused(self):
        def boolean(_, records):
            row = find(records, "shard1", "StopLoad")
            row["shard"] = True

        self.assertEqual(self.verdict(changed(boolean)), "malformed")

    def test_s5d_5_a_joined_shard_named_by_a_boolean_is_refused(self):
        def boolean(_, records):
            find(records, "coord", "CoordJoinsDone")["obs"]["joined"][0] = True

        self.assertEqual(self.verdict(changed(boolean)), "malformed")


def verdict_of(text: str) -> str:
    """The checker's verdict on a trace."""
    if hasattr(check_trace, "judge"):
        return check_trace.judge(text).kind
    try:
        check_trace.check_text(text)
    except check_trace.Refused as refusal:
        return f"refused: {refusal}"
    return "accepted"


def by_emission(records: list[dict]) -> None:
    """Give the records the emission order of their place in the file."""
    for ordinal, row in enumerate(records, 1):
        if "ord" in row:
            row["ord"] = ordinal


class Audit(unittest.TestCase):
    """The traces the audit of 410ddc96 found accepted, each refused now."""

    def test_audit1_shard1_stopping_without_a_final_empty_is_refused(self):
        def drop(_, records):
            records.remove(find(records, "shard1", "LaneEmpty", 1))
            renumber(records, "shard1")
            by_emission(records)

        self.assertEqual(verdict_of(changed(drop)), "model-refused")

    def test_audit1_shard2_stopping_without_a_final_empty_is_refused(self):
        def drop(_, records):
            records.remove(find(records, "shard2", "LaneEmpty"))
            renumber(records, "shard2")
            by_emission(records)

        self.assertEqual(verdict_of(changed(drop)), "model-refused")

    def test_audit2_a_clean_report_without_the_stopped_read_is_refused(self):
        def drop(_, records):
            records.remove(find(records, "coord", "StoppedRead"))
            renumber(records, "coord")
            by_emission(records)

        self.assertEqual(verdict_of(changed(drop)), "model-refused")

    def test_audit3_the_planted_run_has_no_legal_full_execution(self):
        text = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
        self.assertEqual(verdict_of(text), "model-refused")

    def test_audit3_a_run_without_a_message_is_legal_and_only_lacks_coverage(self):
        def no_message(_, records):
            records.remove(find(records, "coord", "CoordSend"))
            records.remove(find(records, "shard1", "LaneRecv"))
            # The Empty that followed the receive is the shard's final one.
            renumber(records, "coord")
            renumber(records, "shard1")
            by_emission(records)

        self.assertEqual(verdict_of(changed(no_message)), "coverage-refused")

    def test_audit5_consumption_moved_after_the_join_is_refused(self):
        def move(_, records):
            consume = find(records, "writer", "WriterConsumeStop")
            records.remove(consume)
            join = records.index(find(records, "coord", "WriterJoin"))
            records.insert(join + 1, consume)
            by_emission(records)

        self.assertEqual(verdict_of(changed(move)), "model-refused")

    def test_audit6_swapped_lane_kinds_are_refused(self):
        def swap(_, records):
            first = find(records, "coord", "CloseLane", 0)
            second = find(records, "coord", "CloseLane", 1)
            first["kind"], second["kind"] = second["kind"], first["kind"]

        self.assertEqual(verdict_of(changed(swap)), "model-refused")

    def test_audit7_another_replay_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(replay="r1"))
        self.assertEqual(verdict_of(text), "malformed")

    def test_audit7_another_start_is_refused(self):
        text = changed(lambda header, _: header["scope"].update({"from": "the start"}))
        self.assertEqual(verdict_of(text), "malformed")

    def test_audit7_another_end_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(to="the end"))
        self.assertEqual(verdict_of(text), "malformed")

    def test_audit7_an_unknown_planted_defect_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(planted="stop-before-commit"))
        self.assertEqual(verdict_of(text), "malformed")

    def test_audit7_an_incomplete_writer_record_is_refused_as_unsupported(self):
        def incomplete(_, records):
            report = find(records, "coord", "CoordReport")
            report["action"] = "CoordWriterIncomplete"
            report["obs"] = {"code": "writer_deadline"}

        self.assertEqual(verdict_of(changed(incomplete)), "malformed")

    def test_audit8_the_exit_records_the_cancel_flag_and_the_exit_path(self):
        _, records = rows()
        exit_ = find(records, "shard2", "ShardExitOk")["obs"]
        # R2 sets the cancel flag before shard 2 exits by its drained branch.
        self.assertIs(exit_.get("cancel_flag"), True)
        self.assertEqual(exit_.get("exit_path"), "drained")


class SecondAudit(unittest.TestCase):
    """The traces the audit of d1c6b3ed found accepted, each refused now."""

    def test_stopped_journalled_after_a_missed_join_is_refused(self):
        def missed(_, records):
            records.remove(find(records, "coord", "CoordJoin", 1))
            done = find(records, "coord", "CoordJoinsDone")["obs"]
            done["joined"], done["left_running"] = [1], True
            report = find(records, "coord", "CoordReport")["obs"]
            report.update(outcome="incomplete", result="err", stopped_journalled=True)
            renumber(records, "coord")

        self.assertEqual(verdict_of(changed(missed)), "model-refused")

    def test_a_first_drain_in_a_new_pass_is_no_redrain(self):
        # Shard 1 reads Empty, loads stop false and ends its pass; the marker
        # and the stop arrive; a new pass loads stop true on entry and
        # receives the marker. Legal, but the race of the re-drain is not
        # exercised.
        def first_drain(_, records):
            load = find(records, "shard1", "StopLoad")
            load["obs"]["stop"] = False
            records.remove(load)
            records.insert(records.index(find(records, "coord", "CoordSend")), load)
            entry = dict(find(records, "shard1", "StopLoadEntry"))
            entry["obs"] = {"inflight": 0, "stop": True, "stopping": False}
            records.insert(records.index(find(records, "shard1", "LaneRecv")), entry)
            renumber(records, "shard1")

        self.assertEqual(verdict_of(changed(first_drain)), "coverage-refused")

    def test_the_cancel_flag_is_named_diagnostic(self):
        self.assertEqual(getattr(check_trace.SHARD_STOP, "diagnostic", None), {"cancel_flag"})

    def test_a_scope_bound_of_another_json_type_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(shards=[True, 2]))
        self.assertEqual(verdict_of(text), "malformed")

    def test_a_bound_given_as_a_float_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(max_sent=2.0))
        self.assertEqual(verdict_of(text), "malformed")


class Inconclusive(unittest.TestCase):
    """A check that did not run to its end proves nothing either way."""

    def run_with(self, returncode, output: str, timed_out: bool = False) -> None:
        original = check_trace.run_tlc_process

        def fake(*_args, **_kwargs):
            return check_trace.TlcRun(returncode, output, timed_out)

        check_trace.run_tlc_process = fake
        self.addCleanup(setattr, check_trace, "run_tlc_process", original)

    VIOLATED = (
        "Error: Invariant TraceNotAccepted is violated.\n"
        "79 states generated, 79 distinct states found, 0 states left on queue.\n"
    )
    PASSED = (
        "Model checking completed. No error has been found.\n"
        "34 states generated, 34 distinct states found, 0 states left on queue.\n"
    )

    def test_audit4_a_time_out_is_not_an_acceptance(self):
        self.run_with(None, self.VIOLATED, timed_out=True)
        self.assertEqual(verdict_of(RECORDED), "inconclusive")

    def test_audit4_a_killed_tlc_that_printed_a_violation_is_not_an_acceptance(self):
        self.run_with(-9, self.VIOLATED)
        self.assertEqual(verdict_of(RECORDED), "inconclusive")

    def test_audit4_interrupted_output_is_not_an_acceptance(self):
        self.run_with(12, "Error: Invariant TraceNotAccepted is violated.\n")
        self.assertEqual(verdict_of(RECORDED), "inconclusive")

    def test_audit4_a_time_out_is_not_a_refusal(self):
        self.run_with(None, self.PASSED, timed_out=True)
        planted = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
        self.assertEqual(verdict_of(planted), "inconclusive")

    def test_audit4_a_killed_tlc_that_printed_no_error_is_not_a_refusal(self):
        self.run_with(-9, self.PASSED)
        planted = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
        self.assertEqual(verdict_of(planted), "inconclusive")

    def test_audit4_interrupted_output_is_not_a_refusal(self):
        self.run_with(0, "Model checking completed. No error has been found.\n")
        planted = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
        self.assertEqual(verdict_of(planted), "inconclusive")

    def test_audit4_without_java_nothing_is_concluded(self):
        original = check_trace.shutil.which
        check_trace.shutil.which = lambda _name: None
        self.addCleanup(setattr, check_trace.shutil, "which", original)
        self.assertEqual(verdict_of(RECORDED), "inconclusive")

    def test_audit4_an_expected_refusal_is_not_met_by_an_inconclusive_check(self):
        self.run_with(None, self.PASSED, timed_out=True)
        path = TRACE_DIR / "r2-skip-redrain.ndjson"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(check_trace.main(["--expect", "model-refused", str(path)]), 1)

    def test_audit4_a_malformed_trace_is_not_an_expected_refusal(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "cut.ndjson"
            path.write_text(RECORDED[:-20], encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()):
                code = check_trace.main(["--expect", "model-refused", str(path)])
        self.assertEqual(code, 1)

    def test_audit4_kept_traces_are_not_updated_unless_both_verdicts_hold(self):
        with tempfile.TemporaryDirectory() as work:
            fresh, kept = Path(work) / "fresh", Path(work) / "kept"
            fresh.mkdir()
            kept.mkdir()
            planted = (TRACE_DIR / "r2-skip-redrain.ndjson").read_text(encoding="utf-8")
            (fresh / "r2.ndjson").write_text(RECORDED[:-20], encoding="utf-8")
            (fresh / "r2-skip-redrain.ndjson").write_text(planted, encoding="utf-8")
            (kept / "r2.ndjson").write_text("kept\n", encoding="utf-8")
            (kept / "r2-skip-redrain.ndjson").write_text("kept\n", encoding="utf-8")
            quiet = io.StringIO()
            with contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
                code = check_trace.judge_recorded(fresh, kept, update=True)
            self.assertEqual(code, 1)
            for name in ("r2.ndjson", "r2-skip-redrain.ndjson"):
                self.assertEqual((kept / name).read_text(encoding="utf-8"), "kept\n")


# The families kept in their own modules.
from test_trace_reactor_wake import ReactorWake  # noqa: E402, F401
from test_trace_group_commit import GroupCommit  # noqa: E402, F401
from test_trace_disconnect_queue import DisconnectQueue  # noqa: E402, F401
from test_trace_transport_credit import TransportCredit  # noqa: E402, F401
from test_trace_inline_lease import InlineLease  # noqa: E402, F401
from test_trace_shard_detach import ShardDetach  # noqa: E402, F401
from test_trace_takeover import Takeover  # noqa: E402, F401
from test_trace_policy_reload import PolicyReload  # noqa: E402, F401


class Kept(unittest.TestCase):
    """``--kept``: the one list of kept traces, judged without TLC here."""

    def judged(self, files: dict[str, str], verdicts: dict[str, str]) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            trace = root / "family" / "trace"
            trace.mkdir(parents=True)
            for name, family in files.items():
                header = {"family": family, "scope": {"replay": "r", "planted": name}}
                (trace / name).write_text(json.dumps(header) + "\n", encoding="utf-8")
            recorded = {
                name: check_trace.Fixture("fam", {"replay": "r", "planted": name}, verdict)
                for name, verdict in (("a.ndjson", "accepted"), ("b.ndjson", "model-refused"))
            }

            def judge(text: str) -> check_trace.Verdict:
                planted = json.loads(text.split("\n", 1)[0])["scope"]["planted"]
                return check_trace.Verdict(verdicts.get(planted, "accepted"), "judged")

            out = io.StringIO()
            with (
                unittest.mock.patch.object(check_trace, "ALL_RECORDED", ((trace, recorded),)),
                unittest.mock.patch.object(check_trace, "judge", judge),
                contextlib.redirect_stdout(out),
                contextlib.redirect_stderr(out),
            ):
                code = check_trace.judge_kept(root)
            return code, out.getvalue()

    def test_every_kept_trace_gets_its_verdict(self) -> None:
        files = {"a.ndjson": "fam", "b.ndjson": "fam"}
        code, out = self.judged(files, {"b.ndjson": "model-refused"})
        self.assertEqual(code, 0, out)
        self.assertIn("ok   family/trace/b.ndjson", out)

    def test_a_kept_trace_with_another_verdict_fails(self) -> None:
        code, out = self.judged({"a.ndjson": "fam", "b.ndjson": "fam"}, {})
        self.assertEqual(code, 1)
        self.assertIn("FAIL family/trace/b.ndjson", out)

    def test_a_trace_of_another_family_fails(self) -> None:
        files = {"a.ndjson": "other", "b.ndjson": "fam"}
        code, out = self.judged(files, {"b.ndjson": "model-refused"})
        self.assertEqual(code, 1)
        self.assertIn("FAIL family/trace/a.ndjson", out)

    def test_a_missing_or_unkept_trace_fails(self) -> None:
        code, out = self.judged({"a.ndjson": "fam"}, {})
        self.assertIn("family/trace/b.ndjson: kept by fam, does not exist", out)
        self.assertEqual(code, 1)
        files = {"a.ndjson": "fam", "b.ndjson": "fam", "stray.ndjson": "fam"}
        code, out = self.judged(files, {"b.ndjson": "model-refused"})
        self.assertEqual(code, 1)
        self.assertIn("family/trace/stray.ndjson: kept by no trace family", out)

    def test_the_list_names_every_kept_trace_once(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(check_trace.main(["--kept", "--list"]), 0)
        lines = out.getvalue().splitlines()
        kept = sorted(path.relative_to(HERE) for path in HERE.glob("*/trace/*.ndjson"))
        self.assertEqual(sorted(Path(line.split()[1]) for line in lines), kept)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            check_trace.main(["--kept", "shard-stop/trace/r2.ndjson"])


if __name__ == "__main__":
    unittest.main()
