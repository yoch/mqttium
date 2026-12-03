"""Tests of ``check_trace.py``: the checker refuses what it claims to check.

Run from ``mqttiumd/`` (TLC needs Java)::

    python -B models/test_check_trace.py

Each test starts from the trace recorded from replay R2
(``models/shard-stop/trace/r2.ndjson``), which must be accepted, changes
one thing and expects a refusal by the stage that should give it: the
script's own checks, or TLC on the trace specification. A trace whose
records are left consistent with each other (sequence numbers renumbered,
causes kept) is refused only if the model refuses it.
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

TRACE_DIR = HERE / "shard-stop" / "trace"
RECORDED = (TRACE_DIR / "r2.ndjson").read_text(encoding="utf-8")

# The refusal that says the model, run by TLC, refused the trace.
BY_MODEL = "the model refused it"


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
    """Make an actor's sequence 0, 1, 2, ... again in the file's order."""
    for seq, row in enumerate(row for row in records if row["actor"] == actor):
        row["seq"] = seq


class Checker(unittest.TestCase):
    def refused(self, text: str, why: str) -> str:
        with self.assertRaises(check_trace.Refused) as refusal:
            check_trace.check_text(text)
        self.assertIn(why, str(refusal.exception))
        return str(refusal.exception)

    def test_the_recorded_trace_is_accepted(self):
        self.assertIn("accepted by TLC", check_trace.check_text(RECORDED))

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
        text = changed(lambda header, _: header.update(family="session-open-batch"))
        self.refused(text, "unknown family")

    def test_another_scope_is_refused(self):
        text = changed(lambda header, _: header["scope"].update(shards=[1]))
        self.refused(text, "is not the family's")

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
            load = find(records, "shard1", "StopLoad")
            recv = find(records, "shard1", "LaneRecv")
            load["seq"], recv["seq"] = recv["seq"], load["seq"]

        self.refused(changed(swap), BY_MODEL)

    def test_lanes_closed_after_stop_was_accepted_are_refused_by_the_model(self):
        def swap(_, records):
            close = find(records, "coord", "CloseLane", 3)
            accept = find(records, "coord", "WriterAcceptStop")
            close["seq"], accept["seq"] = accept["seq"], close["seq"]
            close["obs"]["closed"], accept["obs"]["closed"] = 4, 3

        self.refused(changed(swap), BY_MODEL)

    def test_the_writer_asked_to_stop_before_the_joins_is_refused_by_the_model(self):
        def swap(_, records):
            done = find(records, "coord", "CoordJoinsDone")
            request = find(records, "coord", "WriterRequestStop")
            done["seq"], request["seq"] = request["seq"], done["seq"]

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
        text = changed(lambda _, r: find(r, "coord", "CloseLane", 1)["obs"].update(closed=1))
        self.refused(text, BY_MODEL)

    def test_a_corrupted_outcome_is_refused_by_the_model(self):
        def report(_, records):
            find(records, "coord", "CoordReport")["obs"]["outcome"] = "incomplete"

        self.refused(changed(report), BY_MODEL)

    def test_a_join_of_a_shard_left_running_is_refused_by_the_model(self):
        def left(_, records):
            find(records, "coord", "CoordJoinsDone")["obs"]["left_running"] = True

        self.refused(changed(left), BY_MODEL)

    def test_an_unknown_label_is_refused(self):
        def label(_, records):
            find(records, "shard2", "LaneEmpty")["action"] = "LaneDisconnected"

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

        self.refused(changed(no_message), BY_MODEL)


if __name__ == "__main__":
    unittest.main()
