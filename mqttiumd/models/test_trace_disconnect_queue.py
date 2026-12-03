"""Selftests of the trace family ``disconnect-queue`` (``trace_disconnect_queue.py``).

Run from ``mqttiumd/`` (TLC needs Java)::

    python -B models/test_trace_disconnect_queue.py

``test_check_trace.py`` runs them too. Each test starts from the kept
trace of fixture Q1 (``models/takeover/trace/q1.ndjson``), which must be
accepted, changes one thing and expects a refusal by the stage that should
give it.
"""

from __future__ import annotations

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_trace  # noqa: E402
from test_trace_group_commit import edited, find, renumbered, rows  # noqa: E402

Q_DIR = HERE / "takeover" / "trace"
Q1 = (Q_DIR / "q1.ndjson").read_text(encoding="utf-8")
Q1_PLANTED = (Q_DIR / "q1-no-seal.ndjson").read_text(encoding="utf-8")


def corrupted(key: str, value):
    if key == "frame":
        return next(f for f in ("DISCONNECT", "PUBLISH:1", "PUBLISH:2") if f != value)
    if isinstance(value, bool):
        return not value
    if key == "report":
        return "failed"
    if key == "queued":
        return value + 1
    raise AssertionError(f"no corruption of {key}")


class DisconnectQueue(unittest.TestCase):
    """The family disconnect-queue: Q1, and Q1 under the mutant that does
    not seal admission on a DISCONNECT."""

    def verdict(self, text: str) -> check_trace.Verdict:
        return check_trace.judge(text)

    def refused_by_model(self, text: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def malformed(self, text: str, why: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "malformed", verdict.account)
        self.assertIn(why, verdict.account)

    def test_q1_is_accepted(self):
        verdict = self.verdict(Q1)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        header, records = rows(Q1)
        self.assertEqual(header["family"], "disconnect-queue")
        self.assertEqual(
            [r["obs"]["frame"] for r in records if r["action"] == "ClientRead"],
            ["PUBLISH:1", "DISCONNECT"],
        )
        self.assertEqual(rows(Q1_PLANTED)[0]["scope"]["planted"], "no-seal")

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(Q1_PLANTED)

    def test_the_planted_refusal_is_the_late_admission(self):
        # Map refusal: a PUBLISH admitted after a queued DISCONNECT is refused
        # even if it never reaches the wire.
        def hidden(_, records):
            records.remove(find(records, "ClientRead", 2))
            renumbered(records)

        self.refused_by_model(edited(Q1_PLANTED, hidden))

        # The planted run with that admission refused instead is Q1.
        def refused(_, records):
            late = find(records, "ShardAdmit", 1)
            late["action"] = "ShardRefused"
            late["obs"]["queued"] = 2
            records.remove(find(records, "ClientRead", 2))
            records.remove(find(records, "WriteReported", 2))
            renumbered(records)

        self.assertEqual(rows(edited(Q1_PLANTED, refused))[1], rows(Q1)[1])

    # Each report its frame; the task's end read from the reactor.

    def test_one_frame_reported_twice_and_another_not_is_refused(self):
        # PUBLISH 1 reported complete twice, DISCONNECT's report missing:
        # without the frame a report names, the same trace as Q1's.
        def twice(_, records):
            first, second = (find(records, "WriteReported", n) for n in (0, 1))
            if "frame" in first["obs"]:
                second["obs"]["frame"] = first["obs"]["frame"]

        self.refused_by_model(edited(Q1, twice))

    def test_a_surplus_report_before_the_end_is_refused(self):
        def surplus(_, records):
            last = find(records, "WriteReported", 1)
            extra = dict(last, obs=dict(last["obs"]))
            records.insert(records.index(find(records, "TaskEnded")), extra)
            renumbered(records)

        self.refused_by_model(edited(Q1, surplus))

    def test_a_task_end_not_read_from_the_reactor_is_refused(self):
        def unread(_, records):
            find(records, "TaskEnded")["obs"].pop("finished", None)

        self.malformed(edited(Q1, unread), "observes")

    def test_a_legal_run_without_the_drained_prefix_lacks_coverage(self):
        # DISCONNECT first: both PUBLISH refused, the wire holds DISCONNECT.
        def first(_, records):
            p1, d = find(records, "ShardAdmit"), find(records, "Admit")
            records.remove(d)
            records.insert(0, d)
            d["obs"]["queued"] = 1
            p1["action"] = "ShardRefused"
            p1["obs"]["queued"] = 1
            find(records, "ShardRefused", 1)["obs"]["queued"] = 1
            records.remove(find(records, "ClientRead"))
            records.remove(find(records, "WriteReported"))
            renumbered(records)

        self.assertEqual(self.verdict(edited(Q1, first)).kind, "coverage-refused")

    def test_every_observation_deleted_is_refused(self):
        _, records = rows(Q1)
        for index, record in enumerate(records):
            for key in record["obs"]:
                with self.subTest(record=index, action=record["action"], key=key):

                    def drop(_, records, index=index, key=key):
                        records[index]["obs"].pop(key)

                    self.malformed(edited(Q1, drop), "observes")

    def test_every_observation_corrupted_is_refused_by_the_model(self):
        _, records = rows(Q1)
        for index, record in enumerate(records):
            for key, value in record["obs"].items():
                with self.subTest(record=index, action=record["action"], key=key):

                    def corrupt(_, records, index=index, key=key, value=value):
                        records[index]["obs"][key] = corrupted(key, value)

                    if key == "report":
                        # A report is a completed write or not recorded.
                        self.malformed(edited(Q1, corrupt), "WriteReported.report")
                    else:
                        self.refused_by_model(edited(Q1, corrupt))

    def test_every_record_dropped_is_refused(self):
        _, records = rows(Q1)
        for index, record in enumerate(records):
            with self.subTest(record=index, action=record["action"]):

                def drop(_, records, index=index):
                    del records[index]
                    renumbered(records)

                text = edited(Q1, drop)
                if record["action"] == "TaskEnded":
                    self.malformed(text, "truncated")
                elif record["action"] in ("TaskRuns", "Close"):
                    self.malformed(text, "one run of the task")
                else:
                    self.refused_by_model(text)

    def test_a_record_dropped_with_its_number_is_refused(self):
        self.malformed(edited(Q1, lambda _, records: records.pop(1)), "is not 0, 1, 2")

    def test_a_refusal_before_the_disconnect_was_admitted_is_refused(self):
        # The emission order of the DISCONNECT's admission and the shard's
        # refusal exchanged, each actor's sequence kept.
        def exchanged(_, records):
            admit, refused = find(records, "Admit"), find(records, "ShardRefused")
            admit["ord"], refused["ord"] = refused["ord"], admit["ord"]

        self.refused_by_model(edited(Q1, exchanged))

    def test_a_read_before_the_task_runs_is_refused(self):
        def early(_, records):
            read = find(records, "ClientRead")
            records.remove(read)
            records.insert(records.index(find(records, "TaskRuns")), read)
            renumbered(records)

        self.refused_by_model(edited(Q1, early))

    def test_the_wire_read_out_of_order_is_refused(self):
        def swapped(_, records):
            first, second = find(records, "ClientRead"), find(records, "ClientRead", 1)
            first["obs"], second["obs"] = second["obs"], first["obs"]

        self.refused_by_model(edited(Q1, swapped))

    def test_a_packet_never_read_is_refused(self):
        def unread(_, records):
            records.remove(find(records, "ClientRead", 1))
            renumbered(records)

        self.refused_by_model(edited(Q1, unread))

    def test_a_trace_cut_before_the_task_ended_is_refused(self):
        self.malformed("\n".join(Q1.splitlines()[:-1]) + "\n", "truncated")

    def test_a_trace_cut_inside_a_record_is_refused(self):
        self.malformed(Q1[:-20], "not JSON")

    def test_a_trace_with_only_its_header_is_refused(self):
        self.malformed(Q1.splitlines()[0] + "\n", "projection onto the model is empty")

    def test_a_frame_beyond_the_scope_is_refused(self):
        def other(_, records):
            records[0]["obs"]["frame"] = "PUBLISH:3"

        self.malformed(edited(Q1, other), "beyond the scope")

    def test_every_scope_value_changed_is_refused(self):
        header, _ = rows(Q1)
        for key, value in header["scope"].items():
            with self.subTest(key=key):
                if isinstance(value, list):
                    changed = [*value, 2]
                elif isinstance(value, dict):
                    changed = {**value, "shard": ["PUBLISH:2", "PUBLISH:1"]}
                else:
                    changed = value + "-other"

                def change(header, _, key=key, changed=changed):
                    header["scope"][key] = changed

                self.malformed(edited(Q1, change), "header")

    def test_a_scope_value_of_another_json_type_is_refused(self):
        for key, value in (("shards", [True]), ("frames", "DISCONNECT")):
            with self.subTest(key=key):

                def change(header, _, key=key, value=value):
                    header["scope"][key] = value

                self.malformed(edited(Q1, change), "header")

    def test_unsupported_refusals_are_refused(self):
        for label in ("ShardRefusedClosing", "ShardRefusedFull"):
            with self.subTest(label=label):

                def other(_, records, label=label):
                    find(records, "ShardRefused")["action"] = label

                self.malformed(edited(Q1, other), "unsupported")

    def test_a_record_of_another_actor_is_refused(self):
        def moved(_, records):
            find(records, "ClientRead")["actor"] = "task"

        self.malformed(edited(Q1, moved), "is a record of client")

    def test_a_fixture_is_not_replaced_by_another_run(self):
        with tempfile.TemporaryDirectory() as work:
            fresh, kept = Path(work) / "fresh", Path(work) / "kept"
            fresh.mkdir()
            kept.mkdir()
            recorded = next(f for kept, f in check_trace.ALL_RECORDED if kept == Q_DIR)
            (fresh / "q1.ndjson").write_text(Q1, encoding="utf-8")
            (fresh / "q1-no-seal.ndjson").write_text(Q1, encoding="utf-8")
            for name in recorded:
                (kept / name).write_text("kept\n", encoding="utf-8")
            quiet = io.StringIO()
            with contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
                code = check_trace.judge_all_recorded(fresh, ((kept, recorded),), update=True)
            self.assertEqual(code, 1)
            for name in recorded:
                self.assertEqual((kept / name).read_text(encoding="utf-8"), "kept\n")

    def test_a_timed_out_check_is_inconclusive(self):
        original = check_trace.run_tlc_process

        def fake(*_args, **_kwargs):
            return check_trace.TlcRun(None, "Error: Invariant TraceNotAccepted is violated.\n", True)

        check_trace.run_tlc_process = fake
        self.addCleanup(setattr, check_trace, "run_tlc_process", original)
        self.assertEqual(self.verdict(Q1).kind, "inconclusive")


if __name__ == "__main__":
    unittest.main()
