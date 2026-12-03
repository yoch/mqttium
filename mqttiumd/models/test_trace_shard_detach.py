"""Selftests of the trace family ``shard-detach`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/shard-detach/trace/`` and changes one thing.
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
from test_trace_transport_credit import _retrying  # noqa: E402

check_trace.model_check = _retrying(check_trace.model_check)

DETACH_DIR = HERE / "shard-detach" / "trace"
DETACH = (DETACH_DIR / "detach.ndjson").read_text(encoding="utf-8")
DETACH_PLANTED = (DETACH_DIR / "detach-ignore-finish-inflight.ndjson").read_text(encoding="utf-8")
# Each planted run: its fixture, by its planted defect.
PLANTED = {
    planted: (DETACH_DIR / name).read_text(encoding="utf-8")
    for planted, name in (
        ("ignore-finish-inflight", "detach-ignore-finish-inflight.ndjson"),
        ("detach-before-finished", "detach-before-finished.ndjson"),
        ("removed-before-detached", "detach-removed-before-detached.ndjson"),
    )
}
# A record dropped may leave a legal run that lacks an action.
REFUSED = ("malformed", "model-refused", "coverage-refused")
COORD, IO, SHARD = "coord", "io", "shard1"


def rows(text: str = DETACH) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(change: Callable[[dict, list[dict]], None], text: str = DETACH) -> str:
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


def find(records: list[dict], action: str) -> dict:
    return next(row for row in records if row["action"] == action)


def moved(records: list[dict], action: str, after: str) -> None:
    """The record `action` moved right after the record `after`."""
    row = find(records, action)
    records.remove(row)
    records.insert(records.index(find(records, after)) + 1, row)
    renumbered(records)


def corrupted(key: str, value):
    """A value of the observation's type, different."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    if key == "conn":
        session, generation = value.split(":")
        return f"{session}:{int(generation) + 1}"
    if key == "frame":
        epoch, owner, sequence = value.split(":")
        return f"{epoch}:{owner}:{int(sequence) + 1}"
    raise AssertionError(f"no corruption of {key}")


# Identities: a corruption the script refuses before TLC.
IDENTITIES = ("conn", "frame", "packet_id")
# A flag whose load names its cause exactly when it read it set: a
# corruption is refused by the script, or by the model where the cause
# stays consistent.
BOUND = {("SendDetach", "finished"), ("PeerRemoved", "detached"), ("IoFinish", "closing")}


class ShardDetach(unittest.TestCase):
    """MShardDetach against a run of `runtime::tests::sharded_detach`: the
    coordinator on the test thread, the first connection's task on its
    reactor thread, the delivery shard on its own."""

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
        verdict = self.verdict(DETACH)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        for planted, text in PLANTED.items():
            with self.subTest(planted=planted):
                self.refused_by_model(text)

    def test_the_planted_early_transitions_are_their_records(self):
        # The detach enqueued before the task finished: the coordinator's
        # load before the enqueue read it false.
        _, records = rows(PLANTED["detach-before-finished"])
        send = find(records, "SendDetach")
        self.assertFalse(send["obs"]["finished"])
        self.assertNotIn("recv", send)
        # The peer removed before the detach completed: the load at the
        # removal read it false.
        _, records = rows(PLANTED["removed-before-detached"])
        removed = find(records, "PeerRemoved")
        self.assertFalse(removed["obs"]["detached"])
        self.assertNotIn("recv", removed)

    def test_each_planted_early_transition_repaired_is_accepted(self):
        def finished(header, records):
            send = find(records, "SendDetach")
            send["obs"]["finished"], send["recv"] = True, "finished"
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(finished, PLANTED["detach-before-finished"]))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

        def detached(header, records):
            removed = find(records, "PeerRemoved")
            removed["obs"]["detached"], removed["recv"] = True, "detached"
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(detached, PLANTED["removed-before-detached"]))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        _, records = rows()
        steps = [row["action"] for row in of(records, SHARD)]
        self.assertLess(steps.index("DetachTaken"), steps.index("AckStep"))
        self.assertLess(steps.index("FinishCommit"), steps.index("Detached"))
        self.assertFalse(find(records, "Detached")["obs"]["finishing"])
        header, planted = rows(DETACH_PLANTED)
        self.assertEqual(header["scope"]["planted"], "ignore-finish-inflight")
        steps = [row["action"] for row in of(planted, SHARD)]
        self.assertLess(steps.index("Detached"), steps.index("FinishCommit"))
        self.assertTrue(find(planted, "Detached")["obs"]["finishing"])

    def test_the_planted_refusal_is_its_detach_before_the_finish(self):
        # The planted run with its detach after the commit, which then
        # reads no finish in flight and the delivery's row gone, is an
        # accepted run.
        def late(header, records):
            find(records, "Detached")["obs"].update(finishing=False, retired=True)
            moved(records, "Detached", "FinishCommit")
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(late, DETACH_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_without_a_detach_while_the_ack_is_pending_lacks_coverage(self):
        # The shard takes the detach once it stepped the ACK.
        def late(_, records):
            find(records, "DetachTaken")["obs"]["acks"] = 0
            moved(records, "DetachTaken", "AckStep")

        self.assertEqual(self.verdict(edited(late)).kind, "coverage-refused")

    # Every observation of every record.

    def test_every_observation_deleted_is_refused(self):
        _, records = rows()
        for index, record in enumerate(records):
            for key in record["obs"]:
                with self.subTest(record=index, action=record["action"], key=key):

                    def drop(_, records, index=index, key=key):
                        records[index]["obs"].pop(key)

                    self.malformed(edited(drop), "observes")

    def test_every_observation_corrupted_is_refused(self):
        _, records = rows()
        for index, record in enumerate(records):
            for key, value in record["obs"].items():
                with self.subTest(record=index, action=record["action"], key=key):

                    def corrupt(_, records, index=index, key=key, value=value):
                        records[index]["obs"][key] = corrupted(key, value)

                    changed = edited(corrupt)
                    if key in IDENTITIES:
                        self.assertEqual(self.verdict(changed).kind, "malformed")
                    elif (record["action"], key) in BOUND:
                        self.malformed(changed, "names a cause iff it read it")

                        def unbound(_, records, index=index, key=key, value=value):
                            row = records[index]
                            row["obs"][key] = corrupted(key, value)
                            row.pop("recv")

                        self.refused_by_model(edited(unbound))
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
        # The model does not order the task's two publications into the
        # shard's inbox (each before the task ends): that exchange cannot
        # be refused.
        unordered = ({"IoAck", "IoWritten"},)
        _, records = rows()
        for actor in {row["actor"] for row in records}:
            steps = of(records, actor)
            for first, second in zip(steps, steps[1:]):
                if {first["action"], second["action"]} in unordered:
                    continue
                with self.subTest(actor=actor, first=first["action"], second=second["action"]):

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            mine[seq][key], mine[seq + 1][key] = mine[seq + 1][key], mine[seq][key]

                    self.assertIn(self.verdict(edited(exchange)).kind, REFUSED)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = DETACH.splitlines()
        final = next(n for n, line in enumerate(lines) if '"Attached"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records")
        self.malformed(DETACH[: len(DETACH) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")

    # The bad traces of the family's map.

    def test_a_write_after_the_task_finished_is_refused(self):
        # The shard's write moved after it took the detach, which follows
        # the task's end: the task reported the frame before it ended.
        self.malformed(edited(lambda _, records: moved(records, "Write", "DetachTaken")), "a cycle")

    def test_a_detach_while_the_ack_owns_its_credit_is_refused_by_the_model(self):
        def early(_, records):
            detached = find(records, "Detached")
            detached["obs"].update(acks=1, finishing=False)
            moved(records, "Detached", "DetachTaken")

        self.refused_by_model(edited(early))

    def test_a_detach_while_a_terminal_input_is_queued_is_refused_by_the_model(self):
        def early(_, records):
            find(records, "Detached")["obs"].update(queued=1, indexed=1)

        self.refused_by_model(edited(early))

    def test_a_detach_completed_for_another_generation_is_refused(self):
        def foreign(header, records):
            find(records, "Detached")["obs"]["conn"] = "1:3"

        self.malformed(edited(foreign), "not the scope's connection")

    def test_a_detach_enqueued_before_the_task_finished_is_refused_by_the_model(self):
        # The load before the enqueue read the task running.
        def early(_, records):
            send = find(records, "SendDetach")
            send["obs"]["finished"] = False
            send.pop("recv")

        self.refused_by_model(edited(early))

    def test_a_peer_removed_before_the_detach_completed_is_refused_by_the_model(self):
        def early(_, records):
            removed = find(records, "PeerRemoved")
            removed["obs"]["detached"] = False
            removed.pop("recv")

        self.refused_by_model(edited(early))

    def test_a_finish_reply_before_its_durable_retirement_is_refused_by_the_model(self):
        # The reply applied, the delivery's row still in the store at the
        # detach.
        def premature(_, records):
            find(records, "Detached")["obs"]["retired"] = False

        self.refused_by_model(edited(premature))

    def test_an_ack_published_after_the_disconnect_lacks_coverage(self):
        # The task pushes the DISCONNECT towards the coordinator before it
        # publishes the ACK: a legal run whose premise does not hold.
        self.assertEqual(
            self.verdict(edited(lambda _, records: moved(records, "IoAck", "IoIncoming"))).kind,
            "coverage-refused",
        )

    def test_a_disconnect_taken_before_its_push_is_refused(self):
        # The sections of the push and of the take exchanged.
        def reversed_sections(_, records):
            pushed = next(row for row in records if row["action"] == "IoIncoming")
            taken = next(row for row in records if row["action"] == "IncomingTaken")
            pushed["sync"], taken["sync"] = taken["sync"], pushed["sync"]

        self.malformed(edited(reversed_sections), "not after its push")

    def test_a_closing_store_before_the_disconnect_is_taken_is_refused(self):
        def early(_, records):
            mine = of(records, COORD)
            first, second = mine[0], mine[1]
            assert (first["action"], second["action"]) == ("IncomingTaken", "MarkClosing")
            for key in ("seq", "ord"):
                first[key], second[key] = second[key], first[key]

        self.malformed(edited(early), "does not follow the DISCONNECT's take")

    def test_the_lanes_sections_are_required(self):
        def cleared(_, records):
            for row in records:
                row["sync"] = []

        self.malformed(edited(cleared), "not its lock")

    def test_an_attach_before_the_detach_completed_is_refused_by_the_model(self):
        def early(_, records):
            request = find(records, "AttachRequest")
            request["obs"]["detached"] = False

        self.refused_by_model(edited(early))

    # Threads and their edges.

    def test_a_missing_edge_is_refused(self):
        def unreceived(_, records):
            find(records, "SendDetach").pop("recv")

        self.malformed(edited(unreceived), "names a cause iff it read it")

        def required(_, records):
            find(records, "DetachTaken").pop("recv")

        self.malformed(edited(required), "has keys")

    def test_an_edge_to_a_record_that_does_not_exist_is_refused(self):
        def missing(_, records):
            records.remove(find(records, "IoAck"))
            renumbered(records)

        self.malformed(edited(missing), "which no other thread sent")

    def test_a_cause_that_names_another_event_is_refused(self):
        def other(_, records):
            find(records, "IoAck")["send"] = find(records, "AckStep")["recv"] = "ack:2"

        self.malformed(edited(other), "names")

        def other_frame(_, records):
            find(records, "Write")["send"] = find(records, "IoWritten")["recv"] = "queued:1:1:7"

        self.malformed(edited(other_frame), "names")

    def test_a_cycle_is_refused(self):
        # The coordinator sends the detach before it marks the connection
        # closing: the task's end follows the mark and the send follows it.
        def cycle(_, records):
            mark, send = find(records, "MarkClosing"), find(records, "SendDetach")
            for key in ("seq", "ord"):
                mark[key], send[key] = send[key], mark[key]

        self.malformed(edited(cycle), "a cycle")

    def test_a_record_claimed_by_two_threads_is_refused(self):
        def claimed(_, records):
            find(records, "Write")["thread"] = IO

        self.malformed(edited(claimed), "on thread")

    # Identities and the scope.

    def test_identity_edits_are_refused(self):
        def foreign_owner(_, records):
            for row in records:
                if "frame" in row["obs"]:
                    epoch, _, sequence = row["obs"]["frame"].split(":")
                    row["obs"]["frame"] = f"{epoch}:7:{sequence}"

        self.malformed(edited(foreign_owner), "not a frame of the shard's owner")

        def noncanonical(_, records):
            find(records, "Write")["obs"]["frame"] = "01:1:6"

        self.malformed(edited(noncanonical), "not a frame identity")

        def two_frames(_, records):
            find(records, "Terminal")["obs"]["frame"] = "1:1:7"

        self.malformed(edited(two_frames), "not the one delivery's frame")

        def session(_, records):
            find(records, "MarkClosing")["obs"]["conn"] = "2:1"

        self.malformed(edited(session), "not the scope's connection")

        def packet(_, records):
            for row in records:
                if "packet_id" in row["obs"]:
                    row["obs"]["packet_id"] = 2
                for side in ("send", "recv"):
                    if row.get(side) == "ack:1":
                        row[side] = "ack:2"

        self.malformed(edited(packet), "not the scope's packet identifier")

        def renamed(_, records):
            for row in of(records, SHARD):
                row["actor"] = row["thread"] = "shard2"

        self.malformed(edited(renamed), "is a record of shard1")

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

    def test_a_fixture_substituted_for_another_is_refused(self):
        recorded = next(
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == DETACH_DIR
        )
        renamed = edited(lambda header, _: header["scope"].update(planted="ignore-finish-inflight"))
        for accepted, planted in ((DETACH_PLANTED, DETACH), (DETACH, DETACH), (DETACH, renamed)):
            with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
                for name in ("detach-before-finished.ndjson", "detach-removed-before-detached.ndjson"):
                    (Path(fresh) / name).write_text((DETACH_DIR / name).read_text())
                (Path(fresh) / "detach.ndjson").write_text(accepted)
                (Path(fresh) / "detach-ignore-finish-inflight.ndjson").write_text(planted)
                with contextlib.redirect_stderr(io.StringIO()):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((DETACH_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)


if __name__ == "__main__":
    unittest.main()
