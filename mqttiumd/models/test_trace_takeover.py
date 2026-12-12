"""Selftests of the trace family ``takeover`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/takeover/trace/`` and changes one thing.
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

TAKEOVER_DIR = HERE / "takeover" / "trace"
TAKEOVER = (TAKEOVER_DIR / "takeover.ndjson").read_text(encoding="utf-8")
TAKEOVER_PLANTED = (TAKEOVER_DIR / "takeover-record-before-shutdown.ndjson").read_text(
    encoding="utf-8"
)
WRITING = (TAKEOVER_DIR / "takeover-write-in-progress.ndjson").read_text(encoding="utf-8")
# The accepted runs, by name.
ACCEPTED = {"held-output": TAKEOVER, "write-in-progress": WRITING}
# A record dropped may leave a legal run that lacks an action.
REFUSED = ("malformed", "model-refused", "coverage-refused")
CORE = "core"


def rows(text: str = TAKEOVER) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(change: Callable[[dict, list[dict]], None], text: str = TAKEOVER) -> str:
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


def find(records: list[dict], action: str, conn: str | None = None, nth: int = 0) -> dict:
    return [
        row
        for row in records
        if row["action"] == action and (conn is None or row["obs"].get("conn") == conn)
    ][nth]


def moved(records: list[dict], row: dict, after: dict) -> None:
    """`row` moved right after `after` (same thread), the thread renumbered."""
    records.remove(row)
    records.insert(records.index(after) + 1, row)
    renumbered(records)


def other_frame(value: str) -> str:
    head, connection = value.split("@")
    epoch, owner, sequence = head.split(":")
    return f"{epoch}:{owner}:{int(sequence) + 100}@{connection}"


def corrupted(key: str, value):
    """A value of the observation's type, different."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    if key == "bound":
        return "old" if value != "old" else "new"
    if key == "kind":
        return "Complete" if value == "Failed" else "Failed"
    if key == "receipt":
        return [value[0], "Complete" if value[1] == "Failed" else "Failed"]
    if key == "receipts":
        first = value[0]
        return [[first[0], "Complete" if first[1] == "Failed" else "Failed"], *value[1:]]
    if key == "published":
        first = value[0]
        return [[first[0], "Complete" if first[1] == "Failed" else "Failed"], *value[1:]]
    if key == "frames":
        return list(reversed(value)) if len(value) > 1 else [] if value else ["1:0:1@1:1"]
    if key == "code":
        return "write_io"
    if key == "failed":
        return value[1:] if value else ["1:0:1@1:1"]
    if key == "conn":
        return "new" if value == "old" else "old"
    if key == "frame":
        return other_frame(value)
    raise AssertionError(f"no corruption of {key}")


# A corruption the script refuses before TLC.
IDENTITIES = ("conn", "frame", "receipt", "receipts", "failed")


class Takeover(unittest.TestCase):
    """MTakeoverInFlight against a run of `runtime::tests::takeover_trace`:
    the core on the test thread, each connection's task on its reactor
    thread."""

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

    def test_the_kept_runs_are_accepted(self):
        for name, text in ACCEPTED.items():
            with self.subTest(run=name):
                verdict = self.verdict(text)
                self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(TAKEOVER_PLANTED)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        _, records = rows()
        core = [(row["action"], row["obs"].get("conn")) for row in of(records, CORE)]
        stop = core.index(("StopCancel", "old"))
        self.assertEqual(
            core[stop - 2 : stop + 3],
            [
                ("NewConnect", "old"),
                ("BeginClose", "old"),
                ("StopCancel", "old"),
                ("StopShut", "old"),
                ("StopRecord", "old"),
            ],
        )
        self.assertLess(core.index(("FinishClose", "old")), core.index(("OpenNew", "new")))
        header, planted = rows(TAKEOVER_PLANTED)
        self.assertEqual(header["scope"]["planted"], "record-before-shutdown")
        core = [(row["action"], row["obs"].get("conn")) for row in of(planted, CORE)]
        stop = core.index(("StopRecord", "old"))
        self.assertEqual(core[stop + 1], ("StopCancel", "old"))

    def test_the_planted_refusal_is_its_record_before_the_shutdown(self):
        # The planted run with the old connection's record after its
        # shutdown is an accepted run.
        def late(header, records):
            moved(records, find(records, "StopRecord", "old"), find(records, "StopShut", "old"))
            header["scope"]["planted"] = "none"

        verdict = self.verdict(edited(late, TAKEOVER_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_whose_task_ends_on_an_error_lacks_coverage(self):
        def error(_, records):
            for row in records:
                if row["action"] == "End":
                    row["obs"]["code"] = "write_io"
                    row.pop("recv")

        self.assertEqual(self.verdict(edited(error)).kind, "coverage-refused")

    # Every observation of every record.

    def test_every_observation_deleted_is_refused(self):
        for run, text in ACCEPTED.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                for key in record["obs"]:
                    with self.subTest(run=run, record=index, action=record["action"], key=key):

                        def drop(_, records, index=index, key=key):
                            records[index]["obs"].pop(key)

                        self.malformed(edited(drop, text), "observes")

    def test_every_observation_corrupted_is_refused(self):
        for run, text in ACCEPTED.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                for key, value in record["obs"].items():
                    with self.subTest(run=run, record=index, action=record["action"], key=key):

                        def corrupt(_, records, index=index, key=key, value=value):
                            records[index]["obs"][key] = corrupted(key, value)

                        changed = edited(corrupt, text)
                        if key in IDENTITIES or (key == "frames" and not value):
                            # Refused by the script, or, for a record that
                            # names no frame or thread of its connection,
                            # by the model.
                            self.assertIn(
                                self.verdict(changed).kind, ("malformed", "model-refused")
                            )
                        elif key == "code" and record["action"] == "End":
                            # Its edge then names a cancellation it did not
                            # read.
                            self.malformed(changed, "names")
                        elif key == "code":
                            # Another close than the run's.
                            self.malformed(changed, "not the expected close reasons")
                        else:
                            self.refused_by_model(changed)

    # Dropped, reordered, truncated records.

    def test_every_record_dropped_is_refused(self):
        for run, text in ACCEPTED.items():
            _, records = rows(text)
            for index, record in enumerate(records):
                with self.subTest(
                    run=run, record=index, actor=record["actor"], action=record["action"]
                ):

                    def drop(_, records, index=index):
                        del records[index]
                        renumbered(records)

                    self.assertIn(self.verdict(edited(drop, text)).kind, REFUSED)

    def test_every_step_exchanged_with_the_next_on_its_thread_is_refused(self):
        accepted = []
        for text in ACCEPTED.values():
            _, records = rows(text)
            for actor in {row["actor"] for row in records}:
                steps = of(records, actor)
                for first, second in zip(steps, steps[1:]):
                    pair = (first["action"], second["action"])

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            mine[seq][key], mine[seq + 1][key] = mine[seq + 1][key], mine[seq][key]

                    kind = self.verdict(edited(exchange, text)).kind
                    if kind not in REFUSED:
                        accepted.append(pair)
        # The owner's inbox is a set: the model does not order the
        # owner's steps of independent inputs, nor a read of the lanes
        # against the step of an input already queued.
        exchanged = {frozenset(pair) for pair in accepted}
        self.assertLessEqual(exchanged, {frozenset(pair) for pair in UNORDERED}, accepted)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = TAKEOVER.splitlines()
        final = next(n for n, line in enumerate(lines) if '"Settled"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records")
        self.malformed(TAKEOVER[: len(TAKEOVER) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")

    # The bad traces of the family's map.

    def test_a_late_old_result_that_unbinds_the_new_connection_is_refused_by_the_model(self):
        def late(_, records):
            moved(records, find(records, "OwnerFrame", "old"), find(records, "OwnerOpen"))

        self.refused_by_model(edited(late))

    def test_a_new_binding_before_the_old_peer_left_is_refused_by_the_model(self):
        def early(_, records):
            finish = find(records, "FinishClose", "old")
            records.remove(finish)
            records.insert(records.index(find(records, "OwnerOpen")) + 1, finish)
            renumbered(records)

        self.refused_by_model(edited(early))

    def test_a_frame_queued_on_the_closing_connection_is_refused_by_the_model(self):
        def late(_, records):
            moved(records, find(records, "Submit", "old"), find(records, "BeginClose", "old"))

        self.refused_by_model(edited(late))

    def test_a_record_before_the_shutdown_is_refused_by_the_model(self):
        # The core's record first in the lock: its section before the
        # task's End, the reason its call installed.
        def early(_, records):
            stop, end = find(records, "StopRecord", "new"), find(records, "End", "new")
            number = int(stop["sync"][0].split(":")[1])
            # The core's section first, the task's earlier ones after it.
            for row in of(records, "new"):
                row["sync"] = [
                    f"rn:{int(sec[3:]) + 1}" if sec.startswith("rn:") and int(sec[3:]) < number else sec
                    for sec in row["sync"]
                ]
            stop["sync"] = ["rn:1"]
            stop["obs"]["inserted"], end["obs"]["inserted"] = True, False
            moved(records, stop, find(records, "BeginClose", "new"))

        self.refused_by_model(edited(early))

    # The audit's runs the checker accepted before.

    def test_a_close_with_a_frame_outstanding_before_the_flag_is_refused_by_the_model(self):
        # The new connection's close fails a frame still in the table: it
        # follows the core's load of the task's `finished`, which follows
        # the task's flag; the load moved after the close.
        def late(_, records):
            moved(records, find(records, "Finished", "new"), find(records, "FinishClose", "new"))

        self.refused_by_model(edited(late))

    def test_a_drain_repeated_before_its_collect_is_refused(self):
        def twice(_, records):
            drain = find(records, "Drain", "old")
            number = int(drain["sync"][0].split(":")[1])
            for row in records:
                row["sync"] = [
                    f"rl:{int(sec[3:]) + 1}" if sec.startswith("rl:") and int(sec[3:]) > number else sec
                    for sec in row["sync"]
                ]
            copy = json.loads(json.dumps(drain))
            copy["sync"] = [f"rl:{number + 1}"]
            records.insert(records.index(find(records, "Collect", "old")), copy)
            renumbered(records)

        self.malformed(edited(twice), "before its last take was applied")

    def test_a_receipt_taken_and_skipped_is_refused(self):
        # The second Failed of the new connection's take collected first.
        def skipped(_, records):
            drain = find(records, "Drain", "new")
            find(records, "Collect", "new")["obs"]["receipt"] = drain["obs"]["receipts"][1]

        self.malformed(edited(skipped), "not the next receipt taken")

    def test_records_out_of_their_lock_sections_are_refused(self):
        def cleared(_, records):
            for row in records:
                row["sync"] = []

        self.malformed(edited(cleared), "not one section of its lock")

    def test_an_end_on_an_error_that_names_the_cancellation_is_refused(self):
        def error(_, records):
            find(records, "End", "new")["obs"]["code"] = "write_io"

        self.malformed(edited(error), "names")

    def test_an_old_close_for_another_reason_is_refused(self):
        # Legal for the model (CoreCloseOther), not the reason of the run.
        def other(_, records):
            find(records, "BeginClose", "old")["obs"]["code"] = "client_disconnect"

        self.malformed(edited(other), "not the expected close reasons")

    def test_a_new_close_for_another_reason_is_refused(self):
        # The new connection's close is its client's DISCONNECT: a keep
        # alive timeout earns CoreCloseOther all the same, and the run's
        # expected reason refuses it.
        def other(_, records):
            find(records, "BeginClose", "new")["obs"]["code"] = "keep_alive_timeout"

        for text in ACCEPTED.values():
            self.malformed(edited(other, text), "not the expected close reasons")

    def test_a_take_split_in_two_is_refused_by_the_model(self):
        # The new connection's take of its three Failed receipts holds the
        # lane's lock: the drain takes all three, its limit being the
        # lane's capacity. A take of the first alone, the two others taken
        # once it is applied, orders the core's steps as the script
        # requires and is refused by the model.
        def split(_, records):
            drain = find(records, "Drain", "new")
            number = int(drain["sync"][0].split(":")[1])
            for row in records:
                row["sync"] = [
                    f"rn:{int(sec[3:]) + 1}" if sec.startswith("rn:") and int(sec[3:]) > number else sec
                    for sec in row["sync"]
                ]
            rest = json.loads(json.dumps(drain))
            rest["obs"]["receipts"] = drain["obs"]["receipts"][1:]
            rest["sync"] = [f"rn:{number + 1}"]
            drain["obs"]["receipts"] = drain["obs"]["receipts"][:1]
            records.insert(records.index(find(records, "Collect", "new", nth=1)), rest)
            renumbered(records)

        self.refused_by_model(edited(split, WRITING))

    def test_a_close_that_drops_the_rest_of_a_take_is_refused_by_the_model(self):
        # Before ADR 0076 a plain close stopped at the first Failed of a
        # take and failed the frames of the rest itself; a close now reads
        # the lane to its end: a take not applied whole at the close is
        # refused.
        def dropped(_, records):
            drain = find(records, "Drain", "new")
            for receipt in drain["obs"]["receipts"][1:]:
                records.remove(next(row for row in records if row["obs"].get("receipt") == receipt))
            close = find(records, "FinishClose", "new")
            close["obs"]["failed"] = [receipt[0] for receipt in drain["obs"]["receipts"][1:]]
            renumbered(records)

        for text in ACCEPTED.values():
            self.refused_by_model(edited(dropped, text))

    def test_a_stop_that_claims_a_reason_already_installed_is_refused_by_the_model(self):
        # The old task's End installed its reason first (its lanes section
        # precedes the core's): the core's call kept it.
        def claims(_, records):
            row = find(records, "StopRecord", "old")
            row["obs"]["inserted"] = True

        self.refused_by_model(edited(claims, WRITING))

    def test_a_cancel_read_before_the_check_lacks_coverage(self):
        # The old task's second frame unchecked when it ends: no write in
        # progress raced the close.
        def unchecked(_, records):
            records.remove(find(records, "Check", "old", 1))
            renumbered(records)

        self.assertEqual(self.verdict(edited(unchecked, WRITING)).kind, "coverage-refused")

    def test_the_write_run_witnesses_the_task_writing(self):
        _, records = rows(WRITING)
        old = [row["action"] for row in of(records, "old")]
        self.assertEqual(old[:6], ["Take", "Check", "Write", "Report", "Take", "Check"])
        self.assertLess(old.index("Check", 2), old.index("End"))

        def held(header, records):
            for action in ("Take", "Check", "Write", "Report"):
                row = find(records, action, "old")
                records.remove(row)
            renumbered(records)

        self.assertIn(self.verdict(edited(held, WRITING)).kind, REFUSED)

    # Threads and their edges.

    def test_a_missing_edge_is_refused(self):
        def unreceived(_, records):
            find(records, "End", "old").pop("recv")

        self.malformed(edited(unreceived), "names")

        def required(_, records):
            find(records, "StopCancel", "old").pop("send")

        self.malformed(edited(required), "has keys")

    def test_an_edge_to_a_record_that_does_not_exist_is_refused(self):
        def missing(_, records):
            records.remove(find(records, "Flag", "new"))
            renumbered(records)

        self.malformed(edited(missing), "which no other thread sent")

    def test_a_cause_of_the_other_connection_is_refused(self):
        def other(_, records):
            find(records, "End", "old")["recv"] = "cancel:new"
            find(records, "End", "new")["recv"] = "cancel:old"

        self.assertEqual(self.verdict(edited(other)).kind, "malformed")

    def test_a_section_of_the_other_connection_is_refused(self):
        def other(_, records):
            for row in records:
                if row["obs"].get("conn") == "old":
                    row["sync"] = [s.replace("ol:", "on:").replace("rl:", "rn:") for s in row["sync"]]
                elif row["obs"].get("conn") == "new":
                    row["sync"] = [s.replace("on:", "ol:").replace("rn:", "rl:") for s in row["sync"]]

        self.malformed(edited(other), "not a lock of its connection")

    def test_a_cycle_is_refused(self):
        # The old task seals before the core queues the frame: the seal's
        # output section follows the submission's, the submission's
        # section the seal's.
        def cycle(_, records):
            find(records, "Submit", "old")["sync"] = ["ol:2"]
            find(records, "Seal", "old")["sync"] = ["ol:1"]
            find(records, "End", "old")["recv"] = "cancel:old"

        verdict = self.verdict(edited(cycle))
        self.assertIn(verdict.kind, ("malformed", "model-refused"), verdict.account)

    def test_a_record_claimed_by_two_threads_is_refused(self):
        def claimed(_, records):
            find(records, "Seal", "old")["thread"] = "new"

        self.malformed(edited(claimed), "on thread")

    # Identities and the scope.

    def test_identity_edits_are_refused(self):
        def session(_, records):
            row = find(records, "Submit", "old")
            row["obs"]["frame"] = row["obs"]["frame"].replace("@1:", "@2:")

        self.malformed(edited(session), "is not a frame of the old connection")

        def generation(_, records):
            row = find(records, "Seal", "old")
            row["obs"]["frames"] = [name.replace("@1:1", "@1:3") for name in row["obs"]["frames"]]

        self.malformed(edited(generation), "is not a frame of the old connection")

        def owner(_, records):
            row = find(records, "Submit", "old")
            epoch, rest = row["obs"]["frame"].split(":", 1)
            row["obs"]["frame"] = f"{epoch}:7:{rest.split(':', 1)[1]}"

        self.malformed(edited(owner), "is not a frame of the old connection")

        def noncanonical(_, records):
            row = find(records, "Submit", "old")
            row["obs"]["frame"] = "0" + row["obs"]["frame"]

        self.malformed(edited(noncanonical), "not a frame identity")

        def twice(_, records):
            second = find(records, "Submit", "new", 1)
            second["obs"]["frame"] = find(records, "Submit", "new")["obs"]["frame"]

        self.malformed(edited(twice), "submitted twice")

        def unknown(_, records):
            row = find(records, "OwnerFrame", "new")
            row["obs"]["frame"] = other_frame(row["obs"]["frame"])

        self.malformed(edited(unknown), "never submitted")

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
            fixtures
            for kept, fixtures in check_trace.ALL_RECORDED
            if kept == TAKEOVER_DIR and "takeover.ndjson" in fixtures
        )
        renamed = edited(lambda header, _: header["scope"].update(planted="record-before-shutdown"))
        for accepted, planted in (
            (TAKEOVER_PLANTED, TAKEOVER),
            (TAKEOVER, TAKEOVER),
            (TAKEOVER, renamed),
        ):
            with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
                (Path(fresh) / "takeover-write-in-progress.ndjson").write_text(WRITING)
                (Path(fresh) / "takeover.ndjson").write_text(accepted)
                (Path(fresh) / "takeover-record-before-shutdown.ndjson").write_text(planted)
                with contextlib.redirect_stderr(io.StringIO()):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((TAKEOVER_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)


# Exchanges the model accepts: the owner's inbox is a set, so its steps of
# queued inputs are not ordered against each other nor against the core's
# reads and closes that queue other inputs, and the core's reads of the
# tasks' end are stutters. `Runtime::close` loads a task's `finished`
# right before it takes the lane again: that load and the take read what
# the task published before its flag, in either order.
UNORDERED = frozenset(
    {
        ("OwnerFrame", "FinishClose"),
        ("OwnerClosed", "OpenNew"),
        ("Collect", "OwnerFrame"),
        ("OwnerClosed", "OwnerFrame"),
        ("OwnerFrame", "Finished"),
        ("Finished", "Finished"),
        ("Finished", "Drain"),
        ("OwnerFrame", "OwnerFrame"),
        ("OwnerFrame", "Submit"),
    }
)

if __name__ == "__main__":
    unittest.main()
