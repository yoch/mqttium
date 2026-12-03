"""Selftests of the trace family ``group-commit`` (``trace_group_commit.py``).

Run from ``mqttiumd/`` (TLC needs Java)::

    python -B models/test_trace_group_commit.py

``test_check_trace.py`` runs them too. Each test starts from the kept
trace of R3's group (``models/group-commit/trace/r3.ndjson``), which must
be accepted, changes one thing and expects a refusal by the stage that
should give it.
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

GC_DIR = HERE / "group-commit" / "trace"
R3 = (GC_DIR / "r3.ndjson").read_text(encoding="utf-8")
R3_PLANTED = (GC_DIR / "r3-answer-before-commit.ndjson").read_text(encoding="utf-8")
REFUSED = ("model-refused", "malformed")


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


def past_checks(text: str) -> check_trace.Trace:
    """``text`` as TLC would get it, without the checks made before TLC."""
    trace = check_trace.parse(R3)
    actors: dict[str, list[dict]] = {}
    for row in sorted(rows(text)[1], key=lambda row: row["seq"]):
        actors.setdefault(row["actor"], []).append(row)
    trace.actors = actors
    return trace


def find(records: list[dict], action: str, nth: int = 0) -> dict:
    return [row for row in records if row["action"] == action][nth]


def other(value, choices):
    return next(choice for choice in choices if choice != value)


def corrupted(key: str, value, records: list[dict]):
    """A value of the observation's type, different, that the script's
    checks accept."""
    ops = sorted({row["obs"]["op"] for row in records if "op" in row["obs"]})
    effects = sorted({row["obs"]["effect"] for row in records if "effect" in row["obs"]})
    if key == "op":
        return other(value, ops)
    if key == "effect":
        return other(value, effects)
    if key == "client":
        return other(value, ("gc-a", "gc-b", "gc-c"))
    if key == "lane":
        return other(value, (0, 1, 2))
    if key == "reply":
        return other(value, ("committed", "rejected", "unknown"))
    if key == "members":
        return [value[1], value[0], *value[2:]]
    if key == "answers":
        return [*value[:-1], other(value[-1], ("committed", "rejected"))]
    if key == "wrote":
        return [*value[:2], not value[2], *value[3:]]
    if key == "receipts":
        return [other(value[0], ("committed", "rejected")), *value[1:]]
    if key == "decisions":
        return [
            [value[0][0], other(value[0][1], ("committed", "rejected")), value[0][2]],
            *value[1:],
        ]
    if key == "sessions":
        # gc-a's session said to be opened by gc-b's operation.
        return [[value[0][0], value[0][1], value[1][2]], *value[1:]]
    if key in ("incarnation", "epoch"):
        return value + 1
    raise AssertionError(f"no corruption of {key}")


class GroupCommit(unittest.TestCase):
    """The family group-commit: R3's group of five members on three lanes,
    and the same run under the writer mutant AnswerBeforeCommit."""

    def verdict(self, text: str) -> check_trace.Verdict:
        return check_trace.judge(text)

    def refused_by_model(self, text: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def malformed(self, text: str, why: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "malformed", verdict.account)
        self.assertIn(why, verdict.account)

    # The refusal's justification and the run's inputs.

    def test_a_refusal_justified_by_a_later_member_is_refused(self):
        # The refused operation's client becomes gc-b and gc-b's opener
        # moves to the end of the group: the refusal comes before the open
        # that would justify it.
        refused_op = "1:0:1:2"

        def later(_, records):
            find(records, "Submit", 1)["obs"]["client"] = "gc-b"
            for decision in find(records, "Reopened")["obs"]["decisions"]:
                if decision[0] == refused_op:
                    decision[2] = "gc-b"
            members = find(records, "GroupFormed")["obs"]["members"]
            index = next(i for i, item in enumerate(members) if item[0] == 2)
            members.append(members.pop(index))
            returned = find(records, "StoreReturned")["obs"]
            for key in ("answers", "wrote", "receipts"):
                returned[key].append(returned[key].pop(index))

        self.assertEqual(find(rows(R3)[1], "Submit", 1)["obs"]["op"], refused_op)
        # R3's inputs are bound: D's client is gc-a.
        self.malformed(edited(R3, later), "not R3's")
        # The model alone, past the checks before TLC, refuses it too.
        verdict = check_trace.model_check(past_checks(edited(R3, later)))
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def test_r3_without_shard2_is_refused(self):
        def without(_, records):
            gone = find(records, "ShardSubmit", 2)["obs"]["op"]
            records[:] = [
                row
                for row in records
                if row.get("shard") != 2
                and not (row["action"] == "Release" and row["obs"]["lane"] == 2)
            ]
            members = find(records, "GroupFormed")["obs"]["members"]
            index = next(i for i, item in enumerate(members) if item[0] == 2)
            del members[index]
            returned = find(records, "StoreReturned")["obs"]
            for key in ("answers", "wrote", "receipts"):
                del returned[key][index]
            reopened = find(records, "Reopened")["obs"]
            reopened["decisions"] = [d for d in reopened["decisions"] if d[0] != gone]
            reopened["sessions"] = [s for s in reopened["sessions"] if s[2] != gone]
            renumbered(records)

        self.malformed(edited(R3, without), "not R3's")
        # The model alone requires a release on each of R3's lanes.
        verdict = check_trace.model_check(past_checks(edited(R3, without)))
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def test_r3s_inputs_are_compared_in_their_order(self):
        # Shard 1's two effects exchanged everywhere they are named: the
        # same set of inputs, which the model numbers alike, submitted in
        # the order the replay does not make.
        swap = {"1:1:1": "1:1:2", "1:1:2": "1:1:1"}

        def walk(value):
            if isinstance(value, str):
                return swap.get(value, value)
            if isinstance(value, list):
                return [walk(item) for item in value]
            if isinstance(value, dict):
                return {key: walk(item) for key, item in value.items()}
            return value

        def exchanged(_, records):
            for row in records:
                row["obs"] = walk(row["obs"])

        self.malformed(edited(R3, exchanged), "in its order")

    # The kept traces, the planted run and coverage.

    def test_r3_is_accepted(self):
        verdict = self.verdict(R3)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        header, records = rows(R3)
        self.assertEqual(header["family"], "group-commit")
        self.assertEqual(header["scope"]["planted"], "none")
        group = find(records, "GroupFormed")["obs"]["members"]
        self.assertEqual([item[0] for item in group], [1, 2, 1, 0, 0])
        self.assertEqual(group[0][2], group[2][2], "member 3 repeats member 1")
        returned = find(records, "StoreReturned")["obs"]
        self.assertEqual(returned["answers"][-1], "rejected")
        self.assertEqual(returned["wrote"][2], False, "recognised, nothing written")
        self.assertEqual(rows(R3_PLANTED)[0]["scope"]["planted"], "answer-before-commit")

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(R3_PLANTED)

    def test_the_planted_refusal_is_the_early_answer(self):
        # Map refusal 1: an early PendingOrUnknown, even though the correct
        # reply follows. Without its release and receipt the planted run
        # is R3, accepted: the refusal is at the early release.
        _, records = rows(R3_PLANTED)
        call = find(records, "StoreCall")
        early = find(records, "Release")
        self.assertLess(early["ord"], call["ord"])
        self.assertEqual(early["obs"]["reply"], "unknown")

        def without(_, records):
            release = find(records, "Release")
            received = next(
                r
                for r in records
                if r["action"] == "ShardReceived" and r["obs"]["reply"] == "unknown"
            )
            records.remove(release)
            records.remove(received)
            renumbered(records)

        self.assertEqual(rows(edited(R3_PLANTED, without))[1], rows(R3)[1])

    def test_a_legal_group_without_repeat_or_refusal_lacks_coverage(self):
        # Members 3 (the repeat) and 5 (the refusal) taken out of the run:
        # legal, but neither recognition nor a savepoint rollback is shown.
        def plain(_, records):
            group = find(records, "GroupFormed")["obs"]
            gone = {group["members"][2][1], group["members"][4][1]}
            gone_op = group["members"][4][2]
            keep = [i for i, item in enumerate(group["members"]) if item[1] not in gone]
            returned = find(records, "StoreReturned")["obs"]
            for key in ("answers", "wrote", "receipts"):
                returned[key] = [returned[key][i] for i in keep]
            group["members"] = [group["members"][i] for i in keep]
            reopened = find(records, "Reopened")["obs"]
            reopened["decisions"] = [d for d in reopened["decisions"] if d[0] != gone_op]
            records[:] = [r for r in records if r["obs"].get("effect") not in gone]
            renumbered(records)

        # Not R3's inputs; past the checks before TLC, a legal run that
        # lacks coverage.
        self.malformed(edited(R3, plain), "not R3's")
        verdict = check_trace.model_check(past_checks(edited(R3, plain)))
        self.assertEqual(verdict.kind, "coverage-refused", verdict.account)

    # Every observation of every record.

    def test_every_observation_deleted_is_refused(self):
        _, records = rows(R3)
        for index, record in enumerate(records):
            for key in record["obs"]:
                with self.subTest(record=index, action=record["action"], key=key):

                    def drop(_, records, index=index, key=key):
                        records[index]["obs"].pop(key)

                    self.malformed(edited(R3, drop), "observes")

    def test_every_observation_corrupted_is_refused(self):
        _, records = rows(R3)
        for index, record in enumerate(records):
            for key, value in record["obs"].items():
                with self.subTest(record=index, action=record["action"], key=key):

                    def corrupt(_, records, index=index, key=key, value=value):
                        records[index]["obs"][key] = corrupted(key, value, records)

                    text = edited(R3, corrupt)
                    if key in ("incarnation", "epoch"):
                        self.malformed(text, "another")
                    elif key == "client" and record["action"].endswith("Submit"):
                        self.malformed(text, "not R3's")
                    elif key == "members" or (
                        key in ("op", "effect", "lane") and record["action"].endswith("Submit")
                    ):
                        # The owner of a submission is its lane; member 1
                        # moved names a repeat beyond the model.
                        verdict = self.verdict(text)
                        self.assertIn(verdict.kind, REFUSED, verdict.account)
                    else:
                        self.refused_by_model(text)

    # Dropped, reordered, truncated records.

    def test_every_record_dropped_is_refused(self):
        _, records = rows(R3)
        for index, record in enumerate(records):
            with self.subTest(record=index, action=record["action"]):

                def drop(_, records, index=index):
                    del records[index]
                    renumbered(records)

                text = edited(R3, drop)
                if record["action"] == "Reopened":
                    self.malformed(text, "truncated")
                elif record["action"] in ("GroupFormed", "StoreCall", "StoreReturned"):
                    self.malformed(text, "one group")
                elif record["action"].endswith("Submit"):
                    self.malformed(text, "not R3's")
                else:
                    self.refused_by_model(text)

    def test_a_record_dropped_with_its_number_is_refused(self):
        self.malformed(edited(R3, lambda _, records: records.pop(3)), "is not 0, 1, 2")

    def test_a_release_before_the_store_returned_is_refused(self):
        def early(_, records):
            release = find(records, "Release")
            records.remove(release)
            records.insert(records.index(find(records, "StoreReturned")), release)
            renumbered(records)

        self.refused_by_model(edited(R3, early))

    def test_a_reply_received_before_its_release_is_refused(self):
        def early(_, records):
            received = find(records, "Received")
            records.remove(received)
            records.insert(records.index(find(records, "Release")), received)
            renumbered(records)

        self.refused_by_model(edited(R3, early))

    def test_a_lane_out_of_its_submission_order_is_refused(self):
        def swapped(_, records):
            members = find(records, "GroupFormed")["obs"]["members"]
            members[3], members[4] = members[4], members[3]

        self.refused_by_model(edited(R3, swapped))

    def test_the_recorded_order_is_followed(self):
        # The group's store call exchanged with its formation in the
        # emission order only, each actor's sequence kept.
        def exchanged(_, records):
            formed, call = find(records, "GroupFormed"), find(records, "StoreCall")
            formed["ord"], call["ord"] = call["ord"], formed["ord"]
            formed["seq"], call["seq"] = call["seq"], formed["seq"]

        self.refused_by_model(edited(R3, exchanged))

    def test_a_trace_cut_before_the_store_was_read_is_refused(self):
        self.malformed("\n".join(R3.splitlines()[:-1]) + "\n", "truncated")

    def test_a_trace_cut_inside_a_record_is_refused(self):
        self.malformed(R3[:-20], "not JSON")

    def test_a_trace_with_only_its_header_is_refused(self):
        self.malformed(R3.splitlines()[0] + "\n", "projection onto the model is empty")

    # The map's refusals: replies of two owners exchanged, totals kept; a
    # member moved out of its group.

    def test_two_owners_replies_exchanged_are_refused(self):
        # C's (lane 0) and B's (lane 2) committed releases exchange their
        # identities: every total is the same.
        def exchanged(_, records):
            c = find(records, "Release", 0)
            b = find(records, "Release", 4)
            for key in ("effect", "op"):
                c["obs"][key], b["obs"][key] = b["obs"][key], c["obs"][key]

        self.refused_by_model(edited(R3, exchanged))

    def test_a_refusal_and_a_commit_exchanged_between_owners_are_refused(self):
        def exchanged(_, records):
            d = find(records, "Release", 1)
            a = find(records, "Release", 2)
            d["obs"]["reply"], a["obs"]["reply"] = a["obs"]["reply"], d["obs"]["reply"]
            for row in records:
                if row["action"].endswith("Received") and row["obs"]["effect"] in (
                    d["obs"]["effect"],
                    a["obs"]["effect"],
                ):
                    row["obs"]["reply"] = (
                        d["obs"]["reply"]
                        if row["obs"]["effect"] == d["obs"]["effect"]
                        else a["obs"]["reply"]
                    )

        self.refused_by_model(edited(R3, exchanged))

    def test_a_submission_left_out_of_the_group_is_refused(self):
        # D submitted but not a member: the store still decided it.
        def moved(_, records):
            group = find(records, "GroupFormed")["obs"]
            group["members"] = group["members"][:4]
            returned = find(records, "StoreReturned")["obs"]
            for key in ("answers", "wrote", "receipts"):
                returned[key] = returned[key][:4]
            records[:] = [
                r
                for r in records
                if not (r["action"] in ("Release", "Received") and r["obs"]["reply"] == "rejected")
            ]
            renumbered(records)

        self.refused_by_model(edited(R3, moved))

    # Identities.

    def test_a_store_operation_not_in_the_trace_is_refused(self):
        def extra(_, records):
            find(records, "Reopened")["obs"]["decisions"].append(["1:0:1:3", "committed", "gc-c"])

        self.refused_by_model(edited(R3, extra))

    def test_a_refused_open_of_another_open_client_is_not_r3(self):
        # D's client changed in its submission and in its stored recipe: a
        # legal run (gc-b is open too), but not R3's inputs.
        def moved(_, records):
            d = records[1]["obs"]
            d["client"] = "gc-b"
            for item in find(records, "Reopened")["obs"]["decisions"]:
                if item[0] == d["op"]:
                    item[2] = "gc-b"
            self.assertEqual(find(records, "Reopened")["obs"]["decisions"][1][2], "gc-b")

        self.malformed(edited(R3, moved), "not R3's")

    def test_a_stored_recipe_of_another_client_is_refused(self):
        def moved(_, records):
            find(records, "Reopened")["obs"]["decisions"][1][2] = "gc-b"

        self.refused_by_model(edited(R3, moved))

    def test_a_second_session_of_one_operation_is_refused(self):
        def extra(_, records):
            sessions = find(records, "Reopened")["obs"]["sessions"]
            sessions[2] = [sessions[2][0], sessions[2][1], sessions[0][2]]

        self.refused_by_model(edited(R3, extra))

    def test_an_operation_of_a_foreign_incarnation_is_refused(self):
        def foreign(_, records):
            for row in records:
                if row["obs"].get("op") == "1:2:1:1":
                    row["obs"]["op"] = "2:2:1:1"

        self.malformed(edited(R3, foreign), "another store incarnation")

    def test_a_submission_of_another_owner_is_refused(self):
        def stranger(_, records):
            find(records, "ShardSubmit", 2)["obs"]["op"] = "1:1:1:5"

        self.malformed(edited(R3, stranger), "not of lane 2")

    def test_non_canonical_identities_are_refused(self):
        for key, value in (("op", "1:0:1:01"), ("effect", "1:0:01")):
            with self.subTest(key=key):

                def spelt(_, records, key=key, value=value):
                    records[0]["obs"][key] = value

                self.malformed(edited(R3, spelt), "not an")

    def test_a_client_beyond_the_scope_is_refused(self):
        def stranger(_, records):
            records[0]["obs"]["client"] = "gc-d"

        self.malformed(edited(R3, stranger), "beyond the scope")

    def test_a_repeat_of_another_member_is_beyond_the_model(self):
        def repeated(_, records):
            members = find(records, "GroupFormed")["obs"]["members"]
            members[4][2] = members[3][2]

        self.malformed(edited(R3, repeated), "Repeats")

    def test_a_group_of_one_is_beyond_the_model(self):
        def single(_, records):
            group = find(records, "GroupFormed")["obs"]
            group["members"] = group["members"][:1]

        self.malformed(edited(R3, single), "a group of one")

    def test_a_second_group_is_beyond_the_scope(self):
        def second(_, records):
            call = find(records, "StoreCall")
            records.insert(records.index(call), dict(call))
            renumbered(records)

        self.malformed(edited(R3, second), "one group")

    # The header and the fixtures.

    def test_every_scope_value_changed_is_refused(self):
        header, _ = rows(R3)
        for key, value in header["scope"].items():
            with self.subTest(key=key):
                if isinstance(value, int):
                    changed = value + 1
                elif isinstance(value, list):
                    changed = [*value, value[-1]]
                else:
                    changed = value + "-other"

                def change(header, _, key=key, changed=changed):
                    header["scope"][key] = changed

                self.malformed(edited(R3, change), "header")

    def test_a_scope_value_of_another_json_type_is_refused(self):
        for key, value in (("lanes", [0, True, 2]), ("group", 64.0), ("shards", "1,2")):
            with self.subTest(key=key):

                def change(header, _, key=key, value=value):
                    header["scope"][key] = value

                self.malformed(edited(R3, change), "header")

    def test_unsupported_labels_are_refused(self):
        for label in ("GroupAppliedApart", "ReleaseOther"):
            with self.subTest(label=label):

                def other_label(_, records, label=label):
                    find(records, "StoreCall")["action"] = label

                self.malformed(edited(R3, other_label), "unsupported")

    def test_a_record_of_another_actor_is_refused(self):
        def moved(_, records):
            find(records, "StoreReturned")["actor"] = "coord"

        self.malformed(edited(R3, moved), "is a record of writer")

    def test_a_fixture_is_not_replaced_by_another_run(self):
        with tempfile.TemporaryDirectory() as work:
            fresh, kept = Path(work) / "fresh", Path(work) / "kept"
            fresh.mkdir()
            kept.mkdir()
            recorded = next(f for kept, f in check_trace.ALL_RECORDED if kept == GC_DIR)
            # R3 installed under the planted run's name.
            (fresh / "r3.ndjson").write_text(R3, encoding="utf-8")
            (fresh / "r3-answer-before-commit.ndjson").write_text(R3, encoding="utf-8")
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
        self.assertEqual(self.verdict(R3).kind, "inconclusive")
        self.assertEqual(self.verdict(R3_PLANTED).kind, "inconclusive")


if __name__ == "__main__":
    unittest.main()
