"""Selftests of the trace family ``inline-lease`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/inline-lease/trace/`` and changes one thing. The tests named
``test_audit_*`` replay the wrong runs an audit found accepted.
"""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_trace  # noqa: E402
import trace_inline_lease  # noqa: E402
from test_trace_transport_credit import _retrying  # noqa: E402

check_trace.model_check = _retrying(check_trace.model_check)

LEASE_DIR = HERE / "inline-lease" / "trace"
LEASE = (LEASE_DIR / "lease.ndjson").read_text(encoding="utf-8")
LEASE_PLANTED = (LEASE_DIR / "lease-skip-cap-check.ndjson").read_text(encoding="utf-8")
REFUSED = ("malformed", "model-refused")
COORD, SHARD = "coord", "dshard"


def rows(text: str = LEASE) -> tuple[dict, list[dict]]:
    lines = [json.loads(line) for line in text.splitlines()]
    return lines[0], lines[1:]


def edited(change: Callable[[dict, list[dict]], None], text: str = LEASE) -> str:
    header, records = rows(text)
    change(header, records)
    return "\n".join(json.dumps(row) for row in [header, *records]) + "\n"


def of(records: list[dict], actor: str) -> list[dict]:
    return [row for row in records if row["actor"] == actor]


def renumbered(records: list[dict]) -> None:
    for actor in {row["actor"] for row in records}:
        for seq, row in enumerate(of(records, actor)):
            row["seq"], row["ord"] = seq, seq + 1


def find(records: list[dict], actor: str, action: str, nth: int = 0) -> dict:
    return [row for row in of(records, actor) if row["action"] == action][nth]


def other_operation(value: str) -> str:
    incarnation, owner, epoch, sequence = value.split(":")
    return f"{incarnation}:{owner}:{epoch}:{int(sequence) + 100}"


def corrupted(key: str, value):
    """A value of the observation's type, different."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    if key in ("op", "claim", "batch"):
        return other_operation(value)
    if key == "delivery":
        head, index = value.split("/")
        return f"{head}/{int(index) + 1}"
    if key == "session":
        return str(int(value) + 2)
    if key == "to":
        return [*value, "99"] if value else ["99"]
    if key == "used":
        return sorted({*value, 3})
    if key == "claims":
        return [[item[0], item[1] + 1, item[2]] for item in value] or [
            ["1:0:1:1", 1, "1:0:1:1/0"]
        ]
    if key == "outcome":
        return "rejected"
    if key == "msg":
        return "NotifyDirty" if value != "NotifyDirty" else "Retire"
    raise AssertionError(f"no corruption of {key}")


# The adjacent exchanges on one thread that the checks accept: the two
# steps are independent (another publication's, or a message for no
# session), and both orders are runs of the product. Each is asserted.
COMMUTING = {
    (COORD, "Admit", "Submit"),
    (COORD, "Submit", "Durable"),
    (COORD, "Read", "Durable"),
    (COORD, "Send", "Puback"),
    (SHARD, "Apply", "Recv"),
    (SHARD, "Recv", "PubackRecv"),
    (SHARD, "Ack", "Emit"),
}


class InlineLease(unittest.TestCase):
    """MInlineLease against a run of `sharded_lease::lease_trace`: the
    coordinator and the subscriber on the test thread, the subscriber's
    shard on its own."""

    def verdict(self, text: str) -> check_trace.Verdict:
        return check_trace.judge(text)

    def refused_by_model(self, text: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def malformed(self, text: str, why: str) -> None:
        verdict = self.verdict(text)
        self.assertEqual(verdict.kind, "malformed", verdict.account)
        self.assertIn(why, verdict.account)

    def refused(self, text: str) -> None:
        verdict = self.verdict(text)
        self.assertIn(verdict.kind, REFUSED, verdict.account)

    # The kept traces.

    def test_the_kept_run_is_accepted(self):
        verdict = self.verdict(LEASE)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(LEASE_PLANTED)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        _, records = rows()
        self.assertEqual([find(records, COORD, "Admit", n)["obs"]["pid"] for n in (0, 1)], [1, 2])
        self.assertEqual(
            [row["obs"]["payload"] for row in of(records, COORD) if row["action"] == "Read"],
            [1, 2],
        )
        # The first PUBACK was withheld until the shard held both claims.
        shard = [row["action"] for row in of(records, SHARD)]
        self.assertLess(shard.index("Apply", 2), shard.index("PubackRecv"))
        header, planted = rows(LEASE_PLANTED)
        self.assertEqual(header["scope"]["planted"], "skip-cap-check")
        third = find(planted, COORD, "Admit", 2)["obs"]
        self.assertEqual((third["pid"], third["inflight"], third["cap"]), (3, 2, 2))

    def test_the_planted_fixture_is_credited(self):
        recorded = next(
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == LEASE_DIR
        )
        credit = recorded["lease-skip-cap-check.ndjson"].credit
        self.assertIsNone(credit(LEASE_PLANTED))
        verdict = self.verdict(trace_inline_lease.repaired(LEASE_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_claim_is_legal_with_room_for_it(self):
        # With a lease room of three, read as such, the planted run is an
        # execution: the refusal is the room's.
        family = check_trace.FAMILIES["inline-lease"]
        constants = family.constants

        def roomier(trace):
            return constants(trace).replace("Cap = 2", "Cap = 3")

        def three(_, records):
            for row in of(records, COORD):
                if row["action"] == "Admit":
                    row["obs"]["cap"] = 3

        roomy = dataclasses.replace(family, constants=roomier)
        with mock.patch.dict(check_trace.FAMILIES, {"inline-lease": roomy}):
            verdict = self.verdict(edited(three, LEASE_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_lacking_a_mandatory_action_is_refused_for_coverage(self):
        family = check_trace.FAMILIES["inline-lease"]
        mandatory = family.mandatory

        def more(scope):
            return mandatory(scope) | {"TryPublish"}

        strict = dataclasses.replace(family, mandatory=more)
        with mock.patch.dict(check_trace.FAMILIES, {"inline-lease": strict}):
            self.assertEqual(self.verdict(LEASE).kind, "coverage-refused")

    # The audit's wrong runs, each accepted before the fix.

    def test_audit_l1_an_end_with_a_live_claim_is_refused(self):
        def live(_, records):
            end = find(records, COORD, "End")
            end["obs"]["inflight"], end["obs"]["used"] = 1, [2]

        self.refused_by_model(edited(live))

    def test_audit_l2_a_publish_beyond_receive_maximum_is_refused(self):
        # Emit(2) before the shard received the PUBACK of 1.
        def early(_, records):
            emit = find(records, SHARD, "Emit", 1)
            records.remove(emit)
            records.insert(records.index(find(records, SHARD, "PubackRecv")), emit)
            renumbered(records)

        self.refused_by_model(edited(early))

        # A PUBACK the subscriber never sent, or the shard never received.
        def unsent(_, records):
            records.remove(find(records, COORD, "Puback"))
            renumbered(records)

        self.malformed(edited(unsent), "which no other thread sent")

        def unread(_, records):
            records.remove(find(records, SHARD, "PubackRecv"))
            renumbered(records)

        self.refused(edited(unread))

    def test_audit_l3_a_release_of_the_wrong_bit_is_refused(self):
        def swapped(_, records):
            first, second = find(records, SHARD, "Ack"), find(records, SHARD, "Ack", 1)
            first["obs"]["cleared"], second["obs"]["cleared"] = 2, 1

        self.refused_by_model(edited(swapped))

        def no_bit(_, records):
            find(records, SHARD, "Ack")["obs"]["had"] = False
            find(records, SHARD, "Ack")["obs"]["decremented"] = False

        self.refused_by_model(edited(no_bit))

    def test_audit_l4_a_reply_of_another_operation_is_refused(self):
        def other(_, records):
            reply = find(records, COORD, "Reply")
            incarnation = reply["obs"]["op"].split(":")[0]
            reply["obs"]["op"] = reply["obs"]["batch"] = f"{incarnation}:9:1:77"

        self.malformed(edited(other), "another operation")

        def other_claim(_, records):
            claim = find(records, COORD, "Reply")["obs"]["claims"][0]
            claim[2] = claim[2].replace("/0", "/1")

        self.malformed(edited(other_claim), "not the submitted one")

    def test_audit_l5_a_reply_before_its_commit_is_refused(self):
        def early(_, records):
            find(records, COORD, "Durable")["obs"]["committed"] = False

        self.malformed(edited(early), "outside the scope")

        def unread(_, records):
            records.remove(find(records, COORD, "Durable"))
            renumbered(records)

        self.malformed(edited(unread), "without its durable outcome read")

    def test_audit_l6_a_scan_hold_or_existing_row_is_refused(self):
        def scanned(_, records):
            apply = find(records, SHARD, "Apply")
            scan = {**apply, "action": "Scan", "obs": {}}
            records.insert(records.index(apply), scan)
            renumbered(records)

        self.malformed(edited(scanned), "unsupported")

        def held(_, records):
            reply = find(records, COORD, "Reply")
            hold = {**reply, "action": "Hold", "obs": {"pid": 1}}
            records.insert(records.index(reply) + 1, hold)
            renumbered(records)

        self.malformed(edited(held), "unsupported")

        def existing(_, records):
            find(records, SHARD, "Apply")["obs"]["inserted"] = False

        self.malformed(edited(existing), "outside the scope")

        def other_row(_, records):
            apply = find(records, SHARD, "Apply")
            apply["obs"]["delivery"] = apply["obs"]["delivery"].replace("/0", "/1")

        self.malformed(edited(other_row), "was not submitted")

    def test_audit_l7_a_lane_edge_joining_different_messages_is_refused(self):
        def unrelated(_, records):
            send = json.loads(json.dumps(find(records, COORD, "Send")))
            send["obs"] = {"msg": "Retire", "to": ["7"], "claims": []}
            send["send"] = send["send"].split(":")[0] + ":4"
            recv = json.loads(json.dumps(find(records, SHARD, "Recv")))
            recv["obs"] = {"msg": "Attach", "to": ["9"], "claims": []}
            recv["recv"] = send["send"]
            records.insert(records.index(find(records, COORD, "End")), send)
            records.append(recv)
            renumbered(records)

        self.malformed(edited(unrelated), "received")

        def other_shard(_, records):
            for row in records:
                if "shard" in row:
                    row["shard"] = 1
                for side in ("send", "recv"):
                    if side in row:
                        row[side] = row[side].replace("lane2", "lane1")

        self.malformed(edited(other_shard), "not 2")

        def moved_session(_, records):
            start = find(records, COORD, "Start")
            start["obs"]["shard"] = 1

        self.malformed(edited(moved_session), "on shard 1")

    def test_audit_l8_a_room_other_than_the_scope_is_refused(self):
        def cap3(_, records):
            for row in of(records, COORD):
                if row["action"] == "Admit":
                    row["obs"]["cap"] = 3

        self.refused_by_model(edited(cap3))
        self.refused_by_model(edited(cap3, LEASE_PLANTED))

        # A planted run whose third reservation found room is no evidence:
        # it is not credited.
        def room(_, records):
            find(records, COORD, "Admit", 2)["obs"]["inflight"] = 1

        recorded = next(
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == LEASE_DIR
        )
        credit = recorded["lease-skip-cap-check.ndjson"].credit
        self.assertIsNotNone(credit(edited(room, LEASE_PLANTED)))

    def test_audit_minor_a_receipt_on_another_shard_is_refused(self):
        def elsewhere(_, records):
            recv = find(records, SHARD, "Recv", 2)
            recv["shard"] = 1
            recv["recv"] = "lane1:1"

        self.assertEqual(self.verdict(edited(elsewhere)).kind, "malformed")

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

                    self.refused(edited(corrupt))

    # Dropped, reordered, truncated records.

    def test_every_record_dropped_is_refused(self):
        _, records = rows()
        for index, record in enumerate(records):
            with self.subTest(record=index, actor=record["actor"], action=record["action"]):

                def drop(_, records, index=index):
                    del records[index]
                    renumbered(records)

                self.refused(edited(drop))

    def test_every_step_exchanged_with_the_next_on_its_thread(self):
        # Refused, except the independent pairs of COMMUTING, accepted.
        _, records = rows()
        seen = set()
        for actor in (COORD, SHARD):
            steps = of(records, actor)
            for first, second in zip(steps, steps[1:]):
                pair = (actor, first["action"], second["action"])
                with self.subTest(pair=pair, seq=first["seq"]):

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            first, second = mine[seq][key], mine[seq + 1][key]
                            mine[seq][key], mine[seq + 1][key] = second, first

                    verdict = self.verdict(edited(exchange))
                    if pair in COMMUTING:
                        seen.add(pair)
                        self.assertEqual(verdict.kind, "accepted", verdict.account)
                    else:
                        self.assertIn(verdict.kind, REFUSED, verdict.account)
        self.assertEqual(seen, COMMUTING)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = LEASE.splitlines()
        final = next(n for n, line in enumerate(lines) if '"End"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records")
        self.malformed(LEASE[: len(LEASE) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")

        def cut(_, records):
            shard = of(records, SHARD)
            for row in shard[shard.index(find(records, SHARD, "Ack")) + 1 :]:
                records.remove(row)

        self.refused(edited(cut))

    # Other bad traces.

    def test_a_publication_emitted_before_the_one_admitted_first_is_refused(self):
        def overtaken(_, records):
            for action in ("Emit", "Read", "Puback", "PubackRecv", "Ack"):
                actor = SHARD if action in ("Emit", "PubackRecv", "Ack") else COORD
                first, second = find(records, actor, action), find(records, actor, action, 1)
                for key in ("pid", "payload", "cleared"):
                    if key in first["obs"]:
                        first["obs"][key], second["obs"][key] = (
                            second["obs"][key],
                            first["obs"][key],
                        )
                if "send" in first:
                    first["send"], second["send"] = second["send"], first["send"]
                if "recv" in first:
                    first["recv"], second["recv"] = second["recv"], first["recv"]

        self.refused_by_model(edited(overtaken))

    def test_a_second_reservation_of_a_live_identifier_is_refused(self):
        def reused(_, records):
            find(records, COORD, "Admit", 1)["obs"]["pid"] = 1

        self.refused(edited(reused))

    def test_a_claim_sent_before_its_reply_is_refused(self):
        def early(_, records):
            send = find(records, COORD, "Send")
            records.remove(send)
            records.insert(records.index(find(records, COORD, "Reply")), send)
            renumbered(records)

        self.refused_by_model(edited(early))

    def test_messages_received_in_another_order_than_sent_are_refused(self):
        def crossed(_, records):
            first, second = find(records, SHARD, "Recv"), find(records, SHARD, "Recv", 1)
            first["recv"], second["recv"] = second["recv"], first["recv"]

        self.malformed(edited(crossed), "not 1..n")

        def overtaking(_, records):
            first, second = find(records, SHARD, "Recv"), find(records, SHARD, "Recv", 1)
            first["obs"], second["obs"] = second["obs"], first["obs"]

        self.malformed(edited(overtaking), "received")

    def test_an_admission_reading_an_unpublished_sequence_is_refused(self):
        def unpublished(_, records):
            find(records, COORD, "Admit")["obs"]["acked"] += 1

        self.malformed(edited(unpublished), "published 0 times")

    def test_a_record_claimed_by_two_threads_is_refused(self):
        def moved(_, records):
            find(records, SHARD, "Emit")["thread"] = COORD

        self.malformed(edited(moved), "on thread")

    # Identities and the scope.

    def test_identity_edits_are_refused(self):
        def foreign_run(_, records):
            submit = find(records, COORD, "Submit")
            incarnation, rest = submit["obs"]["op"].split(":", 1)
            other = f"{int(incarnation) ^ 1}:{rest}"
            for row in records:
                obs = row["obs"]
                if obs.get("op") == submit["obs"]["op"]:
                    obs["op"] = other
                if obs.get("batch") == submit["obs"]["op"]:
                    obs["batch"] = other

        self.malformed(edited(foreign_run), "another operation")

        def noncanonical(_, records):
            apply = find(records, SHARD, "Apply")
            apply["obs"]["claim"] = "0" + apply["obs"]["claim"]

        self.malformed(edited(noncanonical), "not an operation identity")

        def twice(_, records):
            second = find(records, COORD, "Submit", 1)
            second["obs"] = json.loads(json.dumps(find(records, COORD, "Submit")["obs"]))

        self.malformed(edited(twice), "submitted twice")

        def stored(_, records):
            find(records, COORD, "Admit", 1)["action"] = "Unreserved"

        self.malformed(edited(stored), "unsupported")

        def swapped_claims(_, records):
            # Correlated: both sends and both receipts exchange their claims.
            for action, actor in (("Send", COORD), ("Recv", SHARD)):
                one, two = find(records, actor, action), find(records, actor, action, 1)
                claims = one["obs"]["claims"]
                one["obs"]["claims"] = two["obs"]["claims"]
                two["obs"]["claims"] = claims

        self.refused_by_model(edited(swapped_claims))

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
            fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == LEASE_DIR
        )
        renamed = edited(
            lambda header, _: header["scope"].update(planted="skip-cap-check", publications=3)
        )
        for accepted, planted in ((LEASE_PLANTED, LEASE), (LEASE, LEASE), (LEASE, renamed)):
            with tempfile.TemporaryDirectory() as fresh, contextlib.redirect_stdout(io.StringIO()):
                (Path(fresh) / "lease.ndjson").write_text(accepted)
                (Path(fresh) / "lease-skip-cap-check.ndjson").write_text(planted)
                with contextlib.redirect_stderr(io.StringIO()):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((LEASE_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)


if __name__ == "__main__":
    unittest.main()
