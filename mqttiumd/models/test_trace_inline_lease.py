"""Selftests of the trace family ``inline-lease`` (real threads).

Run from ``mqttiumd/`` with ``python -B models/test_check_trace.py``, which
imports them, or alone. Each test starts from a kept trace of
``models/inline-lease/trace/`` and changes one thing.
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
    if key == "used":
        return sorted({*value, 3})
    if key == "received":
        return list(reversed(value)) if len(value) > 1 else [*value, 1]
    if key == "claims":
        return [[item[0], item[1] + 1] for item in value] or [["1:0:1:1", 1]]
    if key == "outcome":
        return "rejected"
    if key == "msg":
        return "NotifyDirty"
    raise AssertionError(f"no corruption of {key}")


class InlineLease(unittest.TestCase):
    """MInlineLease against a run of `sharded_lease::lease_trace`: the
    coordinator on the test thread, the subscriber's shard on its own."""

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
        verdict = self.verdict(LEASE)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_run_is_refused_by_the_model_without_coverage(self):
        self.refused_by_model(LEASE_PLANTED)

    def test_the_kept_traces_are_of_the_runs_they_name(self):
        _, records = rows()
        self.assertEqual([row["obs"]["pid"] for row in of(records, COORD)[1:3]], [1, 2])
        self.assertEqual(find(records, COORD, "End")["obs"]["received"], [1, 2])
        header, planted = rows(LEASE_PLANTED)
        self.assertEqual(header["scope"]["planted"], "skip-cap-check")
        self.assertEqual(
            [row["obs"]["pid"] for row in of(planted, COORD) if row["action"] == "Admit"],
            [1, 2, 3],
        )

    def test_the_planted_refusal_is_its_admission_beyond_the_room(self):
        # The planted run without its third publication is a legal run:
        # what the model refuses is that admission's claim.
        def two(header, records):
            third = find(records, COORD, "Admit", 2)
            claim = find(records, COORD, "Reply", 2)["obs"]["claims"][0]
            for row in list(records):
                obs = row["obs"]
                if (
                    row is third
                    or obs.get("claims") == [claim]
                    or obs.get("claim") == claim[0]
                    or (row["action"] in ("Emit", "Ack") and obs["pid"] == claim[1])
                ):
                    records.remove(row)
            find(records, COORD, "End")["obs"]["received"].remove(3)
            header["scope"].update(publications=2, planted="none")
            renumbered(records)

        verdict = self.verdict(edited(two, LEASE_PLANTED))
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_the_planted_claim_is_legal_with_room_for_it(self):
        # With a lease room of three, the planted run is an execution.
        family = check_trace.FAMILIES["inline-lease"]
        constants = family.constants

        def roomier(trace):
            return constants(trace).replace("Cap = 2", "Cap = 3")

        roomy = dataclasses.replace(family, constants=roomier)
        with mock.patch.dict(check_trace.FAMILIES, {"inline-lease": roomy}):
            verdict = self.verdict(LEASE_PLANTED)
        self.assertEqual(verdict.kind, "accepted", verdict.account)

    def test_a_legal_run_lacking_a_mandatory_action_is_refused_for_coverage(self):
        family = check_trace.FAMILIES["inline-lease"]
        mandatory = family.mandatory

        def more(scope):
            return mandatory(scope) | {"TryPublish"}

        strict = dataclasses.replace(family, mandatory=more)
        with mock.patch.dict(check_trace.FAMILIES, {"inline-lease": strict}):
            self.assertEqual(self.verdict(LEASE).kind, "coverage-refused")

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

                    self.assertIn(self.verdict(edited(corrupt)).kind, REFUSED)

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
        # Except the shard's steps of two different rows that the model
        # lets commute: it has no Receive Maximum window, so the emission
        # of the second row before the acknowledgement of the first, or
        # the receipt of a claim before the emission of the previous one,
        # is a legal order. Those exchanges are accepted, and listed.
        commuting = {("Emit", "Recv"), ("Apply", "Ack"), ("Ack", "Emit")}
        _, records = rows()
        for actor in (COORD, SHARD):
            steps = of(records, actor)
            for first, second in zip(steps, steps[1:]):
                if actor == SHARD and (first["action"], second["action"]) in commuting:
                    continue
                with self.subTest(actor=actor, first=first["action"], second=second["action"]):

                    def exchange(_, records, actor=actor, seq=first["seq"]):
                        mine = of(records, actor)
                        for key in ("seq", "ord"):
                            mine[seq][key], mine[seq + 1][key] = mine[seq + 1][key], mine[seq][key]

                    self.assertIn(self.verdict(edited(exchange)).kind, REFUSED)

    def test_a_trace_cut_before_its_outcome_is_refused(self):
        lines = LEASE.splitlines()
        final = next(n for n, line in enumerate(lines) if '"End"' in line)
        self.malformed("\n".join(lines[:final] + lines[final + 1 :]) + "\n", "0 records")
        self.malformed(LEASE[: len(LEASE) // 2], "not JSON")
        self.malformed(lines[0] + "\n", "no record")
        # The shard's thread cut after its first acknowledgement.
        def cut(_, records):
            shard = of(records, SHARD)
            for row in shard[shard.index(find(records, SHARD, "Ack")) + 1 :]:
                records.remove(row)

        self.refused_by_model(edited(cut))

    # The bad traces of the family's map, within its scope.

    def test_a_publication_emitted_before_the_one_admitted_first_is_refused_by_the_model(self):
        def overtaken(_, records):
            first, second = (find(records, SHARD, "Emit", n) for n in (0, 1))
            first["obs"]["pid"], second["obs"]["pid"] = 2, 1
            acks = [find(records, SHARD, "Ack", n) for n in (0, 1)]
            acks[0]["obs"]["pid"], acks[1]["obs"]["pid"] = 2, 1
            find(records, COORD, "End")["obs"]["received"] = [2, 1]

        self.refused_by_model(edited(overtaken))

    def test_a_second_reservation_of_a_live_identifier_is_refused_by_the_model(self):
        def reused(_, records):
            find(records, COORD, "Admit", 1)["obs"]["pid"] = 1

        self.assertIn(self.verdict(edited(reused)).kind, REFUSED)

    def test_a_claim_received_before_it_was_sent_is_refused(self):
        def early(_, records):
            send = find(records, COORD, "Send")
            records.remove(send)
            records.insert(records.index(find(records, COORD, "Reply")), send)
            renumbered(records)

        self.refused_by_model(edited(early))

    # Threads and their edges.

    def test_an_edge_to_a_message_never_sent_is_refused(self):
        def unsent(_, records):
            records.remove(find(records, COORD, "Send", 1))
            renumbered(records)

        self.malformed(edited(unsent), "which no other thread sent")

    def test_messages_received_in_another_order_than_sent_are_refused(self):
        def crossed(_, records):
            first, second = find(records, SHARD, "Recv"), find(records, SHARD, "Recv", 1)
            first["recv"], second["recv"] = second["recv"], first["recv"]

        self.malformed(edited(crossed), "not 1..n")

        # The two receipts exchanged with their lane numbers: the claims
        # arrive out of the order they were sent.
        def overtaking(_, records):
            first, second = find(records, SHARD, "Recv"), find(records, SHARD, "Recv", 1)
            first["obs"], second["obs"] = second["obs"], first["obs"]

        self.refused_by_model(edited(overtaking))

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
            reply = find(records, COORD, "Reply")
            incarnation, rest = reply["obs"]["op"].split(":", 1)
            other = f"{int(incarnation) ^ 1}:{rest}"
            reply["obs"]["op"] = reply["obs"]["batch"] = other

        self.malformed(edited(foreign_run), "store incarnations")

        def noncanonical(_, records):
            apply = find(records, SHARD, "Apply")
            apply["obs"]["claim"] = "0" + apply["obs"]["claim"]

        self.malformed(edited(noncanonical), "not an operation identity")

        def unknown_claim(_, records):
            apply = find(records, SHARD, "Apply")
            apply["obs"]["claim"] = other_operation(apply["obs"]["claim"])

        self.malformed(edited(unknown_claim), "of no reply")

        def twice(_, records):
            second = find(records, COORD, "Reply", 1)
            first = find(records, COORD, "Reply")
            second["obs"] = json.loads(json.dumps(first["obs"]))

        self.malformed(edited(twice), "replied twice")

        def other_shard(_, records):
            send = find(records, COORD, "Send")
            owner = 3 - send["shard"]
            send["shard"] = owner
            send["send"] = f"lane{owner}:1"

        self.assertEqual(self.verdict(edited(other_shard)).kind, "malformed")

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
