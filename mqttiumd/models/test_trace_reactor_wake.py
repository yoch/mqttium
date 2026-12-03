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


def shifted(records: list[dict], first: int, by: int = 1) -> None:
    """Every section of the Wake's lock from ``first`` on renumbered by ``by``."""
    for row in records:
        row["sync"] = [
            f"wl:{int(section[3:]) + by}"
            if section.startswith("wl:") and int(section[3:]) >= first
            else section
            for section in row["sync"]
        ]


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
            [row["action"] for row in of(records, "producer2")],
            ["Acquire", "Seen", "Publish", "Swap", "Release", "End"],
        )
        self.assertEqual(
            [row["action"] for row in of(records, "producer1")],
            ["Go", "Publish", "Swap", "Notify", "End"],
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

    def test_a_legal_run_without_a_notified_wait_lacks_coverage(self):
        # The consumer takes the lock only after producer1 notified: its
        # first check consumes the signal, it never waits.
        def unwaited(_, records):
            records.remove(find(records, "consumer", "Lock"))
            records.remove(find(records, "consumer", "Check"))
            lock = find(records, "consumer", "Relock")
            lock["action"], lock["obs"] = "Lock", {}
            shifted(records, 2, -1)
            renumbered(records)

        self.assertEqual(self.verdict(edited(unwaited)).kind, "coverage-refused")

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

                    if (record["actor"], record["action"]) == ("producer1", "Swap"):
                        # The swap producer2 saw is one that raised the signal.
                        self.malformed(edited(corrupt), "not a swap that raised")
                    else:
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
            publish, swap = of(records, "producer1")[1:3]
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
            shifted(records, 4, -1)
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
            shifted(records, 4, -1)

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

        def own_signal(_, records):
            find(records, "producer2", "Seen")["recv"] = find(records, "producer2", "Swap")["send"]

        self.malformed(edited(own_signal), "which no other thread sent")

        def coalesced_signal(_, records):
            # producer1's swap said to have found the signal set already.
            find(records, "producer1", "Swap")["obs"]["pending"] = True

        self.malformed(edited(coalesced_signal), "not a swap that raised")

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

    # Lock order on one thread, the producers' causal edge, the endpoint.

    def test_a_thread_whose_own_sections_are_reversed_is_refused(self):
        # The consumer's first Lock names the section after its Check's:
        # the thread runs section 2 before section 1.
        def reversed_sections(_, records):
            shifted(records, 2)
            find(records, "consumer", "Lock")["sync"] = ["wl:2"]

        self.malformed(edited(reversed_sections), "a cycle")

    def test_a_check_outside_the_section_of_its_guard_is_refused(self):
        # The first Check under the guard the Lock took, named in the next
        # section: one holding of the lock split in two.
        def split(_, records):
            shifted(records, 2)
            find(records, "consumer", "Check")["sync"] = ["wl:2"]

        self.malformed(edited(split), "not in the section of")

    def test_the_publications_exchanged_between_the_producers_are_refused(self):
        # producer2 publishes only once it saw producer1's signal pending.
        def exchanged(_, records):
            first = find(records, "producer1", "Publish")
            second = find(records, "producer2", "Publish")
            first["obs"], second["obs"] = second["obs"], first["obs"]
            lanes = [[s for s in row["sync"] if s.startswith("ll:")] for row in (first, second)]
            first["sync"] = lanes[1]
            second["sync"] = [*lanes[0], *(s for s in second["sync"] if s.startswith("wl:"))]

        self.malformed(edited(exchanged), "a cycle")

    def test_the_wake_lock_producer2_held_is_recorded(self):
        for action, why in (
            ("Acquire", "receives go, which no other thread sent"),
            ("Seen", "producer2"),
            ("Release", "producer2"),
        ):
            with self.subTest(action=action):

                def drop(_, records, action=action):
                    records.remove(find(records, "producer2", action))
                    renumbered(records)

                self.malformed(edited(drop), why)

        def unheld(_, records):
            # The swap said to be outside the section producer2 holds.
            find(records, "producer2", "Swap")["sync"] = []

        self.assertIn(self.verdict(edited(unheld)).kind, REFUSED)

    def test_producer2s_release_precedes_producer1s_notification(self):
        # Only the sections of the notification and of the release
        # exchanged: the notification inside the interval producer2 holds.
        def exchanged(_, records):
            find(records, "producer1", "Notify")["sync"] = ["wl:2"]
            find(records, "producer2", "Release")["sync"] = ["wl:3"]

        self.malformed(edited(exchanged), "not one run of one thread")

        # Every record of producer2's interval moved after the
        # notification: producer1 published only once it was let go.
        def interval_after(_, records):
            find(records, "producer1", "Notify")["sync"] = ["wl:2"]
            for row in of(records, "producer2"):
                row["sync"] = ["wl:3" if s == "wl:2" else s for s in row["sync"]]

        self.malformed(edited(interval_after), "a cycle")

        # Past those checks, the edges putting the notification before
        # the release: the model refuses a notification while producer2
        # holds the lock.
        trace = check_trace.parse(WAKE)
        producer1 = [r["action"] for r in trace.actors["producer1"]]
        producer2 = [r["action"] for r in trace.actors["producer2"]]
        notify = ("producer1", producer1.index("Notify") + 1)
        release = ("producer2", producer2.index("Release") + 1)
        trace.after[notify] = {e for e in trace.after[notify] if e != release}
        trace.after[release] = trace.after[release] | {notify}
        verdict = check_trace.model_check(trace)
        self.assertEqual(verdict.kind, "model-refused", verdict.account)

    def test_producer1_is_let_go_before_it_publishes(self):
        def late(_, records):
            go, publish = of(records, "producer1")[:2]
            for key in ("seq", "ord"):
                go[key], publish[key] = publish[key], go[key]

        self.malformed(edited(late), "not let go")

    def test_publications_left_in_the_lane_at_the_end_are_refused(self):
        def undrained(_, records):
            records.remove(find(records, "consumer", "Pass"))
            find(records, "consumer", "Final")["obs"]["queued"] = 2
            renumbered(records)

        self.refused_by_model(edited(undrained))

    def test_a_planted_verdict_is_credited_only_for_its_unlocked_check(self):
        recorded = next(fixtures for kept, fixtures in check_trace.ALL_RECORDED if kept == WAKE_DIR)

        def flip(records):
            final = find(records, "consumer", "Final")["obs"]
            final["pending"] = not final["pending"]

        def relabelled(header, records):
            header["scope"]["planted"] = "check-outside-lock"
            flip(records)

        for name, planted in (
            ("the clean run relabelled", edited(relabelled)),
            ("the planted run, its outcome flipped", edited(lambda _, r: flip(r), WAKE_PLANTED)),
        ):
            with self.subTest(planted=name), tempfile.TemporaryDirectory() as fresh:
                (Path(fresh) / "wake.ndjson").write_text(WAKE)
                (Path(fresh) / "wake-check-outside-lock.ndjson").write_text(planted)
                with (
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    status = check_trace.judge_all_recorded(
                        Path(fresh), ((WAKE_DIR, recorded),), update=False
                    )
                self.assertEqual(status, 1)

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
