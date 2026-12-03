"""The trace family ``reactor-wake``: MWake, recorded on real threads.

Registered by ``check_trace.py``; its design is in
``models/reactor-wake/README.md``, "Trace check". The run
(``wake::tests::trace``) has two producers publishing through
``Signalled::try_send`` and one consumer draining with
``LaneReceiver::drain_into`` and waiting with ``Wake::wait``, each on its
own thread. Records are ordered across threads only by the sections of the
Wake's lock (``wl``) and of the lane's lock (``ll``), by each producer's
end received at its join, by producer1's swap received when producer2
saw the signal it left, and by producer2's leave (``go``), given once it
holds the Wake's lock, received by producer1 before it publishes.
"""

from __future__ import annotations

import json
import re
from types import ModuleType

PRODUCERS = ("producer1", "producer2")
CONSUMER = "consumer"
_PRODUCER = re.compile("|".join(PRODUCERS))
_EXIT = re.compile("exit:(?:" + "|".join(PRODUCERS) + ")")
_SWAP = re.compile("swap:[1-9][0-9]{0,9}")
_GO = "go"
_PRODUCER_LABELS = frozenset(
    {"Publish", "Swap", "Notify", "End", "Acquire", "Go", "Seen", "Release"}
)
# The fixture's own steps: producer2 holds the Wake's lock from before
# producer1 publishes (it lets producer1 go once it holds it), reads
# producer1's signal pending, publishes and only then lets the lock go:
# one section of the lock, every record of that interval in it.
_HOLDER = "producer2"
_HELD = ("Acquire", "Seen", "Publish", "Swap", "Release")

MANDATORY = frozenset(
    {
        "ProducerPublish",
        "ProducerSwap",
        "ProducerNotify",
        "ConsumerPass",
        "ConsumerLock",
        "ConsumerCheck",
        "ConsumerRelock",
        # A swap that read `pending` set, and a notification of a consumer
        # blocked in the condvar's wait.
        "Coalesced",
        "NotifyWhileWaiting",
    }
)


def register(ct: ModuleType):
    """The family, its kept traces' directory, its fixtures and the tests
    that record them."""
    Malformed = ct.Malformed

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key in ("pending", "timed_out"):
                ct._bool(here, value)
            elif key in ("queued", "taken", "limit"):
                ct._count(here, value)
            else:
                raise Malformed(f"{here}: unknown observation")

    def check_trace(trace) -> None:
        named = {*PRODUCERS, CONSUMER}
        if set(trace.actors) != named:
            raise Malformed(f"actors {sorted(trace.actors)}, not the scope's {sorted(named)}")
        for actor, rows in trace.actors.items():
            for row in rows:
                if (row["action"] in _PRODUCER_LABELS) != (actor != CONSUMER):
                    raise Malformed(f"{actor}: {row['action']} is not a step of this actor")
                if row["action"] == "End" and row["send"] != f"exit:{actor}":
                    raise Malformed(f"{actor}: ends as {row['send']}")
            if actor != CONSUMER and [r["action"] for r in rows].count("End") != 1:
                raise Malformed(f"{actor}: not one end")
            if actor != CONSUMER and rows[-1]["action"] != "End":
                raise Malformed(f"{actor}: a step after its end")
            held = [r["action"] for r in rows if r["action"] in ("Acquire", "Seen", "Release")]
            if held != (["Acquire", "Seen", "Release"] if actor == _HOLDER else []):
                raise Malformed(f"{actor}: holding steps {held}, not this run's")
            let_go = [r["action"] for r in rows if r["action"] == "Go"]
            if actor != CONSUMER and actor != _HOLDER and (
                let_go != ["Go"] or rows[0]["action"] != "Go"
            ):
                raise Malformed(f"{actor}: not let go by {_HOLDER} before its first step")
            if actor == _HOLDER and let_go:
                raise Malformed(f"{actor}: let go by itself")
        holder = trace.actors[_HOLDER]
        if [r["action"] for r in holder[: len(_HELD)]] != list(_HELD):
            raise Malformed(
                f"{_HOLDER}: {[r['action'] for r in holder]}, not {list(_HELD)} under the "
                "lock it holds"
            )
        # The interval it holds the lock is one section, every record of it
        # in that section.
        held_rows = holder[: len(_HELD)]
        interval = {s for r in held_rows for s in r["sync"] if s.startswith("wl:")}
        if len(interval) != 1 or any(not set(r["sync"]) & interval for r in held_rows):
            raise Malformed(f"{_HOLDER}: its records under the lock it holds are not one section")
        # The signal producer2 saw is one a swap of producer1 raised.
        swaps = {r["send"]: (a, r) for a, rows in trace.actors.items() for r in rows if "send" in r}
        seen = next(r for r in trace.actors[_HOLDER] if r["action"] == "Seen")
        source = swaps.get(seen["recv"])
        if source is None or source[1]["action"] != "Swap" or source[1]["obs"]["pending"]:
            raise Malformed(f"{_HOLDER}: saw {seen['recv']}, not a swap that raised the signal")
        # A check under the lock is under the guard its Lock or Relock took:
        # one section. The clean run checks under every guard it takes.
        consumer = trace.actors[CONSUMER]
        planted = trace.scope["planted"] != "none"
        for previous, row in zip([None, *consumer], consumer):
            locked = previous is not None and previous["action"] in ("Lock", "Relock")
            if row["action"] == "Check":
                if (row["sync"] or not planted) and not (
                    locked and row["sync"] == previous["sync"]
                ):
                    raise Malformed(
                        f"{CONSUMER}: Check {row['seq']} not in the section of its guard's "
                        "Lock or Relock"
                    )
            elif locked and not planted:
                raise Malformed(f"{CONSUMER}: {previous['action']} without its check")

    def record(row: dict, after: dict) -> str:
        obs = row["obs"]
        if row["actor"] != CONSUMER:
            producer = PRODUCERS.index(row["actor"]) + 1
        elif row["action"] == "Join":
            producer = PRODUCERS.index(row["recv"].split(":", 1)[1]) + 1
        else:
            producer = 0

        def flag(key: str) -> int:
            return int(obs[key]) if key in obs else -1

        fields = {
            "label": row["action"],
            "p": producer,
            "after": set(after[(row["actor"], row["seq"] + 1)]),
            "held": {section.split(":")[0] for section in row["sync"]},
            "pending": flag("pending"),
            "timedOut": flag("timed_out"),
            "queued": obs.get("queued", -1),
            "taken": obs.get("taken", -1),
            "limit": obs.get("limit", -1),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        return (
            ct._recs(trace, lambda row: record(row, trace.after))
            + f"Holder == {PRODUCERS.index(_HOLDER) + 1}\n"
            + ct._coverage(trace, coverage)
        )

    def constants(trace) -> str:
        scope = trace.scope
        return (
            f"    NumProducers = {len(scope['producers'])}\n"
            f"    MaxPublish = {scope['publish_each']}\n"
            f"    LaneCap = {scope['lane_cap']}\n"
            f"    PassBudget = {scope['pass_budget']}\n"
            '    Mutation = "none"\n'
        )

    lane = frozenset({"ll"})
    lock = frozenset({"wl"})
    label = ct._label
    family = ct.Family(
        directory=ct.MODELS / "reactor-wake",
        model="MWake",
        trace_module="MWakeTrace",
        scope={
            "producers": list(PRODUCERS),
            "consumer": CONSUMER,
            "publish_each": 1,
            "lane_cap": 4,
            "pass_budget": 4,
            "from": "a fresh Wake and its empty lane, before the consumer's first pass",
            "to": "both producers joined, the lane and the signal read",
            "order": ct.REAL_THREADS,
        },
        variants=tuple(
            {"run": "wake-two-producers-coalesced", "planted": planted}
            for planted in ("none", "check-outside-lock")
        ),
        labels={
            # producer2's records while it holds the Wake's lock name its
            # section too.
            "Publish": label(_PRODUCER, "queued", sync=lane | lock),
            "Swap": label(_PRODUCER, "pending", send=_SWAP, sync=lock),
            "Seen": label(_PRODUCER, "pending", recv=_SWAP, sync=lock),
            "Acquire": label(_PRODUCER, send=_GO, sync=lock),
            "Go": label(_PRODUCER, recv=_GO),
            "Release": label(_PRODUCER, sync=lock),
            "Notify": label(_PRODUCER, sync=lock),
            "End": label(_PRODUCER, send=_EXIT),
            "PassNoItems": label(CONSUMER, "limit", sync=lane),
            "Pass": label(CONSUMER, "taken queued limit", sync=lane),
            "Lock": label(CONSUMER, sync=lock),
            "Check": label(CONSUMER, "pending", sync=lock),
            "Relock": label(CONSUMER, "timed_out", sync=lock),
            "Join": label(CONSUMER, recv=_EXIT),
            "Final": label(CONSUMER, "queued pending"),
        },
        unsupported={
            "WaitExpired": "MWake has no timeout",
            "PassDisconnected": "MWake's lane has no disconnected sender",
        },
        terminal="Final",
        terminal_actor=CONSUMER,
        mandatory=lambda _scope: MANDATORY,
        invariants=("TypeOK", "LaneBounded", "NoLostWakeup", "NoSleepOnSignal"),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    def repaired(text: str) -> str:
        """The planted trace with each of its checks moved under the guard
        the clean wait holds there: after a Relock, in its section; before
        a Lock, after it and in its section."""
        lines = text.split("\n")
        header = json.loads(lines[0])
        header["scope"]["planted"] = "none"
        records = [json.loads(line) for line in lines[1:] if line]
        consumer = sorted(
            (row for row in records if row.get("actor") == CONSUMER), key=lambda row: row["seq"]
        )
        index = 0
        while index < len(consumer):
            row = consumer[index]
            if row["action"] == "Check" and not row["sync"]:
                before = consumer[index - 1] if index else None
                after = consumer[index + 1] if index + 1 < len(consumer) else None
                if before is not None and before["action"] == "Relock":
                    row["sync"] = list(before["sync"])
                elif after is not None and after["action"] == "Lock":
                    row["sync"] = list(after["sync"])
                    for key in ("seq", "ord"):
                        row[key], after[key] = after[key], row[key]
                    consumer[index], consumer[index + 1] = after, row
                    index += 1
            index += 1
        return "\n".join(json.dumps(row) for row in [header, *records]) + "\n"

    def credit(text: str) -> str | None:
        """A planted refusal is the unlocked check's: the same trace with
        its checks under the lock is accepted."""
        verdict = ct.judge(repaired(text))
        if verdict.kind != "accepted":
            return f"with its checks under the lock it is {verdict.kind}: {verdict.account}"
        return None

    run = "wake-two-producers-coalesced"
    recorded = {
        "wake.ndjson": ct.Fixture(
            "reactor-wake", {"run": run, "planted": "none"}, "accepted", stable=False
        ),
        "wake-check-outside-lock.ndjson": ct.Fixture(
            "reactor-wake",
            {"run": run, "planted": "check-outside-lock"},
            "model-refused",
            stable=False,
            credit=credit,
        ),
    }
    return family, family.directory / "trace", recorded, ("wake_records",)
