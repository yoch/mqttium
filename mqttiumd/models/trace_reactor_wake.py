"""The trace family ``reactor-wake``: MWake, recorded on real threads.

Registered by ``check_trace.py``; its design is in
``models/reactor-wake/README.md``, "Trace check". The run
(``wake::tests::trace``) has two producers publishing through
``Signalled::try_send`` and one consumer draining with
``LaneReceiver::drain_into`` and waiting with ``Wake::wait``, each on its
own thread. Records are ordered across threads only by the sections of the
Wake's lock (``wl``) and of the lane's lock (``ll``) and by each producer's
end received at its join.
"""

from __future__ import annotations

import re
from types import ModuleType

PRODUCERS = ("producer1", "producer2")
CONSUMER = "consumer"
_PRODUCER = re.compile("|".join(PRODUCERS))
_EXIT = re.compile("exit:(?:" + "|".join(PRODUCERS) + ")")
_PRODUCER_LABELS = frozenset({"Publish", "Swap", "Notify", "End"})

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
        return ct._recs(trace, lambda row: record(row, trace.after)) + ct._coverage(
            trace, coverage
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
            "Publish": label(_PRODUCER, "queued", sync=lane),
            "Swap": label(_PRODUCER, "pending", sync=lock),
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
        ),
    }
    return family, family.directory / "trace", recorded, ("wake_records",)
